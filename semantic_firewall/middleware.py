from fastapi import Request, Response
from fastapi.routing import APIRoute
from starlette.responses import StreamingResponse
from .engine import FirewallEngine
import json

class FastAPIFirewallRoute(APIRoute):
    def __init__(self, *args, engine: FirewallEngine, **kwargs):
        super().__init__(*args, **kwargs)
        self.engine = engine

    def get_route_handler(self):
        original_route_handler = super().get_route_handler()

        async def custom_route_handler(request: Request) -> Response:
            response: Response = await original_route_handler(request)

            if self.engine and isinstance(response, StreamingResponse):
                original_iterator = response.body_iterator

                async def sse_parse_wrapper():
                    """Parses SSE bytes into dicts for the engine."""
                    async for chunk in original_iterator:
                        if isinstance(chunk, bytes) and chunk.startswith(b'data: '):
                            data_str = chunk.decode('utf-8').strip()
                            if data_str == 'data: [DONE]':
                                yield {"done": True}
                                continue
                            if data_str.startswith('data: '):
                                data_str = data_str[6:]
                            try:
                                yield json.loads(data_str)
                            except json.JSONDecodeError:
                                pass
                        else:
                            yield chunk

                async def sse_reconstruct_wrapper():
                    """Reconstructs OpenAI SSE bytes from engine output."""
                    async for processed in self.engine.stream_filter(sse_parse_wrapper()):
                        if isinstance(processed, dict):
                            if processed.get("done"):
                                yield b'data: [DONE]\n\n'
                            else:
                                yield f"data: {json.dumps(processed)}\n\n".encode('utf-8')
                        elif isinstance(processed, str):
                            # Engine yielded a transformed string. Wrap it in OpenAI format.
                            openai_chunk = {
                                "id": "chatcmpl-firewall",
                                "object": "chat.completion.chunk",
                                "choices": [{"delta": {"content": processed}}]
                            }
                            yield f"data: {json.dumps(openai_chunk)}\n\n".encode('utf-8')

                response.body_iterator = sse_reconstruct_wrapper()
            return response

        return custom_route_handler
