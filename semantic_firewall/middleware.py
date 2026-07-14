from fastapi import Request, Response
from fastapi.routing import APIRoute
from starlette.responses import StreamingResponse
from .engine import FirewallEngine
import json
from typing import Any, AsyncGenerator

class FastAPIFirewallRoute(APIRoute):
    def __init__(self, *args, engine: FirewallEngine = None, **kwargs):
        super().__init__(*args, **kwargs)
        self.engine = engine

    def get_route_handler(self):
        original_route_handler = super().get_route_handler()

        async def custom_route_handler(request: Request) -> Response:
            response: Response = await original_route_handler(request)

            if self.engine and isinstance(response, StreamingResponse):
                original_iterator = response.body_iterator

                async def sse_parse_wrapper() -> AsyncGenerator[Any, None]:
                    """Parses OpenAI SSE bytes/strings into dicts for the engine."""
                    async for chunk in original_iterator:
                        if isinstance(chunk, bytes):
                            chunk = chunk.decode('utf-8')
                        if isinstance(chunk, str):
                            for line in chunk.splitlines():
                                line = line.strip()
                                if line.startswith('data: '):
                                    data_str = line[6:]
                                    if data_str == '[DONE]':
                                        yield {"done": True}
                                        continue
                                    try:
                                        yield json.loads(data_str)
                                    except json.JSONDecodeError:
                                        pass
                        elif isinstance(chunk, dict):
                            yield chunk

                async def sse_reconstruct_wrapper():
                    """Reconstructs OpenAI SSE bytes from engine output."""
                    try:
                        async for processed in self.engine.stream_filter(sse_parse_wrapper(), look_ahead=4):
                            if isinstance(processed, dict):
                                if processed.get("done"):
                                    continue
                                yield f"data: {json.dumps(processed)}\n\n".encode('utf-8')
                            elif isinstance(processed, str):
                                openai_chunk = {
                                    "id": "chatcmpl-firewall",
                                    "object": "chat.completion.chunk",
                                    "choices": [{"delta": {"content": processed}}]
                                }
                                yield f"data: {json.dumps(openai_chunk)}\n\n".encode('utf-8')
                    except Exception as e:
                        # Print exception to avoid Starlette swallowing it in the stream
                        print(f"Firewall stream error: {e}")
                        raise
                    finally:
                        yield b'data: [DONE]\n\n'

                # Return a NEW StreamingResponse to ensure FastAPI respects the iterator
                return StreamingResponse(sse_reconstruct_wrapper(), media_type=response.media_type)

            return response

        return custom_route_handler
