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
                
                async def sse_filter_wrapper():
                    async for chunk in original_iterator:
                        # OpenAI streams as SSE: b'data: {"id": ...}\n\n'
                        if isinstance(chunk, bytes) and chunk.startswith(b'data: '):
                            data_str = chunk.decode('utf-8').strip()
                            if data_str == 'data: [DONE]':
                                yield chunk
                                continue
                            if data_str.startswith('data: '):
                                data_str = data_str[6:]
                            try:
                                data = json.loads(data_str)
                                yield data
                            except json.JSONDecodeError:
                                yield chunk
                        else:
                            yield chunk

                async def engine_wrapper():
                    async for processed in self.engine.stream_filter(sse_filter_wrapper()):
                        yield processed

                response.body_iterator = engine_wrapper()
            return response

        return custom_route_handler
