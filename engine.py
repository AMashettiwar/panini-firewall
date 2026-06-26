from fastapi import FastAPI, Request, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel
from starlette.responses import StreamingResponse
from typing import Callable, AsyncGenerator, Any

class FirewallViolation(Exception):
    pass

class RuleDefinition(BaseModel):
    id: str
    priority: int
    condition_lambda: Callable[[str, str], bool]
    transform_lambda: Callable[[str], str]

    class Config:
        arbitrary_types_allowed = True

class FirewallEngine:
    def __init__(self, rules: list[RuleDefinition]):
        # Sort rules by priority descending (higher priority evaluated first)
        self.rules = sorted(rules, key=lambda r: r.priority, reverse=True)

    async def evaluate_chunk(self, context: str, current_text: str) -> str:
        for rule in self.rules:
            if rule.condition_lambda(context, current_text):
                # If transform_lambda returns None or raises, we could handle it.
                # For now, assume it returns a valid string or raises FirewallViolation.
                return rule.transform_lambda(current_text)
        return current_text

    async def stream_filter(
        self, 
        stream: AsyncGenerator[Any, None], 
        look_back: int = 50, 
        look_ahead: int = 10
    ) -> AsyncGenerator[str, None]:
        buffer = []
        context = ""
        
        async for chunk in stream:
            # Extract text from OpenAI stream chunk or assume string
            if hasattr(chunk, 'choices') and chunk.choices:
                text = chunk.choices[0].delta.content
            else:
                text = str(chunk)
                
            if text:
                buffer.append(text)
                # Only emit when we have enough look-ahead context
                if len(buffer) > look_ahead:
                    current = buffer.pop(0)
                    # Context includes look-back and current look-ahead buffer
                    full_context = context + "".join(buffer)
                    processed = await self.evaluate_chunk(full_context, current)
                    context = (context + current)[-look_back:]
                    yield processed
            else:
                yield chunk

        # Flush remaining buffer
        while buffer:
            current = buffer.pop(0)
            full_context = context + "".join(buffer)
            processed = await self.evaluate_chunk(full_context, current)
            context = (context + current)[-look_back:]
            yield processed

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
                response.body_iterator = self.engine.stream_filter(original_iterator)
            return response

        return custom_route_handler

app = FastAPI()

@app.get("/")
async def read_root():
    return {"message": "Hello World"}
