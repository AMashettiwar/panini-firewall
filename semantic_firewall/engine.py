from typing import AsyncGenerator, Any
from .models import RuleDefinition, FirewallViolation

class FirewallEngine:
    def __init__(self, rules: list[RuleDefinition]):
        self.rules = sorted(rules, key=lambda r: r.priority, reverse=True)

    async def stream_filter(
        self,
        stream: AsyncGenerator[Any, None],
        look_back: int = 50,
        look_ahead: int = 10
    ) -> AsyncGenerator[str, None]:
        buffer: list[str] = []
        context = ""

        async for chunk in stream:
            text = None
            if isinstance(chunk, dict) and chunk.get("choices"):
                text = chunk["choices"][0].get("delta", {}).get("content")
            elif isinstance(chunk, str):
                text = chunk

            if not text:
                yield chunk
                continue

            buffer.append(text)
            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text

            exception_matched = False
            for rule in self.rules:
                if rule.priority >= 2 and rule.condition_lambda(full_context, full_buffered_text):
                    if rule.id == "block":
                        raise FirewallViolation(f"Rule {rule.id} violated.")
                    processed_text = rule.transform_lambda(full_buffered_text)
                    yield processed_text
                    context = (context + processed_text)[-look_back:]
                    buffer = []
                    exception_matched = True
                    break
            
            if not exception_matched and len(buffer) > look_ahead:
                current = buffer.pop(0)
                processed_text = current
                for rule in self.rules:
                    if rule.priority < 2 and rule.condition_lambda(full_context, current):
                        if rule.id == "block":
                            raise FirewallViolation(f"Rule {rule.id} violated.")
                        processed_text = rule.transform_lambda(current)
                        break
                
                yield processed_text
                context = (context + current)[-look_back:]

        while buffer:
            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text
            
            exception_matched = False
            for rule in self.rules:
                if rule.priority >= 2 and rule.condition_lambda(full_context, full_buffered_text):
                    if rule.id == "block":
                        raise FirewallViolation(f"Rule {rule.id} violated.")
                    processed_text = rule.transform_lambda(full_buffered_text)
                    yield processed_text
                    context = (context + processed_text)[-look_back:]
                    buffer = []
                    exception_matched = True
                    break
            
            if not exception_matched:
                current = buffer.pop(0)
                processed_text = current
                for rule in self.rules:
                    if rule.priority < 2 and rule.condition_lambda(full_context, current):
                        if rule.id == "block":
                            raise FirewallViolation(f"Rule {rule.id} violated.")
                        processed_text = rule.transform_lambda(current)
                        break
                
                yield processed_text
                context = (context + current)[-look_back:]
