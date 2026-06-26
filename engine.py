from typing import AsyncGenerator, Any
from .models import RuleDefinition, FirewallViolation

class FirewallEngine:
    def __init__(self, rules: list[RuleDefinition]):
        # Sort by priority descending (Highest priority evaluated first)
        self.rules = sorted(rules, key=lambda r: r.priority, reverse=True)

    async def evaluate_buffer(self, context: str, current_text: str) -> tuple[str, bool]:
        for rule in self.rules:
            if rule.condition_lambda(context, current_text):
                if rule.id == "block":
                    raise FirewallViolation(f"Rule {rule.id} violated. Hard block triggered.")
                return rule.transform_lambda(current_text), True
        return current_text, False

    async def stream_filter(
        self,
        stream: AsyncGenerator[Any, None],
        look_back: int = 50,
        look_ahead: int = 10
    ) -> AsyncGenerator[str, None]:
        buffer: list[str] = []
        context = ""

        async for chunk in stream:
            # Extract text from OpenAI stream chunk (dict), or raw string
            if isinstance(chunk, dict) and chunk.get("choices"):
                text = chunk["choices"][0].get("delta", {}).get("content")
            elif isinstance(chunk, str):
                text = chunk
            else:
                text = None

            if not text:
                yield chunk
                continue

            buffer.append(text)

            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text
            
            processed_text, matched = await self.evaluate_buffer(full_context, full_buffered_text)

            if matched:
                yield processed_text
                # FIX: Update context with PROCESSED text to prevent infinite re-matching
                context = (context + processed_text)[-look_back:]
                buffer = []
            elif len(buffer) > look_ahead:
                current = buffer.pop(0)
                context = (context + current)[-look_back:]
                yield current

        # Flush remaining buffer
        while buffer:
            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text
            processed_text, matched = await self.evaluate_buffer(full_context, full_buffered_text)
            
            if matched:
                yield processed_text
                context = (context + processed_text)[-look_back:]
                buffer = []
            else:
                current = buffer.pop(0)
                context = (context + current)[-look_back:]
                yield current
