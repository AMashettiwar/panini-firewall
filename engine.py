from typing import AsyncGenerator, Any
from .models import RuleDefinition, FirewallViolation

class FirewallEngine:
    def __init__(self, rules: list[RuleDefinition]):
        # Sort by priority descending (Highest priority evaluated first)
        self.rules = sorted(rules, key=lambda r: r.priority, reverse=True)

    async def evaluate_buffer(self, context: str, current_text: str) -> tuple[str, bool]:
        """
        Evaluates the text against the rule matrix.
        Returns (transformed_text, was_matched).
        Implements Utsarga-Apavāda: first match (highest priority) wins.
        """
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
        """
        Asymmetric sliding window token evaluation.
        Handles raw strings or OpenAI ChatCompletionChunk objects.
        """
        buffer: list[str] = []
        context = ""

        async for chunk in stream:
            # 1. Extract text from OpenAI stream chunk or raw string
            if hasattr(chunk, "choices") and chunk.choices:
                text = chunk.choices[0].delta.content
            elif isinstance(chunk, str):
                text = chunk
            else:
                text = None

            if not text:
                yield chunk
                continue

            buffer.append(text)

            # 2. Check rules against the full buffer (Context + Look-ahead)
            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text
            
            processed_text, matched = await self.evaluate_buffer(full_context, full_buffered_text)

            if matched:
                # Exception rule matched: transform entire buffer, clear it, and emit
                yield processed_text
                context = (context + full_buffered_text)[-look_back:]
                buffer = []
            elif len(buffer) > look_ahead:
                # Buffer exceeded look-ahead with no match. Emit oldest token safely.
                current = buffer.pop(0)
                context = (context + current)[-look_back:]
                yield current

        # 3. Flush remaining buffer
        while buffer:
            full_buffered_text = "".join(buffer)
            full_context = context + full_buffered_text
            processed_text, matched = await self.evaluate_buffer(full_context, full_buffered_text)
            
            if matched:
                yield processed_text
                context = (context + full_buffered_text)[-look_back:]
                buffer = []
            else:
                current = buffer.pop(0)
                context = (context + current)[-look_back:]
                yield current
