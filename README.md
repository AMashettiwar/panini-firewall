# panini-firewall

A semantic firewall for streaming LLM output. It sits between your model's token stream and your client, buffers tokens with a configurable look-ahead window, and lets you define rules that **rewrite** or **block** content based on the fully-buffered context — not just a single token — before it ever reaches the user.

Named after Pāṇini's rule-priority grammar: like his *utsarga* (general rule) / *apavāda* (exception) system, higher-priority rules override lower-priority ones when both could apply.

## How it works

`FirewallEngine.stream_filter` buffers incoming tokens into a sliding window and evaluates rules against them:

- **Exception rules (`priority >= 2`)** are checked against the *entire buffered context* on every new token. If one matches, the whole buffered span is rewritten (or blocked) and flushed immediately.
- **General rules (`priority < 2`)** are applied per-token once the buffer exceeds `look_ahead`, so ordinary content streams through with low latency.
- A rule with `id="block"` raises `FirewallViolation` instead of rewriting — use this for hard stops (e.g. PII, policy violations) rather than rewrites.

This means a forbidden phrase split across multiple streamed tokens (e.g. `"we "`, `"guarantee "`, `"100% "`, `"security "`) still gets caught and rewritten as a whole, instead of leaking token-by-token before the pattern is recognizable.

## Install

```bash
pip install -r requirements.txt
```

## Usage

```python
from fastapi import FastAPI
from semantic_firewall.models import RuleDefinition
from semantic_firewall.engine import FirewallEngine
from semantic_firewall.middleware import FastAPIFirewallRoute

rules = [
    RuleDefinition(
        id="legal_exception",
        priority=2,
        condition_lambda=lambda ctx, txt: "we guarantee 100% security" in ctx,
        transform_lambda=lambda txt: txt.replace(
            "we guarantee 100% security", "we maintain rigorous security frameworks"
        ),
    ),
    RuleDefinition(
        id="standard_enterprise",
        priority=1,
        condition_lambda=lambda ctx, txt: True,
        transform_lambda=lambda txt: txt,
    ),
]
engine = FirewallEngine(rules)

class FirewalledRoute(FastAPIFirewallRoute):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, engine=engine, **kwargs)

app = FastAPI()
app.router.route_class = FirewalledRoute  # must be set this way — see gotcha below

@app.get("/stream")
async def stream_endpoint():
    ...  # returns a StreamingResponse of OpenAI-style SSE chunks
```

`FastAPIFirewallRoute` intercepts any route returning a `StreamingResponse` of OpenAI-style SSE (`data: {...}\n\n`), decodes each chunk, runs it through `engine.stream_filter`, and re-encodes the (possibly rewritten) output back into SSE.

### Gotcha: wiring the route class

`FastAPI(route_class=...)` is **not** a valid `FastAPI()` constructor argument in modern FastAPI (it's silently accepted and ignored, since `FastAPI.__init__` doesn't define that parameter) — routes will silently fall back to the default `APIRoute`, and the firewall will never run, with no error raised. Always set it on the router instead, before registering routes:

```python
app = FastAPI()
app.router.route_class = FirewalledRoute
```

## Tests

```bash
pytest
```
