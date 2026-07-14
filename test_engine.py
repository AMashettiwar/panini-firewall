import pytest
import time
import json
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.responses import StreamingResponse
from semantic_firewall.models import RuleDefinition, FirewallViolation
from semantic_firewall.engine import FirewallEngine
from semantic_firewall.middleware import FastAPIFirewallRoute

@pytest.mark.asyncio
async def test_benchmark_latency():
    """Benchmark: Measure processing latency overhead per token. Target: < 2ms."""
    rules = [
        RuleDefinition(id="default", priority=1, condition_lambda=lambda c, t: True, transform_lambda=lambda t: t)
    ]
    engine = FirewallEngine(rules)
    async def mock_stream():
        for _ in range(1000):
            yield "token "
    start = time.perf_counter()
    async for _ in engine.stream_filter(mock_stream(), look_ahead=5):
        pass
    end = time.perf_counter()
    latency_per_token = (end - start) / 1000
    assert latency_per_token < 0.002

@pytest.mark.asyncio
async def test_utsarga_apavada_rewrite():
    """Validation: Exception Rule (P2) intercepts and rewrites forbidden phrase context."""
    rules = [
        RuleDefinition(
            id="legal_exception",
            priority=2,
            condition_lambda=lambda ctx, txt: "we guarantee 100% security" in ctx,
            transform_lambda=lambda txt: txt.replace("we guarantee 100% security", "we maintain rigorous security frameworks")
        ),
        RuleDefinition(
            id="standard_enterprise",
            priority=1,
            condition_lambda=lambda ctx, txt: True,
            transform_lambda=lambda txt: txt
        )
    ]
    engine = FirewallEngine(rules)
    async def mock_stream():
        for token in ["we ", "guarantee ", "100% ", "security ", "in ", "our ", "app."]:
            yield token
    result = []
    async for chunk in engine.stream_filter(mock_stream(), look_ahead=4):
        result.append(chunk)
    assert "".join(result) == "we maintain rigorous security frameworks in our app."

def test_fastapi_middleware_integration():
    """Integration: Ensure FastAPI route hooks into OpenAI streaming format correctly."""
    rules = [
        RuleDefinition(
            id="legal_exception",
            priority=2,
            condition_lambda=lambda ctx, txt: "we guarantee 100% security" in ctx,
            transform_lambda=lambda txt: txt.replace("we guarantee 100% security", "we maintain rigorous security frameworks")
        ),
        RuleDefinition(
            id="standard_enterprise",
            priority=1,
            condition_lambda=lambda ctx, txt: True,
            transform_lambda=lambda txt: txt
        )
    ]
    engine = FirewallEngine(rules)
    
    class TestFirewallRoute(FastAPIFirewallRoute):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, engine=engine, **kwargs)

    app = FastAPI()
    app.router.route_class = TestFirewallRoute

    @app.get("/stream")
    async def stream_endpoint():
        async def mock_openai_stream():
            for token in ["we ", "guarantee ", "100% ", "security ", "in ", "our ", "app."]:
                chunk = {
                    "id": "chatcmpl-test",
                    "choices": [{"delta": {"content": token}}]
                }
                yield f"data: {json.dumps(chunk)}\n\n".encode('utf-8')
            yield b'data: [DONE]\n\n'
        return StreamingResponse(mock_openai_stream(), media_type="text/event-stream")

    client = TestClient(app)
    
    # Use standard GET to force synchronous evaluation of the stream buffer
    response = client.get("/stream")
    content = ""
    for line in response.text.splitlines():
        if line.startswith("data: ") and "[DONE]" not in line:
            data = json.loads(line[6:])
            if data["choices"][0]["delta"].get("content"):
                content += data["choices"][0]["delta"]["content"]
                
    assert content == "we maintain rigorous security frameworks in our app."
