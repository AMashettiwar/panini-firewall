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
    assert latency_per_token < 0.002, f"Latency {latency_per_token:.4f}s exceeds 2ms target"

@pytest.mark.asyncio
async def test_utsarga_apavada_rewrite():
    rules = [
        RuleDefinition(
            id="legal_exception",
            priority=2,
            condition_lambda=lambda ctx, txt: "we guarantee 100% security" in ctx,
            # FIX: Use .replace() so extra look-ahead buffer text is preserved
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
    
    app = FastAPI(route_class=FastAPIFirewallRoute(engine=engine))
    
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
    
    content = ""
    with client.stream("GET", "/stream") as response:
        for line in response.iter_lines():
            if line.startswith("data: ") and "[DONE]" not in line:
                data = json.loads(line[6:])
                if data["choices"][0]["delta"].get("content"):
                    content += data["choices"][0]["delta"]["content"]
                
    assert content == "we maintain rigorous security frameworks in our app."
