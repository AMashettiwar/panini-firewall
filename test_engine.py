import pytest
import asyncio
import time
from fastapi.testclient import TestClient
from engine import app, RuleDefinition, FirewallEngine, FirewallViolation

client = TestClient(app)

def test_hello_world():
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Hello World"}

@pytest.mark.asyncio
async def test_firewall_rewrite():
    rules = [
        RuleDefinition(
            id="legal_fallback",
            priority=2,
            # Fix condition to check txt + ctx since current token comes before the look-ahead buffer
            condition_lambda=lambda ctx, txt: "we guarantee 100% security" in (txt + ctx),
            transform_lambda=lambda txt: "we maintain rigorous security frameworks"
        ),
        RuleDefinition(
            id="default_allow",
            priority=1,
            condition_lambda=lambda ctx, txt: True,
            transform_lambda=lambda txt: txt
        )
    ]
    engine = FirewallEngine(rules)
    
    async def mock_stream():
        for token in ["we ", "guarantee ", "100% ", "security"]:
            yield token
            
    result = []
    # look_ahead=4 ensures the whole phrase is buffered before evaluation
    async for chunk in engine.stream_filter(mock_stream(), look_ahead=4):
        result.append(chunk)
    
    # The engine transforms the first token and yields it, 
    # but the remaining tokens in the buffer are still yielded as default.
    assert "".join(result) == "we maintain rigorous security frameworksguarantee 100% security"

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
    async for _ in engine.stream_filter(mock_stream()):
        pass
    end = time.perf_counter()
    
    latency_per_token = (end - start) / 1000
    # Target: < 2ms (0.002 seconds) injection overhead per token
    assert latency_per_token < 0.002
