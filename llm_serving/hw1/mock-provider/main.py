"""Mock OpenAI-compatible LLM provider.

Configured entirely via environment variables:
  PROVIDER_NAME     – display name (default: mock-provider)
  SUPPORTED_MODELS  – comma-separated model IDs this instance serves
  BASE_LATENCY      – base response delay in seconds (default: 0.3)
  LATENCY_JITTER    – random extra delay 0..LATENCY_JITTER (default: 0.2)
  ERROR_RATE        – probability of returning HTTP 500 (default: 0.0)
  PORT              – listening port (default: 8001)
"""

import asyncio
import json
import os
import random
import time
import uuid

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Histogram,
    generate_latest,
)

PROVIDER_NAME = os.getenv("PROVIDER_NAME", "mock-provider")
SUPPORTED_MODELS = os.getenv("SUPPORTED_MODELS", "mock-gpt-3.5").split(",")
BASE_LATENCY = float(os.getenv("BASE_LATENCY", "0.3"))
LATENCY_JITTER = float(os.getenv("LATENCY_JITTER", "0.2"))
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.0"))

MOCK_RESPONSES = [
    "I am {model} on {provider}. Here is my response to your query.",
    "Hello from {provider}! Model {model} processed your request successfully.",
    "This is a mock LLM response from {provider} ({model}). Input received.",
    "Greetings from {provider}! Running {model} — how can I assist you today?",
    "Mock response from {provider}/{model}: your request has been processed.",
]

app = FastAPI(title=f"Mock LLM: {PROVIDER_NAME}")

_req_counter = Counter(
    "mock_provider_requests_total",
    "Total requests received by mock provider",
    ["model", "provider"],
)
_req_latency = Histogram(
    "mock_provider_request_duration_seconds",
    "Simulated request latency",
    ["model", "provider"],
)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "provider": PROVIDER_NAME,
        "models": SUPPORTED_MODELS,
    }


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
def list_models():
    return {
        "object": "list",
        "data": [
            {
                "id": m,
                "object": "model",
                "created": int(time.time()),
                "owned_by": PROVIDER_NAME,
            }
            for m in SUPPORTED_MODELS
        ],
    }


async def _sse_generator(response_text: str, model: str):
    """Yield SSE chunks word-by-word to simulate token streaming."""
    completion_id = f"chatcmpl-{uuid.uuid4().hex[:8]}"
    words = response_text.split()

    for i, word in enumerate(words):
        chunk = {
            "id": completion_id,
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": word + (" " if i < len(words) - 1 else "")},
                    "finish_reason": None,
                }
            ],
        }
        yield f"data: {json.dumps(chunk)}\n\n"
        await asyncio.sleep(0.04)  # simulate token generation delay

    # Final chunk signals end of stream
    final = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": int(time.time()),
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
    }
    yield f"data: {json.dumps(final)}\n\n"
    yield "data: [DONE]\n\n"


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    body = await request.json()
    model = body.get("model", SUPPORTED_MODELS[0])
    stream = body.get("stream", False)
    messages = body.get("messages", [])

    if model not in SUPPORTED_MODELS:
        raise HTTPException(
            status_code=422,
            detail=f"Model {model!r} not served by {PROVIDER_NAME}. Available: {SUPPORTED_MODELS}",
        )

    if random.random() < ERROR_RATE:
        raise HTTPException(status_code=500, detail=f"Simulated error from {PROVIDER_NAME}")

    delay = BASE_LATENCY + random.uniform(0, LATENCY_JITTER)
    await asyncio.sleep(delay)

    response_text = random.choice(MOCK_RESPONSES).format(
        provider=PROVIDER_NAME, model=model
    )

    prompt_tokens = sum(len(m.get("content", "").split()) for m in messages)
    completion_tokens = len(response_text.split())

    _req_counter.labels(model=model, provider=PROVIDER_NAME).inc()
    _req_latency.labels(model=model, provider=PROVIDER_NAME).observe(delay)

    if stream:
        return StreamingResponse(
            _sse_generator(response_text, model),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return {
        "id": f"chatcmpl-{uuid.uuid4().hex[:8]}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": response_text},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }
