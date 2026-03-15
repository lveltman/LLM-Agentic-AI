"""LLM Load Balancer — hw1.

Routes /v1/chat/completions requests to upstream mock (or real) LLM providers:
  - Model-aware routing: each model maps to one or more upstream providers.
  - Weighted round-robin: providers with weight=2 receive 2× the traffic.
  - Streaming pass-through: SSE responses are forwarded without buffering.
  - OpenTelemetry metrics exported in Prometheus format at /metrics.

Upstream provider table is defined in PROVIDER_ROUTES below and can be
extended via OPENAI_API_KEY / ANTHROPIC_API_KEY environment variables.
"""

import itertools
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional

import httpx
import psutil
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response, StreamingResponse
from opentelemetry import metrics
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.metrics import Observation
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.resources import Resource
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("llm-lb")

# ---------------------------------------------------------------------------
# Provider routing table
# ---------------------------------------------------------------------------
# Each model key maps to a list of provider dicts.
# Fields: url (str), name (str), weight (int, default 1), api_key (str)
#
# Weight implements weighted round-robin: a provider with weight=2 is
# inserted twice into the cycle and receives 2× more requests than weight=1.
# ---------------------------------------------------------------------------

PROVIDER_ROUTES: dict[str, list[dict]] = {
    # mock-gpt-3.5 is served by two replicas → demonstrates round-robin
    "mock-gpt-3.5": [
        {
            "url": os.getenv("PROVIDER_1_URL", "http://mock-provider-1:8001"),
            "name": "mock-provider-1",
            "weight": 2,
        },
        {
            "url": os.getenv("PROVIDER_2_URL", "http://mock-provider-2:8002"),
            "name": "mock-provider-2",
            "weight": 1,
        },
    ],
    # mock-gpt-4 served by both replicas with equal weight
    "mock-gpt-4": [
        {
            "url": os.getenv("PROVIDER_1_URL", "http://mock-provider-1:8001"),
            "name": "mock-provider-1",
            "weight": 1,
        },
        {
            "url": os.getenv("PROVIDER_2_URL", "http://mock-provider-2:8002"),
            "name": "mock-provider-2",
            "weight": 1,
        },
    ],
    # mock-claude-3 served exclusively by provider-3
    "mock-claude-3": [
        {
            "url": os.getenv("PROVIDER_3_URL", "http://mock-provider-3:8003"),
            "name": "mock-provider-3",
            "weight": 1,
        },
    ],
}

# Extend with real OpenAI if key is present
if os.getenv("OPENAI_API_KEY"):
    for model in ("gpt-4o", "gpt-4o-mini", "gpt-3.5-turbo"):
        PROVIDER_ROUTES[model] = [
            {
                "url": "https://api.openai.com",
                "name": "openai",
                "weight": 1,
                "api_key": os.getenv("OPENAI_API_KEY", ""),
            }
        ]


# ---------------------------------------------------------------------------
# Weighted round-robin selector
# ---------------------------------------------------------------------------


class ProviderSelector:
    """Thread-safe weighted round-robin selection per model."""

    def __init__(self, routes: dict[str, list[dict]]) -> None:
        self._cycles: dict[str, itertools.cycle] = {}
        self._locks: dict[str, threading.Lock] = {}

        for model, providers in routes.items():
            # Expand list by weight so simple round-robin achieves weighting.
            # weight=2 → provider appears twice → gets 2× more requests.
            expanded = []
            for p in providers:
                expanded.extend([p] * max(1, p.get("weight", 1)))
            self._cycles[model] = itertools.cycle(expanded)
            self._locks[model] = threading.Lock()

    def pick(self, model: str) -> Optional[dict]:
        if model not in self._cycles:
            return None
        with self._locks[model]:
            return next(self._cycles[model])

    @property
    def models(self) -> list[str]:
        return list(self._cycles.keys())


# ---------------------------------------------------------------------------
# Application state (initialised in lifespan)
# ---------------------------------------------------------------------------

_selector: Optional[ProviderSelector] = None
_req_counter = None
_req_histogram = None
_active_gauge = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _selector, _req_counter, _req_histogram, _active_gauge

    # --- OpenTelemetry: Prometheus exporter --------------------------------
    resource = Resource.create({"service.name": "llm-load-balancer"})
    reader = PrometheusMetricReader()
    provider = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(provider)

    meter = metrics.get_meter("llm-load-balancer", version="1.0.0")

    # Counter: total requests (becomes llm_requests_total in Prometheus)
    _req_counter = meter.create_counter(
        name="llm_requests",
        description="Total LLM proxy requests",
        unit="1",
    )

    # Histogram: request latency with explicit buckets
    _req_histogram = meter.create_histogram(
        name="llm_request_duration_seconds",
        description="End-to-end request latency",
        unit="s",
    )

    # UpDownCounter: in-flight requests (gauge semantics)
    _active_gauge = meter.create_up_down_counter(
        name="llm_active_requests",
        description="Currently in-flight requests",
        unit="1",
    )

    # Observable gauges polled on each Prometheus scrape
    def _cpu_cb(_options):
        yield Observation(psutil.cpu_percent(interval=None))

    def _mem_cb(_options):
        yield Observation(psutil.Process().memory_info().rss / 1_048_576)

    meter.create_observable_gauge(
        "llm_cpu_percent",
        callbacks=[_cpu_cb],
        description="Process CPU usage (%)",
    )
    meter.create_observable_gauge(
        "llm_memory_mb",
        callbacks=[_mem_cb],
        description="Process memory usage (MB)",
    )

    # --- Provider selector -------------------------------------------------
    _selector = ProviderSelector(PROVIDER_ROUTES)
    logger.info(
        "LLM Load Balancer ready. Available models: %s", _selector.models
    )

    yield

    logger.info("LLM Load Balancer shutting down.")


app = FastAPI(
    title="LLM Load Balancer",
    version="1.0.0",
    description="OpenAI-compatible proxy with weighted round-robin balancing.",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Utility routes
# ---------------------------------------------------------------------------


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "llm-load-balancer",
        "models": _selector.models if _selector else [],
    }


@app.get("/metrics")
async def metrics_endpoint():
    """Prometheus metrics endpoint (OpenTelemetry + prometheus_client)."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
async def list_models():
    if not _selector:
        raise HTTPException(status_code=503, detail="Not initialised")
    return {
        "object": "list",
        "data": [
            {"id": m, "object": "model", "created": int(time.time())}
            for m in _selector.models
        ],
    }


# ---------------------------------------------------------------------------
# Proxy helpers
# ---------------------------------------------------------------------------


async def _stream_proxy(
    url: str,
    headers: dict,
    body: dict,
    provider_name: str,
    model: str,
    start_time: float,
) -> AsyncIterator[bytes]:
    """Async generator that forwards SSE chunks from the upstream provider."""
    # timeout=None on read: LLM streams are arbitrarily long.
    timeout = httpx.Timeout(connect=10.0, read=None, write=10.0, pool=5.0)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            async with client.stream(
                "POST",
                f"{url}/v1/chat/completions",
                headers=headers,
                json=body,
            ) as resp:
                async for chunk in resp.aiter_bytes():
                    if chunk:
                        yield chunk

        duration = time.monotonic() - start_time
        attrs = {"provider": provider_name, "model": model, "status": "200", "stream": "true"}
        _req_counter.add(1, attrs)
        _req_histogram.record(duration, {"provider": provider_name, "model": model})
        logger.info(
            "stream done provider=%s model=%s duration=%.3fs",
            provider_name, model, duration,
        )
    except Exception as exc:
        duration = time.monotonic() - start_time
        attrs = {"provider": provider_name, "model": model, "status": "502", "stream": "true"}
        _req_counter.add(1, attrs)
        _req_histogram.record(duration, {"provider": provider_name, "model": model})
        logger.error("stream error provider=%s model=%s: %s", provider_name, model, exc)
    finally:
        if _active_gauge:
            _active_gauge.add(-1)


# ---------------------------------------------------------------------------
# Main proxy route
# ---------------------------------------------------------------------------


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    if not _selector:
        raise HTTPException(status_code=503, detail="Service not initialised")

    body = await request.json()
    model: str = body.get("model", "")
    stream: bool = body.get("stream", False)

    provider = _selector.pick(model)
    if provider is None:
        raise HTTPException(
            status_code=404,
            detail=f"No provider configured for model {model!r}. Available: {_selector.models}",
        )

    url: str = provider["url"]
    provider_name: str = provider["name"]
    api_key: str = provider.get("api_key", "mock-key")

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }

    logger.info(
        "→ model=%s provider=%s stream=%s",
        model, provider_name, stream,
    )

    _active_gauge.add(1)
    start_time = time.monotonic()

    if stream:
        return StreamingResponse(
            _stream_proxy(url, headers, body, provider_name, model, start_time),
            media_type="text/event-stream",
            headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"},
        )

    # --- Non-streaming path ------------------------------------------------
    timeout = httpx.Timeout(connect=10.0, read=120.0, write=10.0, pool=5.0)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.post(
                f"{url}/v1/chat/completions",
                headers=headers,
                json=body,
            )

        duration = time.monotonic() - start_time
        attrs = {
            "provider": provider_name,
            "model": model,
            "status": str(resp.status_code),
            "stream": "false",
        }
        _req_counter.add(1, attrs)
        _req_histogram.record(duration, {"provider": provider_name, "model": model})
        _active_gauge.add(-1)

        logger.info(
            "← model=%s provider=%s status=%d duration=%.3fs",
            model, provider_name, resp.status_code, duration,
        )

        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type=resp.headers.get("content-type", "application/json"),
        )

    except Exception as exc:
        duration = time.monotonic() - start_time
        _req_counter.add(
            1,
            {"provider": provider_name, "model": model, "status": "502", "stream": "false"},
        )
        _req_histogram.record(duration, {"provider": provider_name, "model": model})
        _active_gauge.add(-1)
        logger.error("proxy error provider=%s model=%s: %s", provider_name, model, exc)
        raise HTTPException(status_code=502, detail=f"Upstream error: {exc}")
