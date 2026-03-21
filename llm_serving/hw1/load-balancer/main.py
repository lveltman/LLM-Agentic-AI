"""LLM Load Balancer — hw1_1 + hw1_2 + hw1_3.

hw1_1: weighted round-robin, OTel metrics, streaming pass-through.
hw1_2: latency-based + health-aware routing, circuit breakers, TTFT/TPOT,
       token counting, cost tracking, MLflow tracing, dynamic provider sync.
hw1_3: guardrails (prompt-injection / secret-leak filter),
       API-key authorization, load-test scenarios.
"""

import asyncio
import itertools
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional

import httpx
import psutil
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from opentelemetry import metrics
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.metrics import Observation
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.resources import Resource
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from router import AgentRouter
from guardrails import check as guardrail_check
from auth import verify_token

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("llm-lb")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ROUTING_STRATEGY = os.getenv("ROUTING_STRATEGY", "health_aware")
# round_robin | latency_based | health_aware

# hw1_3: guardrails config
GUARDRAILS_ENABLED = os.getenv("GUARDRAILS_ENABLED", "true").lower() == "true"
GUARDRAILS_CHECK_PII = os.getenv("GUARDRAILS_CHECK_PII", "false").lower() == "true"

REGISTRY_URL = os.getenv("REGISTRY_URL", "")
REGISTRY_SYNC_INTERVAL = int(os.getenv("REGISTRY_SYNC_INTERVAL", "60"))

CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
CB_RECOVERY_TIMEOUT = float(os.getenv("CB_RECOVERY_TIMEOUT", "30.0"))
EMA_ALPHA = float(os.getenv("SELECTOR_EMA_ALPHA", "0.2"))

MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "")
MLFLOW_EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "llm-load-balancer")

# ---------------------------------------------------------------------------
# Provider routing table (static; supplemented by registry at runtime)
# ---------------------------------------------------------------------------

# Price per token in USD. Used for cost estimation.
_TOKEN_PRICES: dict[str, tuple[float, float]] = {
    # (input_usd_per_token, output_usd_per_token)
    "mock-gpt-3.5": (0.0000005, 0.0000015),
    "mock-gpt-4":   (0.000003,  0.000006),
    "mock-claude-3":(0.000001,  0.000003),
    "gpt-4o":       (0.0000025, 0.00001),
    "gpt-4o-mini":  (0.00000015, 0.0000006),
    "gpt-3.5-turbo":(0.0000005, 0.0000015),
}

PROVIDER_ROUTES: dict[str, list[dict]] = {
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
    "mock-claude-3": [
        {
            "url": os.getenv("PROVIDER_3_URL", "http://mock-provider-3:8003"),
            "name": "mock-provider-3",
            "weight": 1,
        },
    ],
}

if os.getenv("OPENAI_API_KEY"):
    for _m in ("gpt-4o", "gpt-4o-mini", "gpt-3.5-turbo"):
        PROVIDER_ROUTES[_m] = [
            {
                "url": "https://api.openai.com",
                "name": "openai",
                "weight": 1,
                "api_key": os.getenv("OPENAI_API_KEY", ""),
            }
        ]


# ---------------------------------------------------------------------------
# Circuit breaker
# ---------------------------------------------------------------------------


class CircuitBreaker:
    """Per-provider circuit breaker: closed → open → half-open → closed."""

    def __init__(self, name: str) -> None:
        self.name = name
        self._state = "closed"       # closed | open | half_open
        self._fail_count = 0
        self._opened_at = 0.0
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        with self._lock:
            if self._state == "open":
                if time.monotonic() - self._opened_at >= CB_RECOVERY_TIMEOUT:
                    self._state = "half_open"
                    logger.info("Circuit HALF-OPEN → testing %s", self.name)
            return self._state

    @property
    def is_open(self) -> bool:
        return self.state == "open"

    def on_success(self) -> None:
        with self._lock:
            if self._state in ("open", "half_open"):
                logger.info("Circuit CLOSED (recovered) %s", self.name)
            self._state = "closed"
            self._fail_count = 0

    def on_failure(self) -> None:
        with self._lock:
            self._fail_count += 1
            if self._fail_count >= CB_FAILURE_THRESHOLD and self._state != "open":
                logger.warning(
                    "Circuit OPEN for %s after %d failures", self.name, self._fail_count
                )
                self._state = "open"
                self._opened_at = time.monotonic()


# ---------------------------------------------------------------------------
# Smart selector
# ---------------------------------------------------------------------------


class SmartSelector:
    """Routes requests using round-robin, latency-based, or health-aware strategy."""

    def __init__(self, routes: dict[str, list[dict]], strategy: str = "health_aware") -> None:
        self.strategy = strategy

        # provider_name → (url, api_key)
        self._provider_info: dict[str, dict] = {}
        # provider_name → CircuitBreaker
        self._cb: dict[str, CircuitBreaker] = {}
        # provider_name → EMA latency in seconds (lower = faster)
        self._ema: dict[str, float] = {}
        # model → list of unique provider names (ordered by weight for RR)
        self._model_providers: dict[str, list[str]] = {}
        # round-robin cycles and locks
        self._rr_cycles: dict[str, itertools.cycle] = {}
        self._rr_locks: dict[str, threading.Lock] = {}

        for model, providers in routes.items():
            self._register_model(model, providers)

    def _register_model(self, model: str, providers: list[dict]) -> None:
        unique: list[str] = []
        weighted: list[str] = []
        for p in providers:
            name = p["name"]
            if name not in self._provider_info:
                self._provider_info[name] = {
                    "url": p["url"],
                    "api_key": p.get("api_key", "mock-key"),
                }
                self._cb[name] = CircuitBreaker(name)
                self._ema[name] = float("inf")  # unknown until first response
            if name not in unique:
                unique.append(name)
            weighted.extend([name] * max(1, p.get("weight", 1)))
        self._model_providers[model] = unique
        self._rr_cycles[model] = itertools.cycle(weighted)
        self._rr_locks[model] = threading.Lock()

    def pick(self, model: str) -> Optional[dict]:
        """Return provider dict with keys: name, url, api_key."""
        names = self._model_providers.get(model)
        if not names:
            return None

        available = [n for n in names if not self._cb[n].is_open]
        if not available:
            logger.warning("All circuits open for model=%s, fail-open", model)
            available = names  # allow anyway

        if self.strategy == "round_robin":
            with self._rr_locks[model]:
                rr = self._rr_cycles[model]
                for _ in range(len(names) * 2):
                    name = next(rr)
                    if not self._cb[name].is_open:
                        return self._make_result(name)
            return self._make_result(available[0])

        elif self.strategy == "latency_based":
            best = min(available, key=lambda n: self._ema[n])
            return self._make_result(best)

        else:  # health_aware
            def _score(n: str) -> float:
                state_penalty = {"closed": 0.0, "half_open": 0.5, "open": 100.0}
                return state_penalty.get(self._cb[n].state, 0.0) + self._ema.get(n, 1.0)

            best = min(available, key=_score)
            return self._make_result(best)

    def _make_result(self, name: str) -> dict:
        info = self._provider_info[name]
        return {"name": name, "url": info["url"], "api_key": info["api_key"]}

    def record_outcome(self, provider_name: str, latency_s: float, success: bool) -> None:
        cb = self._cb.get(provider_name)
        if cb:
            if success:
                cb.on_success()
            else:
                cb.on_failure()
        # Update EMA (skip if first successful read after cold start)
        if success and provider_name in self._ema:
            prev = self._ema[provider_name]
            if prev == float("inf"):
                self._ema[provider_name] = latency_s
            else:
                self._ema[provider_name] = EMA_ALPHA * latency_s + (1 - EMA_ALPHA) * prev

    def merge_from_registry(self, providers: list[dict]) -> None:
        """Add provider routes received from the agent-registry."""
        for p in providers:
            for model in p.get("models", []):
                if model not in self._model_providers:
                    self._register_model(model, [p])
                    logger.info("Registry sync: added %s → %s", model, p["name"])

    def circuit_states(self) -> dict[str, dict]:
        return {
            name: {
                "state": cb.state,
                "ema_latency_s": round(self._ema.get(name, 0), 4),
            }
            for name, cb in self._cb.items()
        }

    @property
    def models(self) -> list[str]:
        return list(self._model_providers.keys())


# ---------------------------------------------------------------------------
# Cost estimation
# ---------------------------------------------------------------------------


def _estimate_cost(model: str, input_tokens: int, output_tokens: int) -> float:
    prices = _TOKEN_PRICES.get(model, (0.000001, 0.000002))
    return input_tokens * prices[0] + output_tokens * prices[1]


# ---------------------------------------------------------------------------
# MLflow logging (fire-and-forget in thread pool)
# ---------------------------------------------------------------------------

_mlflow_executor: Optional[ThreadPoolExecutor] = None


def _mlflow_log(
    model: str,
    provider: str,
    stream: bool,
    duration_s: float,
    input_tokens: int,
    output_tokens: int,
    cost_usd: float,
    status_code: int = 200,
    ttft_s: Optional[float] = None,
    tpot_ms: Optional[float] = None,
) -> None:
    if not MLFLOW_URI:
        return
    try:
        import mlflow  # local import; avoids crash if not installed

        mlflow.set_tracking_uri(MLFLOW_URI)
        mlflow.set_experiment(MLFLOW_EXPERIMENT)
        with mlflow.start_run(run_name=f"{model}-{provider}"):
            mlflow.set_tags({"model": model, "provider": provider, "stream": str(stream)})
            log = {
                "duration_s": duration_s,
                "input_tokens": float(input_tokens),
                "output_tokens": float(output_tokens),
                "total_tokens": float(input_tokens + output_tokens),
                "cost_usd": cost_usd,
                "status_code": float(status_code),
            }
            if ttft_s is not None:
                log["ttft_ms"] = ttft_s * 1000
            if tpot_ms is not None:
                log["tpot_ms"] = tpot_ms
            mlflow.log_metrics(log)
    except Exception as exc:
        logger.debug("MLflow log failed: %s", exc)


def _submit_mlflow(**kwargs) -> None:
    if _mlflow_executor:
        _mlflow_executor.submit(_mlflow_log, **kwargs)


# ---------------------------------------------------------------------------
# Prometheus gauge for circuit breaker (prometheus_client, not OTel)
# ---------------------------------------------------------------------------

_cb_gauge = Gauge(
    "llm_circuit_breaker_state",
    "Circuit breaker state: 0=closed 1=half_open 2=open",
    ["provider"],
)
_CB_NUMERIC = {"closed": 0, "half_open": 1, "open": 2}

# hw1_3: guardrail violations counter (prometheus_client, not OTel — needs dynamic labels)
_guardrail_blocked = Gauge(
    "llm_guardrail_blocked_total",
    "Requests blocked by guardrails",
    ["category"],
)


# ---------------------------------------------------------------------------
# Application state
# ---------------------------------------------------------------------------

_selector: Optional[SmartSelector] = None
_agent_router: Optional[AgentRouter] = None

# OTel metrics
_req_counter = None
_req_histogram = None
_active_gauge = None
_ttft_histogram = None
_tpot_histogram = None
_input_tokens_counter = None
_output_tokens_counter = None
_cost_counter = None


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _selector, _agent_router, _mlflow_executor
    global _req_counter, _req_histogram, _active_gauge
    global _ttft_histogram, _tpot_histogram
    global _input_tokens_counter, _output_tokens_counter, _cost_counter

    # OTel setup
    resource = Resource.create({"service.name": "llm-load-balancer"})
    reader = PrometheusMetricReader()
    otel_provider = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(otel_provider)

    meter = metrics.get_meter("llm-load-balancer", version="2.0.0")

    _req_counter = meter.create_counter("llm_requests", description="Total LLM proxy requests")
    _req_histogram = meter.create_histogram("llm_request_duration_seconds", unit="s")
    _active_gauge = meter.create_up_down_counter("llm_active_requests")

    # hw1_2: TTFT / TPOT
    _ttft_histogram = meter.create_histogram(
        "llm_ttft_seconds", description="Time to first token (streaming)", unit="s"
    )
    _tpot_histogram = meter.create_histogram(
        "llm_tpot_ms", description="Time per output token (ms)", unit="ms"
    )

    # hw1_2: tokens + cost
    _input_tokens_counter = meter.create_counter("llm_input_tokens", description="Input tokens")
    _output_tokens_counter = meter.create_counter("llm_output_tokens", description="Output tokens")
    _cost_counter = meter.create_counter("llm_cost_usd", description="Estimated cost USD")

    def _cpu_cb(_):
        yield Observation(psutil.cpu_percent(interval=None))

    def _mem_cb(_):
        yield Observation(psutil.Process().memory_info().rss / 1_048_576)

    meter.create_observable_gauge("llm_cpu_percent", callbacks=[_cpu_cb])
    meter.create_observable_gauge("llm_memory_mb", callbacks=[_mem_cb])

    # Selector
    _selector = SmartSelector(PROVIDER_ROUTES, strategy=ROUTING_STRATEGY)
    if REGISTRY_URL:
        _agent_router = AgentRouter(registry_url=REGISTRY_URL, lb_url="http://localhost:8000")

    # MLflow thread pool
    if MLFLOW_URI:
        _mlflow_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="mlflow")

    # Background tasks
    if REGISTRY_URL:
        asyncio.create_task(_registry_sync_loop())
    asyncio.create_task(_cb_gauge_loop())

    logger.info(
        "LLM Load Balancer ready | strategy=%s | models=%s | mlflow=%s",
        ROUTING_STRATEGY,
        _selector.models,
        bool(MLFLOW_URI),
    )

    yield

    if _mlflow_executor:
        _mlflow_executor.shutdown(wait=False)
    logger.info("LLM Load Balancer shutting down.")


app = FastAPI(
    title="LLM Load Balancer",
    version="3.0.0",
    description="OpenAI-compatible proxy with smart routing, circuit breakers, guardrails, and auth.",
    lifespan=lifespan,
)


# hw1_3: auth middleware — runs before every request
@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    try:
        await verify_token(request)
    except HTTPException as exc:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
    return await call_next(request)


# ---------------------------------------------------------------------------
# Background tasks
# ---------------------------------------------------------------------------


async def _registry_sync_loop() -> None:
    while True:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(f"{REGISTRY_URL}/providers")
                if resp.status_code == 200:
                    providers = resp.json().get("providers", [])
                    if _selector:
                        _selector.merge_from_registry(providers)
        except Exception as exc:
            logger.debug("Registry sync failed: %s", exc)
        await asyncio.sleep(REGISTRY_SYNC_INTERVAL)


async def _cb_gauge_loop() -> None:
    while True:
        if _selector:
            for name, info in _selector.circuit_states().items():
                _cb_gauge.labels(provider=name).set(_CB_NUMERIC.get(info["state"], 0))
        await asyncio.sleep(5)


# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "llm-load-balancer",
        "strategy": ROUTING_STRATEGY,
        "models": _selector.models if _selector else [],
    }


@app.get("/health/providers")
async def health_providers():
    """Circuit breaker + EMA latency per provider."""
    return {"providers": _selector.circuit_states() if _selector else {}}


@app.post("/v1/agent/route")
async def route_agent(request: Request):
    """Select the best agent for a user message.

    Body: {"message": "...", "strategy": "keyword" | "llm"}
    """
    if not _agent_router:
        raise HTTPException(503, "Agent registry not configured (set REGISTRY_URL)")
    body = await request.json()
    message = body.get("message", "")
    if not message:
        raise HTTPException(422, "Field 'message' is required")
    strategy = body.get("strategy", "keyword")
    return await _agent_router.route(message, strategy)


@app.get("/metrics")
async def metrics_endpoint():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/models")
async def list_models():
    if not _selector:
        raise HTTPException(503, "Not initialised")
    return {
        "object": "list",
        "data": [{"id": m, "object": "model", "created": int(time.time())} for m in _selector.models],
    }


# ---------------------------------------------------------------------------
# Streaming proxy (with TTFT / TPOT measurement)
# ---------------------------------------------------------------------------


async def _stream_proxy(
    url: str,
    headers: dict,
    body: dict,
    provider_name: str,
    model: str,
    start_time: float,
    input_tokens: int,
) -> AsyncIterator[bytes]:
    first_token_time: Optional[float] = None
    token_times: list[float] = []
    accumulated_text = ""
    sse_buf = ""

    timeout = httpx.Timeout(connect=10.0, read=None, write=10.0, pool=5.0)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            async with client.stream(
                "POST", f"{url}/v1/chat/completions", headers=headers, json=body
            ) as resp:
                async for raw_chunk in resp.aiter_bytes():
                    if not raw_chunk:
                        continue
                    yield raw_chunk  # forward immediately — never buffer

                    # Parse SSE lines for metrics; handle partial chunks
                    sse_buf += raw_chunk.decode("utf-8", errors="ignore")
                    while "\n\n" in sse_buf:
                        event, sse_buf = sse_buf.split("\n\n", 1)
                        for line in event.splitlines():
                            if not line.startswith("data: ") or line == "data: [DONE]":
                                continue
                            try:
                                data = json.loads(line[6:])
                                content = (
                                    data.get("choices", [{}])[0]
                                    .get("delta", {})
                                    .get("content", "")
                                )
                                if content:
                                    now = time.monotonic()
                                    if first_token_time is None:
                                        first_token_time = now
                                    token_times.append(now)
                                    accumulated_text += content
                            except Exception:
                                pass

        duration = time.monotonic() - start_time
        labels = {"provider": provider_name, "model": model}

        _req_counter.add(1, {**labels, "status": "200", "stream": "true"})
        _req_histogram.record(duration, labels)
        _active_gauge.add(-1)

        ttft_s = None
        if first_token_time is not None:
            ttft_s = first_token_time - start_time
            _ttft_histogram.record(ttft_s, labels)

        tpot_ms = None
        if len(token_times) > 1:
            tpot_ms = ((token_times[-1] - token_times[0]) / (len(token_times) - 1)) * 1000
            _tpot_histogram.record(tpot_ms, labels)

        output_tokens = len(accumulated_text.split()) if accumulated_text else 0
        _input_tokens_counter.add(input_tokens, labels)
        _output_tokens_counter.add(output_tokens, labels)

        cost = _estimate_cost(model, input_tokens, output_tokens)
        _cost_counter.add(cost, labels)

        _selector.record_outcome(provider_name, duration, success=True)

        logger.info(
            "stream done provider=%s model=%s %.3fs ttft=%.3fs tpot=%.1fms tokens=%d/%d cost=$%.6f",
            provider_name, model, duration,
            ttft_s or 0, tpot_ms or 0,
            input_tokens, output_tokens, cost,
        )

        _submit_mlflow(
            model=model, provider=provider_name, stream=True,
            duration_s=duration, input_tokens=input_tokens, output_tokens=output_tokens,
            cost_usd=cost, ttft_s=ttft_s, tpot_ms=tpot_ms,
        )

    except Exception as exc:
        duration = time.monotonic() - start_time
        labels = {"provider": provider_name, "model": model}
        _req_counter.add(1, {**labels, "status": "502", "stream": "true"})
        _req_histogram.record(duration, labels)
        _active_gauge.add(-1)
        _selector.record_outcome(provider_name, duration, success=False)
        logger.error("stream error provider=%s model=%s: %s", provider_name, model, exc)


# ---------------------------------------------------------------------------
# Main proxy route
# ---------------------------------------------------------------------------


@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    if not _selector:
        raise HTTPException(503, "Service not initialised")

    body = await request.json()
    model: str = body.get("model", "")
    stream: bool = body.get("stream", False)
    messages: list = body.get("messages", [])

    # hw1_3: guardrails
    if GUARDRAILS_ENABLED:
        gr = guardrail_check(messages, check_pii=GUARDRAILS_CHECK_PII)
        if not gr.allowed:
            _guardrail_blocked.labels(category=gr.category or "unknown").inc()
            logger.warning("Guardrail blocked: %s", gr.violation)
            raise HTTPException(400, detail={"blocked": True, "reason": gr.violation, "category": gr.category})

    provider = _selector.pick(model)
    if provider is None:
        raise HTTPException(
            404,
            f"No provider configured for model {model!r}. Available: {_selector.models}",
        )

    provider_name = provider["name"]
    url = provider["url"]
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {provider['api_key']}",
    }
    input_tokens = sum(len(m.get("content", "").split()) for m in messages)

    logger.info("→ model=%s provider=%s stream=%s tokens_in~=%d", model, provider_name, stream, input_tokens)

    _active_gauge.add(1)
    start_time = time.monotonic()

    if stream:
        return StreamingResponse(
            _stream_proxy(url, headers, body, provider_name, model, start_time, input_tokens),
            media_type="text/event-stream",
            headers={"X-Accel-Buffering": "no", "Cache-Control": "no-cache"},
        )

    # Non-streaming
    timeout = httpx.Timeout(connect=10.0, read=120.0, write=10.0, pool=5.0)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.post(f"{url}/v1/chat/completions", headers=headers, json=body)

        duration = time.monotonic() - start_time
        labels = {"provider": provider_name, "model": model}

        _req_counter.add(1, {**labels, "status": str(resp.status_code), "stream": "false"})
        _req_histogram.record(duration, labels)
        _active_gauge.add(-1)

        output_tokens = 0
        cost = 0.0
        if resp.status_code == 200:
            try:
                usage = resp.json().get("usage", {})
                input_tokens = usage.get("prompt_tokens", input_tokens)
                output_tokens = usage.get("completion_tokens", 0)
            except Exception:
                pass
            cost = _estimate_cost(model, input_tokens, output_tokens)
            _input_tokens_counter.add(input_tokens, labels)
            _output_tokens_counter.add(output_tokens, labels)
            _cost_counter.add(cost, labels)
            _selector.record_outcome(provider_name, duration, success=True)
        else:
            _selector.record_outcome(provider_name, duration, success=False)

        logger.info(
            "← model=%s provider=%s status=%d %.3fs tokens=%d/%d cost=$%.6f",
            model, provider_name, resp.status_code, duration, input_tokens, output_tokens, cost,
        )

        _submit_mlflow(
            model=model, provider=provider_name, stream=False,
            duration_s=duration, input_tokens=input_tokens, output_tokens=output_tokens,
            cost_usd=cost, status_code=resp.status_code,
        )

        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type=resp.headers.get("content-type", "application/json"),
        )

    except Exception as exc:
        duration = time.monotonic() - start_time
        _req_counter.add(1, {"provider": provider_name, "model": model, "status": "502", "stream": "false"})
        _req_histogram.record(duration, {"provider": provider_name, "model": model})
        _active_gauge.add(-1)
        _selector.record_outcome(provider_name, duration, success=False)
        logger.error("proxy error provider=%s model=%s: %s", provider_name, model, exc)
        raise HTTPException(502, f"Upstream error: {exc}")
