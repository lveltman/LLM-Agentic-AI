# HW1 — LLM Load Balancer Platform (Level 1)

## Architecture

```
                          ┌─────────────────────────────┐
                          │        Client / curl         │
                          └─────────────┬───────────────┘
                                        │ POST /v1/chat/completions
                          ┌─────────────▼───────────────┐
                          │      Load Balancer :8000     │
                          │  • Weighted round-robin      │
                          │  • Streaming pass-through    │
                          │  • OpenTelemetry metrics     │
                          │  GET /metrics  GET /health   │
                          └──────┬──────────┬────────────┘
                 model routing   │          │
          ┌─────────────────────┐│          │┌──────────────────────┐
          │  mock-provider-1    ││          ││  mock-provider-2     │
          │  :8001              ││          ││  :8002               │
          │  mock-gpt-3.5 ✓     ││          ││  mock-gpt-3.5 ✓      │
          │  mock-gpt-4   ✓     ││          ││  mock-gpt-4   ✓      │
          │  weight=2           ││          ││  weight=1            │
          └─────────────────────┘│          │└──────────────────────┘
                                  │          │
                          ┌───────▼──────────▼────────────┐
                          │  mock-provider-3 :8003         │
                          │  mock-claude-3 ✓               │
                          └────────────────────────────────┘

                 ┌────────────────────────┐
                 │  Prometheus :9090       │◄── scrapes /metrics
                 └──────────┬─────────────┘
                            │
                 ┌──────────▼─────────────┐
                 │  Grafana :3000          │
                 │  admin / admin          │
                 └────────────────────────┘
```

### Services

| Service | Port | Description |
|---------|------|-------------|
| `load-balancer` | 8000 | OpenAI-compatible proxy with balancing + OTel metrics |
| `mock-provider-1` | 8001 | Mock LLM — gpt-3.5 & gpt-4, weight=2, latency ~200ms |
| `mock-provider-2` | 8002 | Mock LLM — gpt-3.5 & gpt-4, weight=1, latency ~500ms |
| `mock-provider-3` | 8003 | Mock LLM — claude-3 only, latency ~800ms, 5% error rate |
| `prometheus` | 9090 | Metrics collection (scrapes all services) |
| `grafana` | 3000 | Dashboards (admin/admin) |

---

## Balancing Strategy

### Model routing

Each request carries a `model` field. The load balancer maintains a static routing table:

```
mock-gpt-3.5  →  [mock-provider-1 (w=2), mock-provider-2 (w=1)]
mock-gpt-4    →  [mock-provider-1 (w=1), mock-provider-2 (w=1)]
mock-claude-3 →  [mock-provider-3 (w=1)]
```

Models not in the table return HTTP 404.

### Weighted round-robin

Implementation: each provider is inserted `weight` times into an `itertools.cycle`.
Selection advances the cycle on each request (protected by `threading.Lock`).

```
weight=2 expansion for mock-gpt-3.5:
  cycle: [p1, p1, p2, p1, p1, p2, ...]
  ⟹ p1 receives 2/3 ≈ 67% of traffic, p2 receives 1/3 ≈ 33%
```

This degenerates to pure round-robin when all weights are equal.

### Streaming

Streaming (`"stream": true`) is fully supported:
- Uses `httpx.AsyncClient.stream()` with `read=None` timeout (no timeout on stream body).
- Yields raw SSE bytes directly to the client via `StreamingResponse`.
- Metrics are recorded **after** the stream completes (in the generator's `finally` block).

---

## API

### Load Balancer

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Returns `{"status": "ok", "models": [...]}` |
| `/metrics` | GET | Prometheus metrics (OTel + process stats) |
| `/v1/models` | GET | List available models |
| `/v1/chat/completions` | POST | OpenAI-compatible chat endpoint |

**Request body** (`/v1/chat/completions`):
```json
{
  "model": "mock-gpt-3.5",
  "messages": [{"role": "user", "content": "Hello"}],
  "stream": false
}
```

**Response** (non-streaming):
```json
{
  "id": "chatcmpl-abc123",
  "object": "chat.completion",
  "model": "mock-gpt-3.5",
  "choices": [{"message": {"role": "assistant", "content": "..."}, "finish_reason": "stop"}],
  "usage": {"prompt_tokens": 1, "completion_tokens": 12, "total_tokens": 13}
}
```

### Mock Providers

Each mock provider exposes the same interface:

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | `{"status": "ok", "provider": "...", "models": [...]}` |
| `/metrics` | GET | Prometheus process + request metrics |
| `/v1/models` | GET | Models served by this instance |
| `/v1/chat/completions` | POST | OpenAI-compatible endpoint |

---

## Metrics

All metrics are exported by the load balancer at `GET /metrics` (Prometheus format).

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `llm_requests_total` | Counter | `provider, model, status, stream` | Total requests |
| `llm_request_duration_seconds` | Histogram | `provider, model` | End-to-end latency |
| `llm_active_requests` | Gauge | — | In-flight requests |
| `llm_cpu_percent` | Gauge | — | Process CPU usage |
| `llm_memory_mb` | Gauge | — | Process RSS memory (MB) |

Mock providers export `mock_provider_requests_total` and `mock_provider_request_duration_seconds` on their own `/metrics`.

### Key Prometheus queries

```promql
# Request rate by provider
sum(rate(llm_requests_total[1m])) by (provider)

# p50 latency by model
histogram_quantile(0.50, sum(rate(llm_request_duration_seconds_bucket[5m])) by (le, model))

# p95 latency by model
histogram_quantile(0.95, sum(rate(llm_request_duration_seconds_bucket[5m])) by (le, model))

# Error rate
sum(rate(llm_requests_total{status=~"5.."}[1m])) by (provider)

# Traffic distribution (verify weighted round-robin)
sum(increase(llm_requests_total[1h])) by (provider)
```

---

## Launch

### Prerequisites
- Docker ≥ 24, Docker Compose ≥ 2.20

### Start

```bash
cd llm_serving/hw1

# Optional: configure real API keys
cp .env.example .env
# edit .env if needed

docker compose up --build
```

All services with health checks — the stack is ready when `load-balancer` reports healthy (usually ~30 s).

### Verify

```bash
# Health checks
curl http://localhost:8000/health
curl http://localhost:8001/health

# List models
curl http://localhost:8000/v1/models

# Non-streaming request
curl -s http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"mock-gpt-3.5","messages":[{"role":"user","content":"Hello"}]}' \
  | python3 -m json.tool

# Streaming request
curl -N http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"mock-gpt-3.5","messages":[{"role":"user","content":"Hello"}],"stream":true}'

# Prometheus metrics
curl -s http://localhost:8000/metrics | grep llm_

# Send 10 requests and observe round-robin in the "provider" field
for i in $(seq 10); do
  curl -s http://localhost:8000/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d '{"model":"mock-gpt-3.5","messages":[{"role":"user","content":"Hi"}]}' \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['choices'][0]['message']['content'][:60])"
done
```

### Grafana

1. Open http://localhost:3000 (admin / admin)
2. Dashboard **LLM Load Balancer** is pre-provisioned

---

## Balancing Strategy Comparison

| Strategy | Algorithm | Traffic distribution | Best for |
|----------|-----------|----------------------|----------|
| **Weighted Round-Robin** (default) | Expand provider list by weight, cycle with lock | p1 = w1/(w1+w2+…), deterministic | Heterogeneous providers with known capacity |
| **Equal Round-Robin** | All weights = 1 | Perfectly even | Identical provider replicas |
| **Static Weights (random)** | `random.choices(weights=...)` | Same long-run ratio, bursty short-run | Less predictable, no starvation risk |

The weighted round-robin used here guarantees deterministic distribution over a window of `sum(weights)` requests, avoiding temporary imbalances that random selection can produce.

### Expected traffic split (mock-gpt-3.5)
- mock-provider-1 (weight=2): **~67%** of requests
- mock-provider-2 (weight=1): **~33%** of requests

Verify in Grafana → "Traffic Distribution by Provider" panel.

---

## Test Report

### Functional tests

| Test | Command | Expected |
|------|---------|----------|
| Non-streaming mock-gpt-3.5 | `curl .../v1/chat/completions -d '{"model":"mock-gpt-3.5",...}'` | HTTP 200, JSON with `choices` |
| Streaming mock-gpt-3.5 | `curl -N ... -d '{"model":"mock-gpt-3.5","stream":true,...}'` | SSE stream, `data: [DONE]` at end |
| Unknown model | `curl ... -d '{"model":"unknown",...}'` | HTTP 404 |
| Claude-3 routing | `curl ... -d '{"model":"mock-claude-3",...}'` | HTTP 200, provider-3 in content |
| Health checks | `curl localhost:8000/health` etc. | `{"status":"ok"}` |
| Metrics endpoint | `curl localhost:8000/metrics` | Prometheus text format |

### Load test (optional)

```bash
# Install hey: brew install hey
hey -n 200 -c 10 \
  -m POST \
  -H "Content-Type: application/json" \
  -d '{"model":"mock-gpt-3.5","messages":[{"role":"user","content":"Hi"}]}' \
  http://localhost:8000/v1/chat/completions
```

After 200 requests, check Grafana "Traffic Distribution" — mock-provider-1 should show ~133 requests, mock-provider-2 ~67.

### Latency comparison

| Provider | BASE_LATENCY | Expected p50 | Expected p95 |
|----------|-------------|-------------|-------------|
| mock-provider-1 | 200 ms | ~280 ms | ~350 ms |
| mock-provider-2 | 500 ms | ~650 ms | ~800 ms |
| mock-provider-3 | 800 ms | ~1000 ms | ~1200 ms |

Visible on "Latency p50/p95 by Model" panel.

---

## Stop

```bash
docker compose down -v   # -v removes volumes (Prometheus/Grafana data)
```
