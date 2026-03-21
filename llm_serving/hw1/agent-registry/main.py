"""
A2A Agent Registry + LLM Provider Registry
Stores agent cards and provider configurations; exposes them for the load balancer.
"""

import threading
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from pydantic import BaseModel, Field

app = FastAPI(title="A2A Agent & LLM Provider Registry", version="1.0.0")

# In-memory stores
_agents: dict[str, dict] = {}
_providers: dict[str, dict] = {}
_lock = threading.Lock()

# Prometheus metrics
_agent_reg_total = Counter(
    "registry_agent_registrations_total", "Total agent registrations"
)
_provider_reg_total = Counter(
    "registry_provider_registrations_total", "Total provider registrations"
)


# ---------------------------------------------------------------------------
# Pydantic schemas
# ---------------------------------------------------------------------------

class AgentCard(BaseModel):
    name: str = Field(..., examples=["FinancialAnalystAgent"])
    description: str = Field(..., examples=["Analyzes financial expense data"])
    endpoint: str = Field(..., examples=["http://agent-host:9000"])
    methods: list[str] = Field(default_factory=list, examples=[["analyze_expenses"]])
    version: str = Field(default="1.0.0")
    auth_type: str = Field(default="none", description="none | bearer | api_key")
    metadata: dict[str, Any] = Field(default_factory=dict)


class LLMProvider(BaseModel):
    name: str = Field(..., examples=["openai-gpt4"])
    url: str = Field(..., examples=["https://api.openai.com"])
    models: list[str] = Field(..., examples=[["gpt-4o", "gpt-4o-mini"]])
    api_key: str = Field(default="mock-key")
    price_per_input_token: float = Field(default=0.0, description="USD per input token")
    price_per_output_token: float = Field(default=0.0, description="USD per output token")
    rate_limit_rpm: int = Field(default=60)
    priority: int = Field(default=1, description="Lower = higher priority")
    weight: int = Field(default=1, description="Round-robin weight")
    metadata: dict[str, Any] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# Agent endpoints
# ---------------------------------------------------------------------------

@app.post("/agents/register", status_code=201)
def register_agent(card: AgentCard):
    agent_id = str(uuid.uuid4())
    entry = {"agent_id": agent_id, **card.model_dump(), "registered_at": _now()}
    with _lock:
        _agents[agent_id] = entry
    _agent_reg_total.inc()
    return entry


@app.get("/agents")
def list_agents():
    with _lock:
        return {"agents": list(_agents.values()), "count": len(_agents)}


@app.get("/agents/{agent_id}")
def get_agent(agent_id: str):
    with _lock:
        if agent_id not in _agents:
            raise HTTPException(404, f"Agent '{agent_id}' not found")
        return _agents[agent_id]


@app.put("/agents/{agent_id}")
def update_agent(agent_id: str, card: AgentCard):
    with _lock:
        if agent_id not in _agents:
            raise HTTPException(404, f"Agent '{agent_id}' not found")
        _agents[agent_id].update({**card.model_dump(), "updated_at": _now()})
        return _agents[agent_id]


@app.delete("/agents/{agent_id}", status_code=204)
def unregister_agent(agent_id: str):
    with _lock:
        if agent_id not in _agents:
            raise HTTPException(404, f"Agent '{agent_id}' not found")
        del _agents[agent_id]


# ---------------------------------------------------------------------------
# LLM Provider endpoints
# ---------------------------------------------------------------------------

@app.post("/providers/register", status_code=201)
def register_provider(provider: LLMProvider):
    provider_id = str(uuid.uuid4())
    entry = {"provider_id": provider_id, **provider.model_dump(), "registered_at": _now()}
    with _lock:
        _providers[provider_id] = entry
    _provider_reg_total.inc()
    return entry


@app.get("/providers")
def list_providers():
    with _lock:
        return {"providers": list(_providers.values()), "count": len(_providers)}


@app.get("/providers/{provider_id}")
def get_provider(provider_id: str):
    with _lock:
        if provider_id not in _providers:
            raise HTTPException(404, f"Provider '{provider_id}' not found")
        return _providers[provider_id]


@app.put("/providers/{provider_id}")
def update_provider(provider_id: str, provider: LLMProvider):
    with _lock:
        if provider_id not in _providers:
            raise HTTPException(404, f"Provider '{provider_id}' not found")
        _providers[provider_id].update({**provider.model_dump(), "updated_at": _now()})
        return _providers[provider_id]


@app.delete("/providers/{provider_id}", status_code=204)
def unregister_provider(provider_id: str):
    with _lock:
        if provider_id not in _providers:
            raise HTTPException(404, f"Provider '{provider_id}' not found")
        del _providers[provider_id]


# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "agent-registry",
        "agents": len(_agents),
        "providers": len(_providers),
    }


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
