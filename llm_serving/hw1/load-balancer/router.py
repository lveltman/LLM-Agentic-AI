"""
Agent Router — выбирает подходящего агента для входящего сообщения.

Стратегии:
  keyword — подсчёт пересечения слов сообщения с описанием/методами агента
  llm     — делегирует выбор LLM через сам балансировщик, fallback на keyword
"""

import re
from typing import Optional

import httpx


class AgentRouter:
    def __init__(self, registry_url: str, lb_url: str = "http://localhost:8000"):
        self.registry_url = registry_url
        self.lb_url = lb_url

    async def route(self, message: str, strategy: str = "keyword") -> dict:
        agents = await self._fetch_agents()
        if not agents:
            return {"error": "No agents registered. Use POST /agents/register first."}

        if strategy == "llm":
            return await self._route_llm(message, agents)
        return self._route_keyword(message, agents)

    # ------------------------------------------------------------------
    # Keyword strategy
    # ------------------------------------------------------------------

    def _route_keyword(self, message: str, agents: list[dict]) -> dict:
        msg_words = set(self._tokenize(message))

        best_agent = None
        best_score = -1.0
        best_matched: list[str] = []

        for agent in agents:
            corpus = " ".join([
                agent.get("name", ""),
                agent.get("description", ""),
                " ".join(agent.get("methods", [])),
            ])
            agent_words = set(self._tokenize(corpus))
            matched = list(msg_words & agent_words)
            # Jaccard-like: matched / union
            union = len(msg_words | agent_words)
            score = len(matched) / union if union else 0.0

            if score > best_score:
                best_score = score
                best_agent = agent
                best_matched = matched

        if best_score == 0:
            best_agent = agents[0]
            reason = "No keywords matched — selected first registered agent as default"
        else:
            reason = f"Matched keywords: {', '.join(best_matched)}"

        return {
            "selected_agent": _strip(best_agent),
            "strategy": "keyword",
            "matched_keywords": best_matched,
            "confidence": round(best_score, 3),
            "reason": reason,
            "all_agents_count": len(agents),
        }

    # ------------------------------------------------------------------
    # LLM strategy
    # ------------------------------------------------------------------

    async def _route_llm(self, message: str, agents: list[dict]) -> dict:
        agent_list = "\n".join(
            f"- {a['name']}: {a['description']} | methods: {', '.join(a.get('methods', []))}"
            for a in agents
        )
        prompt = (
            "You are an agent router. Choose the single most appropriate agent for the user message.\n\n"
            f"Available agents:\n{agent_list}\n\n"
            f"User message: \"{message}\"\n\n"
            "Reply with ONLY the agent name, nothing else."
        )

        llm_reply = await self._call_llm(prompt)

        if llm_reply:
            for agent in agents:
                if agent["name"].lower() in llm_reply.lower():
                    return {
                        "selected_agent": _strip(agent),
                        "strategy": "llm",
                        "llm_response": llm_reply,
                        "confidence": 0.9,
                        "reason": f"LLM selected: {llm_reply}",
                        "all_agents_count": len(agents),
                    }

        # LLM ответил непонятно — fallback на keyword
        result = self._route_keyword(message, agents)
        result["strategy"] = "llm→keyword_fallback"
        result["llm_response"] = llm_reply or "unavailable"
        result["reason"] = f"LLM reply '{llm_reply}' didn't match any agent name. {result['reason']}"
        return result

    async def _call_llm(self, prompt: str) -> Optional[str]:
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(
                    f"{self.lb_url}/v1/chat/completions",
                    json={
                        "model": "mock-gpt-3.5",
                        "messages": [{"role": "user", "content": prompt}],
                    },
                )
                if resp.status_code == 200:
                    return resp.json()["choices"][0]["message"]["content"].strip()
        except Exception:
            pass
        return None

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _fetch_agents(self) -> list[dict]:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(f"{self.registry_url}/agents")
                if resp.status_code == 200:
                    return resp.json().get("agents", [])
        except Exception:
            pass
        return []

    @staticmethod
    def _tokenize(text: str) -> list[str]:
        """Lowercase + split by non-alphanumeric, drop words shorter than 3 chars."""
        words = re.split(r"[^a-zа-яёa-z0-9]+", text.lower())
        return [w for w in words if len(w) >= 3]


def _strip(agent: dict) -> dict:
    """Return only the fields useful for the caller."""
    return {k: agent[k] for k in ("agent_id", "name", "description", "endpoint", "methods") if k in agent}
