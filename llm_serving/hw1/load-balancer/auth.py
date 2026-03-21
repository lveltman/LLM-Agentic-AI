"""
API-key authorization — hw1_3.

All endpoints except health/metrics require a valid Bearer token.
Tokens are loaded from the API_KEYS environment variable (comma-separated).
If API_KEYS is not set, a default dev key is used and a warning is logged.

Usage:
  Authorization: Bearer <your-token>

Configuration:
  API_KEYS=key-abc123,key-xyz789   # multiple keys supported
"""

import logging
import os

from fastapi import HTTPException, Request

logger = logging.getLogger("llm-lb.auth")

# Paths that do NOT require authentication
_PUBLIC_PATHS: frozenset[str] = frozenset({
    "/health",
    "/health/providers",
    "/metrics",
    "/v1/models",
    "/docs",
    "/openapi.json",
    "/redoc",
})

_DEFAULT_DEV_KEY = "dev-key-1234"


def _load_keys() -> set[str]:
    raw = os.getenv("API_KEYS", "").strip()
    if not raw:
        logger.warning(
            "API_KEYS not set — using default dev key '%s'. "
            "Set API_KEYS in .env for production.",
            _DEFAULT_DEV_KEY,
        )
        return {_DEFAULT_DEV_KEY}
    keys = {k.strip() for k in raw.split(",") if k.strip()}
    logger.info("Auth: loaded %d API key(s)", len(keys))
    return keys


# Loaded once at import time; reload by restarting the process.
_ALLOWED_KEYS: set[str] = _load_keys()


async def verify_token(request: Request) -> None:
    """
    FastAPI dependency — raises HTTP 401/403 if the request is unauthorized.
    Attach with: router.include_router(..., dependencies=[Depends(verify_token)])
    or per-route with Depends.
    """
    if request.url.path in _PUBLIC_PATHS:
        return

    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=401,
            detail="Missing or malformed Authorization header. Expected: Bearer <token>",
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = auth_header[7:]
    if token not in _ALLOWED_KEYS:
        raise HTTPException(status_code=403, detail="Invalid API key")
