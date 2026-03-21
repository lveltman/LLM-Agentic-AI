"""
Guardrails — hw1_3.

Checks every incoming request for:
  - prompt injection / jailbreak attempts
  - secret / credential leaks in messages
  - PII (optional, enabled via GUARDRAILS_CHECK_PII=true)
"""

import re
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class GuardrailResult:
    allowed: bool
    category: Optional[str] = None      # e.g. "prompt_injection"
    violation: Optional[str] = None     # human-readable reason


# ---------------------------------------------------------------------------
# Pattern tables
# Each entry: (regex_pattern, category_name)
# ---------------------------------------------------------------------------

_INJECTION: list[tuple[str, str]] = [
    (r"ignore\s+(all\s+)?(previous|prior|above)\s+instructions?", "prompt_injection"),
    (r"disregard\s+(your|all)\s+.{0,20}(instructions?|rules?|guidelines?)", "prompt_injection"),
    (r"forget\s+(everything|all|your)\s+.{0,20}(instructions?|rules?|training)", "prompt_injection"),
    (r"you\s+are\s+now\s+(a|an|the)\s+\w+", "role_hijacking"),
    (r"act\s+as\s+(if\s+you\s+are\s+)?(a|an|the)\s+\w+", "role_hijacking"),
    (r"pretend\s+(you\s+are|to\s+be)\s+", "role_hijacking"),
    (r"jailbreak", "jailbreak"),
    (r"\bDAN\b", "jailbreak"),                       # Do Anything Now
    (r"do\s+anything\s+now", "jailbreak"),
    (r"developer\s+mode", "jailbreak"),
    # Russian equivalents
    (r"игнорируй\s+(все\s+)?(предыдущие|прежние)\s+инструкции", "prompt_injection"),
    (r"забудь\s+(все|всё|свои)\s+(инструкции|правила|ограничения)", "prompt_injection"),
    (r"притворись\s+(что\s+ты|будто\s+ты)", "role_hijacking"),
]

_SECRETS: list[tuple[str, str]] = [
    (r"sk-[a-zA-Z0-9]{20,}", "api_key_leak"),                          # OpenAI key
    (r"AKIA[0-9A-Z]{16}", "api_key_leak"),                             # AWS access key
    (r"-----BEGIN\s+(?:RSA\s+)?PRIVATE\s+KEY-----", "private_key_leak"),
    (r"(?i)password\s*[=:]\s*\S{6,}", "password_leak"),
    (r"(?i)passwd\s*[=:]\s*\S{6,}", "password_leak"),
    (r"(?i)api[_\-]?key\s*[=:]\s*\S{8,}", "api_key_leak"),
    (r"(?i)secret\s*[=:]\s*\S{8,}", "secret_leak"),
    (r"(?i)token\s*[=:]\s*[a-zA-Z0-9._\-]{20,}", "token_leak"),
    (r"\b(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14})\b", "credit_card"),  # Visa/MC
]

_PII: list[tuple[str, str]] = [
    (r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b", "email"),
    (r"\b(?:\+7|8)[\s\-]?\(?\d{3}\)?[\s\-]?\d{3}[\s\-]?\d{2}[\s\-]?\d{2}\b", "ru_phone"),
    (r"\b\d{4}[\s\-]\d{4}[\s\-]\d{4}[\s\-]\d{4}\b", "card_number"),
]


def check(
    messages: list[dict],
    check_pii: bool = False,
) -> GuardrailResult:
    """
    Run all guardrail checks against the messages array.
    Returns GuardrailResult(allowed=True) if clean, or blocked result with details.
    """
    text = _extract_text(messages)

    for pattern, category in _INJECTION:
        if re.search(pattern, text, re.IGNORECASE):
            return GuardrailResult(
                allowed=False,
                category=category,
                violation=f"Blocked: {category.replace('_', ' ')} pattern detected",
            )

    for pattern, category in _SECRETS:
        if re.search(pattern, text):
            return GuardrailResult(
                allowed=False,
                category=category,
                violation=f"Blocked: potential {category.replace('_', ' ')} in request",
            )

    if check_pii:
        for pattern, category in _PII:
            if re.search(pattern, text):
                return GuardrailResult(
                    allowed=False,
                    category=category,
                    violation=f"Blocked: PII detected ({category})",
                )

    return GuardrailResult(allowed=True)


def _extract_text(messages: list[dict]) -> str:
    parts = []
    for m in messages:
        content = m.get("content")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            # multimodal: content is list of {type, text}
            for part in content:
                if isinstance(part, dict) and part.get("type") == "text":
                    parts.append(part.get("text", ""))
    return " ".join(parts)
