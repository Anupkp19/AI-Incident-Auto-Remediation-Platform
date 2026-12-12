"""Provider error taxonomy and HTTP-status extraction across vendor SDKs."""

from __future__ import annotations

import asyncio
import re


class ProviderError(Exception):
    """A provider could not serve the request; the router should fall back."""

    def __init__(self, provider: str, message: str, status_code: int | None = None):
        super().__init__(f"[{provider}] {message}")
        self.provider = provider
        self.status_code = status_code


class ProviderForbiddenError(ProviderError):
    """Vendor returned 403 Forbidden (key revoked, region/model not allowed, org blocked...)."""


class ProviderUnavailableError(ProviderError):
    """Rate limited, server error, timeout, network failure, or circuit open."""


class ProviderOutputError(ProviderError):
    """The provider answered but the output could not be parsed into the schema."""


class AllProvidersFailedError(Exception):
    def __init__(self, attempts: list[dict]):
        super().__init__("all LLM providers failed: " + "; ".join(f"{a['provider']}={a['outcome']}" for a in attempts))
        self.attempts = attempts


_STATUS_IN_TEXT = re.compile(r"\b(?:status(?:\s*code)?|error code|http)\D{0,4}(\d{3})\b", re.I)


def extract_status(exc: BaseException) -> int | None:
    """Best-effort HTTP status from OpenAI, Anthropic, Google GenAI and httpx errors."""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        for attr in ("status_code", "http_status", "code", "status"):
            val = getattr(cur, attr, None)
            if isinstance(val, int) and 100 <= val <= 599:
                return val
        resp = getattr(cur, "response", None)
        code = getattr(resp, "status_code", None)
        if isinstance(code, int):
            return code
        text = str(cur)
        if "PERMISSION_DENIED" in text or "Forbidden" in text:
            return 403
        m = _STATUS_IN_TEXT.search(text)
        if m:
            return int(m.group(1))
        if isinstance(cur, (asyncio.TimeoutError, TimeoutError)) or "timed out" in text.lower():
            return 408
        cur = cur.__cause__ or cur.__context__
    return None
