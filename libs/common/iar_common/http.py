"""Service-to-service HTTP client with retries and incident-id propagation."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import structlog
from fastapi.encoders import jsonable_encoder

from .logging import get_logger

log = get_logger(__name__)

RETRY_STATUSES = {502, 503, 504}


class ServiceClient:
    def __init__(self, base_url: str, timeout: float = 20.0, retries: int = 3):
        self.base_url = base_url.rstrip("/")
        self.retries = retries
        self._client = httpx.AsyncClient(base_url=self.base_url, timeout=timeout)

    def _headers(self) -> dict[str, str]:
        ctx = structlog.contextvars.get_contextvars()
        h = {"user-agent": "iar-service"}
        if ctx.get("incident_id"):
            h["x-incident-id"] = str(ctx["incident_id"])
        if ctx.get("service"):
            h["x-caller"] = str(ctx["service"])
        return h

    async def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        last: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                resp = await self._client.request(method, path, headers=self._headers(), **kwargs)
                if resp.status_code in RETRY_STATUSES and attempt < self.retries:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                return resp
            except (httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError) as exc:
                last = exc
                log.warning("http.retry", url=f"{self.base_url}{path}", attempt=attempt, error=str(exc))
                await asyncio.sleep(0.5 * attempt)
        raise last or RuntimeError("request failed")

    async def get_json(self, path: str, **kwargs: Any) -> Any:
        resp = await self.request("GET", path, **kwargs)
        resp.raise_for_status()
        return resp.json()

    async def post_json(self, path: str, payload: dict[str, Any] | None = None, **kwargs: Any) -> Any:
        resp = await self.request("POST", path, json=jsonable_encoder(payload or {}), **kwargs)
        resp.raise_for_status()
        return resp.json()

    async def close(self) -> None:
        await self._client.aclose()
