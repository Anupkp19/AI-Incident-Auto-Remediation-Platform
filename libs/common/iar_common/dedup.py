"""Alert deduplication in Redis, keyed on hash(environment + service + condition).

A cascading failure rarely fires one alert. The same broken dependency makes every
monitor on a service page again and again (every evaluation interval, from several
vendors at once). Without dedup each page would open its own incident, run its own
triage and page on-call again. The ingestion service therefore keeps one Redis entry
per fingerprint:

    dedup:<fingerprint>        first alert id of the storm          (SET NX EX)
    dedup:<fingerprint>:meta   hash: first_seen, last_seen, count   (same expiry)

* The first alert for a fingerprint wins `SET NX` atomically, so concurrent replicas
  agree on exactly one "first" alert.
* Every repeat is stored and published with `duplicate=true` and `dedup_of=<first id>`
  (no data is dropped: the orchestrator adds it to the open incident's alert count).
* The window **slides**: each repeat pushes expiry out by `DEDUP_TTL_SECONDS`, so an
  alert storm stays one incident for as long as it keeps firing, instead of opening a
  new incident every 15 minutes.
* The window is **capped** at `DEDUP_MAX_WINDOW_SECONDS` after the first alert, so a
  condition that never clears still surfaces a fresh alert now and then.
* When the incident is resolved the orchestrator **releases** the fingerprints, so the
  same failure coming back after a fix opens a new incident at once.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

KEY_PREFIX = "dedup:"


def dedup_key(fingerprint: str) -> str:
    return f"{KEY_PREFIX}{fingerprint}"


def meta_key(fingerprint: str) -> str:
    return f"{KEY_PREFIX}{fingerprint}:meta"


def _s(v: Any) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


@dataclass(frozen=True)
class DedupResult:
    duplicate: bool
    dedup_of: str | None  # first alert of the storm (None for the first alert itself)
    count: int  # alerts seen for this fingerprint in the current window, this one included
    first_seen: float
    window_expires_in: int  # seconds until a repeat would start a new window


class AlertDeduplicator:
    def __init__(self, redis: Any, ttl_seconds: int = 900, max_window_seconds: int = 3600) -> None:
        self.redis = redis
        self.ttl = max(1, int(ttl_seconds))
        self.max_window = max(self.ttl, int(max_window_seconds))

    async def check(self, fingerprint: str, alert_id: str, now: float | None = None) -> DedupResult:
        now = time.time() if now is None else now
        key, meta = dedup_key(fingerprint), meta_key(fingerprint)
        for _ in range(2):  # the second pass covers a window that expired between our calls
            if await self.redis.set(key, alert_id, nx=True, ex=self.ttl):
                await self.redis.hset(meta, mapping={"first_seen": f"{now:.3f}", "last_seen": f"{now:.3f}", "count": 1})
                await self.redis.expire(meta, self.ttl)
                return DedupResult(False, None, 1, now, self.ttl)
            first = await self.redis.get(key)
            if first is None:
                continue
            count = int(await self.redis.hincrby(meta, "count", 1))
            await self.redis.hset(meta, mapping={"last_seen": f"{now:.3f}"})
            raw_first_seen = await self.redis.hget(meta, "first_seen")
            first_seen = float(_s(raw_first_seen)) if raw_first_seen is not None else now
            if raw_first_seen is None:
                await self.redis.hset(meta, mapping={"first_seen": f"{now:.3f}"})
            # slide the window, but never past first_seen + max_window
            remaining = int(first_seen + self.max_window - now)
            expires_in = max(1, min(self.ttl, remaining))
            await self.redis.expire(key, expires_in)
            await self.redis.expire(meta, expires_in)
            return DedupResult(True, _s(first), count, first_seen, expires_in)
        raise RuntimeError(f"could not settle dedup window for {fingerprint}")

    async def stats(self, fingerprint: str) -> dict[str, Any] | None:
        first = await self.redis.get(dedup_key(fingerprint))
        if first is None:
            return None
        meta = {_s(k): _s(v) for k, v in (await self.redis.hgetall(meta_key(fingerprint))).items()}
        return {"fingerprint": fingerprint, "first_alert_id": _s(first), "count": int(meta.get("count", 1)),
                "first_seen": float(meta["first_seen"]) if "first_seen" in meta else None,
                "last_seen": float(meta["last_seen"]) if "last_seen" in meta else None,
                "expires_in": int(await self.redis.ttl(dedup_key(fingerprint)))}


async def release(redis: Any, fingerprints: list[str]) -> int:
    """Close the dedup windows (called when their incident is resolved)."""
    keys = [k for fp in set(fingerprints) for k in (dedup_key(fp), meta_key(fp))]
    return int(await redis.delete(*keys)) if keys else 0
