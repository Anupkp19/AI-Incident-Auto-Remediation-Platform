"""Agent memory, following the memory architectures in the design notes.

* External KV memory (Redis): named facts with canonical keys, exact-match retrieval
  ("what was the rate limit of this service?"). Entries are tagged with task id,
  agent id and timestamp.
* Episodic memory (PostgreSQL `incident_events`): the ordered sequence of what happened
  in an incident. Kept as rows, not embeddings, so sequence and causality survive.
* Decision log (PostgreSQL `decisions`): kept separately from summaries, because rolling
  summaries are lossy.
* Long-term memory (PostgreSQL `memory_entries`): importance-weighted retention with
  time decay and access-frequency boost. Only *confirmed* decisions are written
  (after the critic signs off), to keep retrieval signal-to-noise high.
* Vector memory (pgvector) lives behind the tools service (runbook index, similar incidents).
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis

from .db import Database, Jsonb

HALF_LIFE_DAYS = 30.0
RECALL_MIN_SCORE = 0.3


def fact_key(scope: str, ident: str, name: str) -> str:
    """Canonical, deterministic key, e.g. service.checkout-api.rate_limit."""
    return f"memory:{scope}.{ident}.{name}"


class MemoryStore:
    def __init__(self, db: Database, redis: Redis, agent_id: str):
        self.db = db
        self.redis = redis
        self.agent_id = agent_id

    # ---- external KV memory -------------------------------------------------
    async def put_fact(self, scope: str, ident: str, name: str, value: Any, task_id: str = "", ttl: int | None = None) -> None:
        entry = {
            "value": value,
            "agent_id": self.agent_id,
            "task_id": task_id,
            "ts": datetime.now(UTC).isoformat(),
        }
        await self.redis.set(fact_key(scope, ident, name), json.dumps(entry), ex=ttl)

    async def get_fact(self, scope: str, ident: str, name: str) -> dict[str, Any] | None:
        raw = await self.redis.get(fact_key(scope, ident, name))
        return json.loads(raw) if raw else None

    async def facts_for(self, scope: str, ident: str) -> dict[str, Any]:
        out: dict[str, Any] = {}
        prefix = fact_key(scope, ident, "")
        async for key in self.redis.scan_iter(match=prefix + "*", count=100):
            k = key.decode() if isinstance(key, bytes) else key
            raw = await self.redis.get(k)
            if raw:
                out[k.removeprefix(prefix)] = json.loads(raw)
        return out

    # ---- episodic memory ------------------------------------------------------
    async def record_event(self, incident_id: str, kind: str, data: dict[str, Any] | None = None, actor: str | None = None) -> None:
        await self.db.execute(
            "INSERT INTO incident_events (incident_id, actor, kind, data) VALUES (%s, %s, %s, %s)",
            incident_id, actor or self.agent_id, kind, Jsonb(data or {}),
        )

    async def timeline(self, incident_id: str) -> list[dict[str, Any]]:
        return await self.db.fetch(
            "SELECT ts, actor, kind, data FROM incident_events WHERE incident_id=%s ORDER BY ts, id", incident_id
        )

    # ---- decision log -----------------------------------------------------------
    async def log_decision(self, incident_id: str, key: str, decision: str, rationale: str, confidence: float, task_id: str = "") -> None:
        await self.db.execute(
            "INSERT INTO decisions (incident_id, agent_id, task_id, key, decision, rationale, confidence) VALUES (%s,%s,%s,%s,%s,%s,%s)",
            incident_id, self.agent_id, task_id, key, decision, rationale, confidence,
        )

    async def decisions_for_service(self, service: str, since_days: int = 30, limit: int = 10) -> list[dict[str, Any]]:
        """Range lookup of past decisions so stale ones are not retrieved."""
        return await self.db.fetch(
            """SELECT d.key, d.decision, d.rationale, d.confidence, d.created_at
               FROM decisions d JOIN incidents i ON i.id = d.incident_id
               WHERE i.service=%s AND d.created_at > now() - make_interval(days => %s)
               ORDER BY d.created_at DESC LIMIT %s""",
            service, since_days, limit,
        )

    # ---- long-term, importance-weighted memory ------------------------------------
    async def remember(self, key: str, content: dict[str, Any], importance: float, scope: str, task_id: str = "", tags: list[str] | None = None) -> None:
        await self.db.execute(
            """INSERT INTO memory_entries (key, scope, content, importance, agent_id, task_id, tags)
               VALUES (%s,%s,%s,%s,%s,%s,%s)
               ON CONFLICT (key) DO UPDATE SET content=EXCLUDED.content,
                 importance=GREATEST(memory_entries.importance, EXCLUDED.importance),
                 access_count=memory_entries.access_count+1, last_accessed_at=now()""",
            key, scope, Jsonb(content), max(0.0, min(1.0, importance)), self.agent_id, task_id, tags or [],
        )

    @staticmethod
    def retention_score(importance: float, created_at: datetime, access_count: int) -> float:
        age_days = max(0.0, (datetime.now(UTC) - created_at).total_seconds() / 86400)
        decay = math.exp(-math.log(2) * age_days / HALF_LIFE_DAYS)
        return importance * decay * (1 + math.log1p(access_count) * 0.25)

    async def recall(self, scope: str, limit: int = 5) -> list[dict[str, Any]]:
        rows = await self.db.fetch(
            "SELECT key, content, importance, access_count, created_at FROM memory_entries WHERE scope=%s", scope
        )
        scored = []
        for r in rows:
            s = self.retention_score(r["importance"], r["created_at"], r["access_count"])
            if s >= RECALL_MIN_SCORE:
                scored.append({"key": r["key"], "content": r["content"], "score": round(s, 3)})
        scored.sort(key=lambda x: x["score"], reverse=True)
        top = scored[:limit]
        if top:
            await self.db.execute(
                "UPDATE memory_entries SET access_count=access_count+1, last_accessed_at=now() WHERE key = ANY(%s)",
                [t["key"] for t in top],
            )
        return top
