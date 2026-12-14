"""In-process stand-ins for Redis and the tools service, so the LangGraph flows can be
tested without any infrastructure."""

from __future__ import annotations

import fnmatch
import json
import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tools.knowledge import parse_runbook
from tools.simulator import Simulator

from iar_common.embeddings import hash_embed

DATA = Path(__file__).resolve().parents[1] / "data"


class FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, Any] = {}

    async def get(self, key):
        return self.kv.get(key)

    async def set(self, key, value, ex=None, px=None, nx=False):
        if nx and key in self.kv:
            return None
        self.kv[key] = value.encode() if isinstance(value, str) else value
        return True

    async def delete(self, *keys):
        return sum(1 for k in keys if self.kv.pop(k, None) is not None)

    async def scan_iter(self, match="*"):
        for k in list(self.kv):
            if fnmatch.fnmatch(k, match):
                yield k


def _cos(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


class FakeTools:
    """Implements the `/tools/{name}` contract of the tools service with the simulator."""

    def __init__(self) -> None:
        self.sim = Simulator(FakeRedis())
        self.calls: list[str] = []
        # same chunking/embedding text as tools.knowledge.Knowledge
        self.chunks = []
        for f in sorted((DATA / "runbooks").glob("*.md")):
            meta, sections = parse_runbook(f.read_text())
            for heading, content in sections:
                text = f"{meta['title']} - {heading}\n{meta.get('tags', '')}\n{content}"
                self.chunks.append((meta, heading, hash_embed(text)))
        self.history = [(it, hash_embed(f"{it['service']} {it.get('category', '')} {it['summary']} {it['root_cause']}"))
                        for it in json.loads((DATA / "incidents" / "history.json").read_text())]

    async def post_json(self, path: str, payload: dict[str, Any] | None = None) -> Any:
        p = payload or {}
        name = path.rsplit("/", 1)[-1]
        self.calls.append(name)
        service = p.get("service", "")
        t = datetime.now(UTC)
        if name == "query_runbook_index":
            q = hash_embed(p.get("query") or service)
            best: dict[str, dict] = {}
            for meta, heading, emb in self.chunks:
                score = _cos(q, emb) + (0.1 if service and service in meta.get("services", "") else 0.0)
                if score >= 0.12 and score > best.get(meta["id"], {}).get("score", -1):
                    best[meta["id"]] = {"runbook_id": meta["id"], "title": meta["title"], "section": heading,
                                        "score": round(min(score, 1.0), 3), "recommended_action": meta.get("recommended_action", "")}
            matches = sorted(best.values(), key=lambda m: m["score"], reverse=True)[: int(p.get("k") or 5)]
            return {"matches": matches, "signals": {"matches": matches}, "citations": []}
        if name == "similar_incidents":
            q = hash_embed(p.get("query") or service)
            matches = [{**it, "similarity": round(_cos(q, emb), 3)} for it, emb in self.history]
            matches = sorted((m for m in matches if m["similarity"] >= 0.12), key=lambda m: m["similarity"], reverse=True)[:3]
            return {"matches": matches, "signals": {"matches": matches}, "citations": []}
        handler = getattr(self.sim, name)
        if name in ("query_metrics", "query_logs"):
            return await handler(service, t, int(p.get("window_minutes", 60)))
        return await handler(service, t)


class FakeMemory:
    async def facts_for(self, scope, ident):
        return {}

    async def recall(self, scope, limit=5):
        return []

    async def decisions_for_service(self, service, since_days=30, limit=10):
        return []


class ExpiringRedis:
    """Strings and hashes with expiry on a manual clock (for the dedup window tests)."""

    def __init__(self) -> None:
        self.now = 1_000_000.0
        self.kv: dict[str, Any] = {}
        self.expires: dict[str, float] = {}

    def _alive(self, key: str) -> bool:
        if key in self.expires and self.expires[key] <= self.now:
            self.kv.pop(key, None)
            self.expires.pop(key, None)
        return key in self.kv

    async def set(self, key, value, ex=None, px=None, nx=False):
        if nx and self._alive(key):
            return None
        self.kv[key] = value.encode() if isinstance(value, str) else value
        self.expires.pop(key, None)
        if ex:
            self.expires[key] = self.now + ex
        return True

    async def get(self, key):
        return self.kv[key] if self._alive(key) else None

    async def hset(self, key, mapping):
        h = self.kv[key] if self._alive(key) else {}
        h.update({k: str(v).encode() for k, v in mapping.items()})
        self.kv[key] = h
        return len(mapping)

    async def hget(self, key, field):
        return self.kv[key].get(field) if self._alive(key) else None

    async def hgetall(self, key):
        return {k.encode(): v for k, v in self.kv[key].items()} if self._alive(key) else {}

    async def hincrby(self, key, field, amount=1):
        h = self.kv[key] if self._alive(key) else {}
        h[field] = str(int(h.get(field, b"0")) + amount).encode()
        self.kv[key] = h
        return int(h[field])

    async def expire(self, key, seconds):
        if not self._alive(key):
            return False
        self.expires[key] = self.now + seconds
        return True

    async def ttl(self, key):
        if not self._alive(key):
            return -2
        return int(self.expires[key] - self.now) if key in self.expires else -1

    async def delete(self, *keys):
        return sum(1 for k in keys if self._alive(k) and self.kv.pop(k, None) is not None)
