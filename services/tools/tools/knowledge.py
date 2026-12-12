"""RAG layer: runbook index and past-incident memory on pgvector.

Retrieval is semantic (cosine distance) but top-k is never treated as ground truth:
results under a similarity floor are dropped and service-scoped runbooks get a boost;
the runbook specialist agent then picks the relevant ones.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from iar_common.db import Database, vector_literal
from iar_common.embeddings import Embedder
from iar_common.logging import get_logger

log = get_logger(__name__)
MIN_SIMILARITY = 0.12


def parse_runbook(text: str) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    """Front matter (key: value lines between ---) + sections split on '## ' headings."""
    meta: dict[str, Any] = {}
    body = text
    m = re.match(r"^---\n(.*?)\n---\n(.*)$", text, re.S)
    if m:
        for line in m.group(1).splitlines():
            k, _, v = line.partition(":")
            meta[k.strip()] = v.strip()
        body = m.group(2)
    title_m = re.search(r"^# (.+)$", body, re.M)
    meta.setdefault("title", title_m.group(1).strip() if title_m else "untitled")
    sections: list[tuple[str, str]] = []
    for part in re.split(r"^## ", body, flags=re.M)[1:]:
        heading, _, content = part.partition("\n")
        sections.append((heading.strip(), content.strip()))
    if not sections:
        sections = [("body", body.strip())]
    return meta, sections


class Knowledge:
    def __init__(self, db: Database, embedder: Embedder):
        self.db = db
        self.embedder = embedder

    async def ingest_runbooks(self, directory: Path) -> int:
        count = 0
        for path in sorted(directory.glob("*.md")):
            meta, sections = parse_runbook(path.read_text())
            rid = meta.get("id", path.stem)
            services = [s.strip() for s in meta.get("services", "").split(",") if s.strip()]
            for heading, content in sections:
                text = f"{meta['title']} - {heading}\n{meta.get('tags', '')}\n{content}"
                emb = await self.embedder.embed(text)
                await self.db.execute(
                    """INSERT INTO runbook_chunks (runbook_id, title, services, section, chunk, recommended_action, embedding)
                       VALUES (%s,%s,%s,%s,%s,%s,%s::vector)
                       ON CONFLICT (runbook_id, section) DO UPDATE SET chunk=EXCLUDED.chunk, title=EXCLUDED.title,
                         services=EXCLUDED.services, recommended_action=EXCLUDED.recommended_action, embedding=EXCLUDED.embedding""",
                    rid, meta["title"], services, heading, content, meta.get("recommended_action", ""), vector_literal(emb),
                )
                count += 1
        log.info("knowledge.runbooks_indexed", chunks=count)
        return count

    async def ingest_incident_history(self, path: Path) -> int:
        if not path.exists():
            return 0
        items = json.loads(path.read_text())
        for it in items:
            await self.index_incident(it)
        log.info("knowledge.history_indexed", incidents=len(items))
        return len(items)

    async def index_incident(self, it: dict[str, Any]) -> None:
        text = f"{it['service']} {it.get('category', '')} {it['summary']} {it['root_cause']}"
        emb = await self.embedder.embed(text)
        await self.db.execute(
            """INSERT INTO incident_memory (incident_id, service, category, summary, root_cause, resolution, embedding)
               VALUES (%s,%s,%s,%s,%s,%s,%s::vector)
               ON CONFLICT (incident_id) DO UPDATE SET summary=EXCLUDED.summary, root_cause=EXCLUDED.root_cause,
                 resolution=EXCLUDED.resolution, embedding=EXCLUDED.embedding, category=EXCLUDED.category""",
            it["incident_id"], it["service"], it.get("category", ""), it["summary"], it["root_cause"],
            it.get("resolution", ""), vector_literal(emb),
        )

    async def search_runbooks(self, query: str, service: str | None = None, k: int = 5) -> list[dict[str, Any]]:
        emb = vector_literal(await self.embedder.embed(query))
        rows = await self.db.fetch(
            """SELECT runbook_id, title, section, chunk, services, recommended_action,
                      1 - (embedding <=> %s::vector) AS similarity
               FROM runbook_chunks ORDER BY embedding <=> %s::vector LIMIT %s""",
            emb, emb, k * 4,
        )
        best: dict[str, dict] = {}
        for r in rows:
            score = float(r["similarity"]) + (0.1 if service and service in (r["services"] or []) else 0.0)
            if score < MIN_SIMILARITY:
                continue
            cur = best.get(r["runbook_id"])
            if not cur or score > cur["score"]:
                best[r["runbook_id"]] = {
                    "runbook_id": r["runbook_id"], "title": r["title"], "section": r["section"],
                    "excerpt": r["chunk"][:400], "score": round(min(score, 1.0), 3),
                    "recommended_action": r["recommended_action"],
                }
        return sorted(best.values(), key=lambda x: x["score"], reverse=True)[:k]

    async def similar_incidents(self, query: str, k: int = 3, exclude: str | None = None) -> list[dict[str, Any]]:
        emb = vector_literal(await self.embedder.embed(query))
        rows = await self.db.fetch(
            """SELECT incident_id, service, category, summary, root_cause, resolution, created_at,
                      1 - (embedding <=> %s::vector) AS similarity
               FROM incident_memory WHERE incident_id::text <> %s
               ORDER BY embedding <=> %s::vector LIMIT %s""",
            emb, exclude or "", emb, k,
        )
        return [
            {"incident_id": str(r["incident_id"]), "service": r["service"], "category": r["category"],
             "summary": r["summary"], "root_cause": r["root_cause"], "resolution": r["resolution"],
             "similarity": round(float(r["similarity"]), 3)}
            for r in rows if float(r["similarity"]) >= MIN_SIMILARITY
        ]
