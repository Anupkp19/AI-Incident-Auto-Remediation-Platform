"""Tool Gateway: the read-only tools the agents call (tool isolation per specialist).

query_metrics, query_logs, query_deployment_history, query_runbook_index (RAG),
query_feature_flags, similar_incidents (vector memory), query_code, get_k8s_resources.
Also owns the vector knowledge base and the demo environment simulator.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from iar_common.config import get_settings
from iar_common.db import Database
from iar_common.embeddings import Embedder
from iar_common.logging import get_logger
from iar_common.service import create_app

from .knowledge import Knowledge
from .live import LiveBackends
from .simulator import SCENARIOS, Simulator

settings = get_settings()
log = get_logger(__name__)
DATA_DIR = Path(os.environ.get("IAR_DATA_DIR", "/app/data"))

db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
knowledge = Knowledge(db, Embedder(settings))
simulator = Simulator(redis)
live = LiveBackends(settings)

TOOL_CATALOG = [
    {"name": "query_metrics", "description": "Golden-signal metrics and anomalies for a service", "args": {"service": "str", "window_minutes": "int"}},
    {"name": "query_logs", "description": "Clustered error logs for a service", "args": {"service": "str", "window_minutes": "int"}},
    {"name": "query_deployment_history", "description": "Recent deployments of a service", "args": {"service": "str"}},
    {"name": "query_runbook_index", "description": "Semantic search over runbooks (RAG)", "args": {"query": "str", "service": "str"}},
    {"name": "query_feature_flags", "description": "Feature-flag values and recent changes", "args": {"service": "str"}},
    {"name": "similar_incidents", "description": "Past incidents similar to a description (vector memory)", "args": {"query": "str"}},
    {"name": "query_code", "description": "Recent code changes / suspicious commits of a service", "args": {"service": "str"}},
    {"name": "get_k8s_resources", "description": "Kubernetes deployment and pod state", "args": {"service": "str"}},
]


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    rb_dir, hist = DATA_DIR / "runbooks", DATA_DIR / "incidents" / "history.json"
    if rb_dir.exists():
        await knowledge.ingest_runbooks(rb_dir)
    await knowledge.ingest_incident_history(hist)
    yield
    await db.close()
    await redis.aclose()


async def _redis_ok() -> bool:
    return bool(await redis.ping())


app = create_app("tools", lifespan=lifespan, readiness={"postgres": db.ping, "redis": _redis_ok},
                 description="Tool gateway + RAG knowledge base for the agents")


class ToolCall(BaseModel):
    service: str = ""
    query: str = ""
    window_minutes: int = 60
    alert_time: datetime | None = None
    incident_id: str | None = None
    k: int = Field(5, ge=1, le=20)


def _alert_time(call: ToolCall) -> datetime:
    return call.alert_time or datetime.now(UTC)


@app.get("/tools")
async def catalog() -> dict[str, Any]:
    return {"tools": TOOL_CATALOG, "backend": settings.tools_backend}


@app.post("/tools/{name}")
async def run_tool(name: str, call: ToolCall) -> dict[str, Any]:
    t = _alert_time(call)
    use_live = settings.tools_backend == "live"
    if name == "query_metrics":
        if use_live and live.has_metrics:
            return await live.query_metrics(call.service, t, call.window_minutes)
        return await simulator.query_metrics(call.service, t, call.window_minutes)
    if name == "query_logs":
        if use_live and live.has_logs:
            return await live.query_logs(call.service, t, call.window_minutes)
        return await simulator.query_logs(call.service, t, call.window_minutes)
    if name == "query_code":
        if use_live and live.has_code(call.service):
            return await live.query_code(call.service, t)
        return await simulator.query_code(call.service, t)
    if name == "query_deployment_history":
        return await simulator.query_deployment_history(call.service, t)
    if name == "query_feature_flags":
        return await simulator.query_feature_flags(call.service, t)
    if name == "get_k8s_resources":
        return await simulator.get_k8s_resources(call.service, t)
    if name == "query_runbook_index":
        matches = await knowledge.search_runbooks(call.query or call.service, call.service or None, call.k)
        return {"query": call.query, "matches": matches, "signals": {"matches": matches},
                "citations": [f"runbook://{m['runbook_id']}#{m['section']}" for m in matches]}
    if name == "similar_incidents":
        matches = await knowledge.similar_incidents(call.query or call.service, min(call.k, 5), exclude=call.incident_id)
        return {"query": call.query, "matches": matches, "signals": {"matches": matches},
                "citations": [f"incident://{m['incident_id']}" for m in matches]}
    raise HTTPException(404, f"unknown tool '{name}'")


class IncidentMemoryIn(BaseModel):
    incident_id: str
    service: str
    category: str = ""
    summary: str
    root_cause: str
    resolution: str = ""


@app.post("/knowledge/incidents")
async def index_incident(item: IncidentMemoryIn) -> dict[str, str]:
    await knowledge.index_incident(item.model_dump())
    return {"status": "indexed"}


@app.post("/knowledge/runbooks/reindex")
async def reindex() -> dict[str, int]:
    return {"chunks": await knowledge.ingest_runbooks(DATA_DIR / "runbooks")}


class SimApply(BaseModel):
    tool: str
    target: dict[str, Any]
    params: dict[str, Any] = {}


@app.post("/simulator/apply")
async def sim_apply(body: SimApply) -> dict[str, Any]:
    return await simulator.apply(body.tool, body.target, body.params)


@app.post("/simulator/reset")
async def sim_reset() -> dict[str, Any]:
    """Demo helper: heals the simulated estate. In the demo environment it also clears the
    dedup/correlation windows so the scripted demo can be run again straight away."""
    await simulator.reset()
    cleared = 0
    if settings.environment == "demo":
        for pattern in ("dedup:*", "corr:*", "orch:alert:*"):
            async for key in simulator.redis.scan_iter(match=pattern):
                cleared += await simulator.redis.delete(key)
    return {"status": "reset", "cleared_keys": cleared}


@app.get("/simulator/scenarios")
async def sim_scenarios() -> dict[str, Any]:
    return {"services": list(SCENARIOS)}
