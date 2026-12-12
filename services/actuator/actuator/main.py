"""Actuator - the only component allowed to change infrastructure.

Exposes the remediation tools from the design (deploy_service, modify_infra,
update_database, toggle_feature_flag). Guarantees:

* every change needs a valid human-approval token (HMAC, short-lived, bound to the action)
* one change per target at a time (Redis distributed lock -> 409 on conflict)
* idempotent: an action that already ran is never re-run (unique audit row)
* every attempt is audited, then verified against the service's golden signals
* update_database only runs pre-approved operations (allow-list)

Backends: `simulator` (default; drives the tools service's simulated estate) or
`kubernetes` (patches Deployments with the official client, in-cluster RBAC).
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

from fastapi import HTTPException
from prometheus_client import Counter
from pydantic import BaseModel
from redis.asyncio import Redis

from iar_common.approval import verify_approval_token
from iar_common.config import get_settings
from iar_common.db import Database, Jsonb
from iar_common.http import ServiceClient
from iar_common.locks import DistributedLock, target_lock_key
from iar_common.logging import get_logger
from iar_common.memory import MemoryStore
from iar_common.service import create_app
from iar_common.store import IncidentStore

from .backends import KubernetesBackend, SimulatorBackend

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
store = IncidentStore(db)
memory = MemoryStore(db, redis, agent_id="actuator")
tools = ServiceClient(settings.tools_url, settings.http_timeout_seconds)

ACTIONS = Counter("iar_actions_total", "Remediation actions executed", ["tool", "outcome"])
ALLOWED_DB_OPERATIONS = {"kill_idle_connections", "analyze_table", "reindex_concurrently", "increase_pool_size"}


def make_backend():
    if settings.actuator_backend == "kubernetes":
        return KubernetesBackend()
    return SimulatorBackend(tools)


backend = make_backend()


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    yield
    await db.close()


app = create_app("actuator", lifespan=lifespan, readiness={"postgres": db.ping}, description="Approved remediation executor")


class ExecuteIn(BaseModel):
    action_id: str
    approval_token: str


@app.get("/tools")
async def list_tools() -> dict[str, Any]:
    return {"backend": settings.actuator_backend, "tools": {
        "deploy_service": "rollback or redeploy a version (params: operation=rollback|deploy, version)",
        "modify_infra": "restart / resize / scale a workload (params: operation, memory_limit, replicas)",
        "update_database": f"pre-approved DB operations only: {sorted(ALLOWED_DB_OPERATIONS)}",
        "toggle_feature_flag": "set a feature flag (params: flag, value)",
    }}


@app.post("/actions/execute")
async def execute(body: ExecuteIn) -> dict[str, Any]:
    action = await db.fetchrow("SELECT * FROM proposed_actions WHERE id=%s", body.action_id)
    if not action:
        raise HTTPException(404, "action not found")
    incident_id = str(action["incident_id"])
    try:
        approver = verify_approval_token(settings.approval_secret, body.approval_token, body.action_id, incident_id)
    except ValueError as exc:
        raise HTTPException(403, str(exc)) from exc

    done = await db.fetchrow("SELECT outcome, detail, backend FROM action_audit WHERE action_id=%s AND outcome IN ('succeeded','failed')",
                             body.action_id)
    if done:  # idempotency: never run the same approved action twice
        return {"outcome": done["outcome"], "backend": done["backend"], "idempotent_replay": True, **done["detail"]}
    if action["status"] not in ("approved", "failed"):
        raise HTTPException(409, f"action status is {action['status']}, expected approved")
    if action["tool"] == "update_database" and action["params"].get("operation") not in ALLOWED_DB_OPERATIONS:
        raise HTTPException(422, "database operation is not on the pre-approved list")

    target = action["target"]
    lock = DistributedLock(redis, target_lock_key(target.get("kind", "deployment"), target.get("namespace", "prod"), target["name"]),
                           ttl_ms=settings.actuator_lock_ttl_seconds * 1000, owner=body.action_id)
    if not await lock.acquire():
        raise HTTPException(409, f"another change is in progress on {target['name']} (held by {await lock.holder()})")
    try:
        await memory.record_event(incident_id, "action_started", {"action_id": body.action_id, "tool": action["tool"]}, actor=approver)
        ttfa = await store.mark_first_action(incident_id)
        try:
            result = await backend.apply(action["tool"], target, action["params"])
            outcome = "succeeded"
        except Exception as exc:  # noqa: BLE001
            result, outcome = {"error": str(exc)}, "failed"
        verification: dict[str, Any] = {}
        if outcome == "succeeded":
            await asyncio.sleep(settings.verify_after_seconds)
            try:
                svc = result.get("service") or target["name"]
                m = await tools.post_json("/tools/query_metrics", {"service": svc, "window_minutes": 10})
                verification = {"healthy": bool(m.get("healthy")), "summary": m.get("summary", "")}
            except Exception as exc:  # noqa: BLE001
                verification = {"healthy": False, "summary": f"verification failed: {exc}"}
        detail = {"result": result, "verification": verification, "verified": bool(verification.get("healthy"))}
        await db.execute("INSERT INTO action_audit (action_id, incident_id, tool, target, params, approved_by, backend, outcome, detail) "
                         "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                         body.action_id, incident_id, action["tool"], Jsonb(target), Jsonb(action["params"]), approver,
                         settings.actuator_backend, outcome, Jsonb(detail))
        await db.execute("UPDATE proposed_actions SET status=%s, result=%s, updated_at=now() WHERE id=%s",
                         "executed" if outcome == "succeeded" else "failed", Jsonb(detail), body.action_id)
        await memory.record_event(incident_id, "action_executed", {"action_id": body.action_id, "outcome": outcome, **detail}, actor=approver)
        ACTIONS.labels(action["tool"], outcome).inc()
        log.info("action.executed", tool=action["tool"], target=target["name"], outcome=outcome, verified=detail["verified"],
                 ttfa_seconds=ttfa, approved_by=approver)
        return {"outcome": outcome, "backend": settings.actuator_backend, "ttfa_seconds": ttfa, **detail}
    finally:
        await lock.release()


@app.get("/audit")
async def audit(incident_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
    if incident_id:
        return await db.fetch("SELECT * FROM action_audit WHERE incident_id=%s ORDER BY id DESC LIMIT %s", incident_id, limit)
    return await db.fetch("SELECT * FROM action_audit ORDER BY id DESC LIMIT %s", limit)
