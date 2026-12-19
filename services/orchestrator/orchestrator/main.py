"""Orchestrator: owns the incident lifecycle.

* consumes standardized alerts (Kafka `alerts.normalized`, keyed by service)
* actionable grouping: duplicates and correlated alerts (same service inside the
  correlation window) attach to the open incident instead of spawning new triage
* opens the incident + ticket, sets the time-to-first-action SLA deadline (P1 90s,
  P2 5m, P3 15m) and dispatches to the priority topic the executors consume
* SLA watchdog escalates to on-call when the first action is late
* exposes the executor scaling signal (backlog per priority) and the incident API
"""

from __future__ import annotations

import asyncio
import math
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import HTTPException
from fastapi.responses import HTMLResponse
from prometheus_client import Counter, Gauge
from pydantic import BaseModel
from redis.asyncio import Redis

from iar_common.bus import EventBus, Topics
from iar_common.config import SLA_SECONDS, get_settings
from iar_common.db import Database, Jsonb
from iar_common.dedup import release as release_dedup
from iar_common.formatting import context_lines
from iar_common.http import ServiceClient
from iar_common.logging import bind_context, clear_context, get_logger
from iar_common.memory import MemoryStore
from iar_common.models import AlertContext, IncidentStatus, Severity, new_id
from iar_common.service import create_app
from iar_common.store import INCIDENT_COLUMNS, IncidentStore

from .dashboard import DASHBOARD_HTML

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
bus = EventBus(settings.kafka_bootstrap_servers, "orchestrator")
store = IncidentStore(db)
memory = MemoryStore(db, redis, agent_id="orchestrator")
ticketing = ServiceClient(settings.ticketing_url, settings.http_timeout_seconds)
tools = ServiceClient(settings.tools_url, settings.http_timeout_seconds)

INCIDENTS_OPENED = Counter("iar_incidents_opened_total", "Incidents opened", ["severity"])
ALERTS_GROUPED = Counter("iar_alerts_grouped_total", "Alerts attached to an existing incident", ["reason"])
SLA_BREACHES = Counter("iar_sla_breaches_total", "Time-to-first-action SLA breaches", ["severity"])
BACKLOG = Gauge("iar_incident_backlog", "Incidents waiting for an executor", ["severity"])
ACTIVE_STATUSES = [s.value for s in IncidentStatus if s != IncidentStatus.RESOLVED]


def corr_key(env: str, service: str) -> str:
    return f"corr:{env}:{service}"


async def handle_alert(ev: dict[str, Any]) -> None:
    alert_id = ev["alert_id"]
    if not await redis.set(f"orch:alert:{alert_id}", "1", nx=True, ex=86400):
        return  # redelivery (at-least-once): already processed
    service, env = ev["service"], ev.get("environment", "prod")
    severity = Severity(ev.get("severity", "P3"))

    # --- actionable grouping: duplicates and correlated alerts ----------------
    existing_id = await redis.get(corr_key(env, service))
    existing = await store.get(existing_id.decode()) if existing_id else None
    if existing is None and ev.get("duplicate"):
        existing = await db.fetchrow(
            f"SELECT {INCIDENT_COLUMNS} FROM incidents WHERE fingerprint=%s AND status <> 'RESOLVED' ORDER BY created_at DESC LIMIT 1",
            ev["fingerprint"])
    if existing and existing["status"] != IncidentStatus.RESOLVED.value:
        reason = "duplicate" if ev.get("duplicate") else "correlated"
        iid = str(existing["id"])
        upgrade = Severity(existing["severity"]).rank > severity.rank
        await db.execute(
            """UPDATE incidents SET alert_count=alert_count+1, updated_at=now(),
                 severity = CASE WHEN %s THEN %s ELSE severity END,
                 sla_deadline = LEAST(sla_deadline, now() + make_interval(secs => %s))
               WHERE id=%s""",
            upgrade, severity.value, SLA_SECONDS[severity.value], iid)
        await db.execute("UPDATE alerts SET incident_id=%s WHERE id=%s", iid, alert_id)
        if ev.get("context"):  # fold the newer alert's context in (fresh metrics, more log lines)
            merged = AlertContext.model_validate(existing.get("context") or {}).merged_with(AlertContext.model_validate(ev["context"]))
            await db.execute("UPDATE incidents SET context=%s WHERE id=%s", Jsonb(merged.model_dump(mode="json", exclude_defaults=True)), iid)
        await memory.record_event(iid, f"{reason}_alert", {"alert_id": alert_id, "title": ev["title"], "severity": severity.value,
                                                           **({"dedup_count": ev["dedup_count"]} if ev.get("dedup_count") else {})})
        ALERTS_GROUPED.labels(reason).inc()
        log.info("alert.grouped", incident_id=iid, alert_id=alert_id, reason=reason)
        return

    # --- new incident ----------------------------------------------------------------
    iid = new_id()
    bind_context(incident_id=iid)
    try:
        deadline = datetime.now(UTC) + timedelta(seconds=SLA_SECONDS[severity.value])
        await db.execute(
            """INSERT INTO incidents (id, service, fingerprint, title, description, severity, status, environment, labels,
                                      context, sla_deadline)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            iid, service, ev["fingerprint"], ev["title"], ev.get("description", ""), severity.value,
            IncidentStatus.OPEN.value, env, Jsonb(ev.get("labels", {})), Jsonb(ev.get("context") or {}), deadline)
        await db.execute("UPDATE alerts SET incident_id=%s WHERE id=%s", iid, alert_id)
        await redis.set(corr_key(env, service), iid, ex=settings.correlation_window_seconds)
        INCIDENTS_OPENED.labels(severity.value).inc()
        ctx = ev.get("context") or {}
        await memory.record_event(iid, "incident_opened", {"alert_id": alert_id, "source": ev.get("source"),
                                                           "severity": severity.value, "sla_deadline": deadline.isoformat(),
                                                           **{k: ctx[k] for k in ("team", "region", "runbook_url") if ctx.get(k)}})
        try:
            description = "\n".join([ev.get("description", ""), *context_lines(ev.get("context"))]).strip()
            t = await ticketing.post_json("/tickets", {"incident_id": iid, "title": f"[{severity.value}] {service}: {ev['title']}",
                                                       "severity": severity.value, "description": description})
            await db.execute("UPDATE incidents SET ticket_key=%s WHERE id=%s", t["key"], iid)
            await memory.record_event(iid, "ticket_created", {"ticket_key": t["key"]})
        except Exception as exc:  # noqa: BLE001 - ticketing outage must not block triage
            log.warning("ticket.create_failed", error=str(exc))
        topic = Topics.for_severity(severity.value)
        await bus.publish(topic, {"incident_id": iid, "service": service, "severity": severity.value, "alert": ev}, key=service)
        await memory.record_event(iid, "dispatched", {"topic": topic})
        log.info("incident.opened", service=service, severity=severity.value, topic=topic)
    finally:
        clear_context("incident_id")


async def sla_watchdog() -> None:
    while True:
        await asyncio.sleep(5)
        try:
            rows = await db.fetch(
                """UPDATE incidents SET escalated=true, updated_at=now()
                   WHERE first_action_at IS NULL AND escalated=false AND sla_deadline < now()
                     AND status NOT IN ('RESOLVED','ESCALATED') RETURNING id, ticket_key, severity, service""")
            for r in rows:
                SLA_BREACHES.labels(r["severity"]).inc()
                await memory.record_event(str(r["id"]), "sla_breached", {"severity": r["severity"]})
                try:
                    await ticketing.post_json("/oncall/page", {"incident_id": str(r["id"]), "ticket_key": r["ticket_key"],
                                                               "severity": r["severity"], "reason": "time-to-first-action SLA breached"})
                except Exception as exc:  # noqa: BLE001
                    log.warning("sla.page_failed", error=str(exc))
            for sev in ("P1", "P2", "P3", "P4"):
                n = await db.fetchval("SELECT count(*) FROM incidents WHERE status='OPEN' AND severity=%s", sev)
                BACKLOG.labels(sev).set(n or 0)
        except Exception as exc:  # noqa: BLE001
            log.warning("sla.watchdog_error", error=str(exc))


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    await bus.start()
    tasks = [asyncio.create_task(bus.consume([Topics.ALERTS], "orchestrator", handle_alert,
                                             concurrency=settings.kafka_consumer_concurrency)),
             asyncio.create_task(sla_watchdog())]
    yield
    for t in tasks:
        t.cancel()
    await bus.stop()
    await db.close()


async def _redis_ok() -> bool:
    return bool(await redis.ping())


async def _kafka_ok() -> bool:
    return bus.ready


app = create_app("orchestrator", lifespan=lifespan,
                 readiness={"postgres": db.ping, "redis": _redis_ok, "kafka": _kafka_ok},
                 description="Incident lifecycle, grouping, SLA and executor dispatch")


# ------------------------------------------------------------------ API
@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def dashboard() -> str:
    return DASHBOARD_HTML


@app.get("/incidents")
async def list_incidents(status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
    cols = ("id, ticket_key, service, title, severity, status, category, confidence, alert_count, escalated, created_at, "
            "first_action_at, resolved_at, llm_providers, context->>'team' AS team, context->>'region' AS region, "
            "context->>'runbook_url' AS runbook_url")
    if status:
        return await db.fetch(f"SELECT {cols} FROM incidents WHERE status=%s ORDER BY created_at DESC LIMIT %s", status, limit)
    return await db.fetch(f"SELECT {cols} FROM incidents ORDER BY created_at DESC LIMIT %s", limit)


@app.get("/incidents/{incident_id}")
async def get_incident(incident_id: str) -> dict[str, Any]:
    inc = await store.get(incident_id)
    if not inc:
        raise HTTPException(404, "incident not found")
    inc["timeline"] = await memory.timeline(incident_id)
    inc["actions"] = await db.fetch(
        "SELECT id, tool, target, params, rationale, risk, reversible, status, proposed_by, approved_by, result, created_at "
        "FROM proposed_actions WHERE incident_id=%s ORDER BY created_at", incident_id)
    inc["decisions"] = await db.fetch("SELECT agent_id, key, decision, rationale, confidence, created_at FROM decisions WHERE incident_id=%s ORDER BY id", incident_id)
    return inc


class ResolveIn(BaseModel):
    resolution: str
    resolved_by: str = "iar"


@app.post("/incidents/{incident_id}/resolve")
async def resolve(incident_id: str, body: ResolveIn) -> dict[str, Any]:
    inc = await store.get(incident_id)
    if not inc:
        raise HTTPException(404, "incident not found")
    if inc["status"] == IncidentStatus.RESOLVED.value:
        return {"status": "already_resolved"}
    await store.set_status(incident_id, IncidentStatus.RESOLVED)
    await memory.record_event(incident_id, "resolved", {"resolution": body.resolution}, actor=body.resolved_by)
    await redis.delete(corr_key(inc["environment"], inc["service"]))
    # close the dedup windows: if the same failure comes back after the fix, it opens a new incident
    fps = [r["fingerprint"] for r in await db.fetch("SELECT DISTINCT fingerprint FROM alerts WHERE incident_id=%s", incident_id)]
    released = await release_dedup(redis, fps + [inc["fingerprint"]])
    log.info("incident.dedup_released", incident_id=incident_id, keys=released)
    report = inc.get("triage_report") or {}
    # episodic -> vector memory: future triage can retrieve this incident as a similar case
    try:
        await tools.post_json("/knowledge/incidents", {
            "incident_id": incident_id, "service": inc["service"], "category": report.get("category", inc.get("category") or ""),
            "summary": f"{inc['service']} {inc['title']}", "root_cause": report.get("root_cause", "unknown"),
            "resolution": body.resolution})
    except Exception as exc:  # noqa: BLE001
        log.warning("resolve.index_failed", error=str(exc))
    await memory.remember(f"service.{inc['service']}.resolution.{report.get('category', 'unknown')}",
                          {"root_cause": report.get("root_cause"), "resolution": body.resolution, "incident_id": incident_id},
                          importance=0.8 if inc["severity"] in ("P1", "P2") else 0.5, scope=f"service:{inc['service']}",
                          task_id=incident_id, tags=["resolution"])
    if inc.get("ticket_key"):
        try:
            await ticketing.post_json(f"/tickets/{inc['ticket_key']}/comments",
                                      {"author": body.resolved_by, "kind": "system", "body": f"Resolved: {body.resolution}"})
            await ticketing.request("PATCH", f"/tickets/{inc['ticket_key']}", json={"status": "Resolved"})
        except Exception as exc:  # noqa: BLE001
            log.warning("resolve.ticket_update_failed", error=str(exc))
    return {"status": "resolved"}


class EscalateIn(BaseModel):
    reason: str


@app.post("/incidents/{incident_id}/escalate")
async def escalate(incident_id: str, body: EscalateIn) -> dict[str, str]:
    inc = await store.get(incident_id)
    if not inc:
        raise HTTPException(404, "incident not found")
    await store.set_status(incident_id, IncidentStatus.ESCALATED, escalated=True)
    await memory.record_event(incident_id, "escalated", {"reason": body.reason})
    await ticketing.post_json("/oncall/page", {"incident_id": incident_id, "ticket_key": inc["ticket_key"],
                                               "severity": inc["severity"], "reason": body.reason})
    return {"status": "escalated"}


@app.get("/stats")
async def stats() -> dict[str, Any]:
    by_status = await db.fetch("SELECT status, count(*) AS n FROM incidents GROUP BY status")
    ttfa_all = await db.fetch(
        """SELECT severity, count(*) n,
                  round(percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM first_action_at - created_at))::numeric, 2) AS p99_seconds
           FROM incidents WHERE first_action_at IS NOT NULL GROUP BY severity ORDER BY severity""")
    alerts = await db.fetch("SELECT status, count(*) AS n FROM alerts GROUP BY status")
    return {"incidents_by_status": {r["status"]: r["n"] for r in by_status},
            "alerts_by_status": {r["status"]: r["n"] for r in alerts},
            "time_to_first_action": ttfa_all,
            "sla_seconds": SLA_SECONDS}


@app.get("/scaling")
async def scaling() -> dict[str, Any]:
    """Executor scaling recommendation from backlog (KEDA uses Kafka lag in Kubernetes)."""
    rows = await db.fetch("SELECT severity, count(*) n FROM incidents WHERE status IN ('OPEN','TRIAGING') GROUP BY severity")
    backlog = {r["severity"]: r["n"] for r in rows}
    per_replica = settings.executor_concurrency
    p1 = backlog.get("P1", 0)
    rest = sum(v for k, v in backlog.items() if k != "P1")
    return {"backlog": backlog, "per_replica_concurrency": per_replica,
            "recommended_replicas": {"executor-p1": max(1, math.ceil(p1 / per_replica)),
                                     "executor-standard": max(1, math.ceil(rest / per_replica))}}
