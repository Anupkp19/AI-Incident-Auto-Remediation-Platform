"""Executor: where the agentic triage loop runs.

Consumes incidents from the priority topics (incidents.p1/p2/p3), runs the LangGraph
triage graph under an SLA-aware timeout and per-incident budgets, persists the report
(memory + state), posts it to the ticket and routes the incident:
  approval  -> AWAITING_APPROVAL (actions proposed, nothing executed)
  critic    -> phase-2 background critic loop (incidents.critic)
  escalate  -> on-call
Executors are stateless and scale horizontally on Kafka lag (KEDA in Kubernetes).
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

from prometheus_client import Counter, Histogram
from redis.asyncio import Redis

from iar_common.bus import EventBus, Topics
from iar_common.config import SLA_SECONDS, get_settings
from iar_common.db import Database
from iar_common.formatting import action_line, command_for, report_comment
from iar_common.http import ServiceClient
from iar_common.llm import Budget, LLMRouter
from iar_common.locks import DistributedLock
from iar_common.logging import bind_context, clear_context, get_logger
from iar_common.memory import MemoryStore
from iar_common.models import IncidentStatus
from iar_common.service import create_app
from iar_common.store import IncidentStore

from .graph import Deps, build_triage_graph

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
bus = EventBus(settings.kafka_bootstrap_servers, "executor")
store = IncidentStore(db)
memory = MemoryStore(db, redis, agent_id="executor")
tools = ServiceClient(settings.tools_url, settings.http_timeout_seconds)
ticketing = ServiceClient(settings.ticketing_url, settings.http_timeout_seconds)
chat = ServiceClient(settings.iar_chat_url, settings.http_timeout_seconds)
llm = LLMRouter(settings, redis)
graph = build_triage_graph(Deps(settings, llm, tools, memory))

TRIAGES = Counter("iar_triages_total", "Triage runs", ["route"])
TTFA = Histogram("iar_time_to_first_action_seconds", "Alert to first triage output", ["severity"],
                 buckets=(5, 10, 20, 30, 45, 60, 90, 120, 300, 600, 900))
TRIAGE_SECONDS = Histogram("iar_triage_seconds", "Triage graph duration", ["severity"])


async def post_comment(ticket_key: str | None, kind: str, body: str, author: str = "iar-executor") -> None:
    if not ticket_key:
        return
    try:
        await ticketing.post_json(f"/tickets/{ticket_key}/comments", {"author": author, "kind": kind, "body": body})
    except Exception as exc:  # noqa: BLE001
        log.warning("ticket.comment_failed", error=str(exc))


async def handle_incident(msg: dict[str, Any]) -> None:
    iid = msg["incident_id"]
    lock = DistributedLock(redis, f"lock:triage:{iid}", ttl_ms=10 * 60_000)
    if not await lock.acquire():
        return
    bind_context(incident_id=iid)
    try:
        inc = await store.get(iid)
        if not inc or inc["status"] != IncidentStatus.OPEN.value:
            return  # already handled (redelivery)
        severity = inc["severity"]
        await store.set_status(iid, IncidentStatus.TRIAGING)
        await memory.record_event(iid, "triage_started", {"executor_topic": Topics.for_severity(severity)})
        budget = Budget.from_settings(settings)
        # leave headroom inside the time-to-first-action SLA
        timeout = max(30.0, SLA_SECONDS.get(severity, 300) * 0.85)
        loop = asyncio.get_running_loop()
        started = loop.time()
        try:
            state = await asyncio.wait_for(
                graph.ainvoke({"incident_id": iid, "alert": msg["alert"]}, config={"configurable": {"budget": budget}}),
                timeout=timeout)
        except TimeoutError:
            state = {"route": "escalate", "report": {"summary": "Triage timed out", "root_cause": "unknown", "confidence": 0.0,
                                                     "supporting_evidence": [], "recommended_actions": [], "actions_taken": []},
                     "providers": [], "trace": ["timeout"], "errors": [f"triage exceeded {timeout:.0f}s"], "findings": []}
        TRIAGE_SECONDS.labels(severity).observe(loop.time() - started)
        report, route = state["report"], state["route"]
        providers = list(dict.fromkeys(state.get("providers", [])))
        attempts = state.get("llm_attempts", [])
        fallback_path = [f"{a['provider']}:{a['outcome']}" for a in attempts if a["outcome"] != "ok"][:6]

        await store.set_status(
            iid, IncidentStatus.TRIAGING, triage_report=report, confidence=report["confidence"],
            category=report.get("category"), llm_providers=providers)
        await memory.record_event(iid, "triage_completed", {
            "route": route, "confidence": report["confidence"], "root_cause": report["root_cause"],
            "graph_trace": state.get("trace", []), "budget": budget.as_dict(), "llm_fallbacks": fallback_path,
            "errors": state.get("errors", [])})
        await memory.log_decision(iid, "triage.root_cause", report["root_cause"], report.get("summary", ""), report["confidence"], task_id=iid)
        await post_comment(inc["ticket_key"], "triage", report_comment(report, providers))
        ttfa = await store.mark_first_action(iid)
        if ttfa is not None:
            TTFA.labels(severity).observe(ttfa)
        TRIAGES.labels(route).inc()
        log.info("triage.done", route=route, confidence=report["confidence"], providers=providers, ttfa=ttfa,
                 llm_calls=budget.llm_calls, tool_calls=budget.tool_calls)

        if route == "approval":
            ids = await store.add_actions(iid, report["recommended_actions"], proposed_by="executor")
            for a in report["recommended_actions"]:
                if a.get("tool") != "noop":
                    await post_comment(inc["ticket_key"], "command",
                                       f"Step to run (awaiting on-call approval in IAR Chat): {action_line(a)}\n$ {command_for(a)}")
            await store.set_status(iid, IncidentStatus.AWAITING_APPROVAL)
            await memory.record_event(iid, "awaiting_approval", {"action_ids": ids})
            await maybe_autoremediate(iid, ids, report)
        elif route == "critic":
            await store.set_status(iid, IncidentStatus.CRITIC_REVIEW)
            await bus.publish(Topics.CRITIC, {"incident_id": iid, "alert": msg["alert"], "report": report,
                                              "findings": state.get("working_findings") or state.get("findings", [])},
                              key=inc["service"])
            await memory.record_event(iid, "sent_to_critic", {"reason": "confidence below threshold or risky action"})
        else:
            await store.set_status(iid, IncidentStatus.ESCALATED, escalated=True)
            await memory.record_event(iid, "escalated", {"reason": "; ".join(state.get("errors", [])) or "triage failed"})
            try:
                await ticketing.post_json("/oncall/page", {"incident_id": iid, "ticket_key": inc["ticket_key"], "severity": severity,
                                                           "reason": "automated triage failed: " + "; ".join(state.get("errors", []))[:300]})
            except Exception as exc:  # noqa: BLE001
                log.warning("page.failed", error=str(exc))
    finally:
        clear_context("incident_id")
        await lock.release()


async def maybe_autoremediate(iid: str, action_ids: list[str], report: dict[str, Any]) -> None:
    """Optional, off by default: auto-approve low-risk reversible actions at high confidence."""
    if not settings.auto_remediate_low_risk or report["confidence"] < 0.9:
        return
    for aid, a in zip(action_ids, [x for x in report["recommended_actions"] if x.get("tool") != "noop"], strict=False):
        if a.get("risk") == "low" and a.get("reversible", True):
            await chat.post_json(f"/incidents/{iid}/actions/{aid}/approve", {"approved_by": "iar-autopilot"})


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    await bus.start()
    consumer = asyncio.create_task(bus.consume(settings.executor_topic_list, "executors", handle_incident,
                                               concurrency=settings.executor_concurrency))
    yield
    consumer.cancel()
    await bus.stop()
    await db.close()


async def _kafka_ok() -> bool:
    return bus.ready


app = create_app("executor", lifespan=lifespan, readiness={"postgres": db.ping, "kafka": _kafka_ok},
                 description="Agentic triage executor (LangGraph)")


@app.get("/llm/status")
async def llm_status() -> dict[str, Any]:
    return await llm.status()


@app.get("/lag")
async def lag() -> dict[str, int]:
    return {"lag": await bus.lag()}
