"""Critic service (phase-2 background loop).

Consumes `incidents.critic`, runs the critic/refiner graph to gain confidence on the
triage, keeps the ticket updated with correspondence (critic findings, then each command
to run as a separate comment), and decides: AWAITING_APPROVAL or ESCALATED to on-call.
Decisions are persisted to long-term memory only after the critic signs off.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

from prometheus_client import Counter, Histogram
from redis.asyncio import Redis

from iar_common.bus import EventBus, Topics
from iar_common.config import get_settings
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

from .graph import Deps, build_critic_graph

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
bus = EventBus(settings.kafka_bootstrap_servers, "critic")
store = IncidentStore(db)
memory = MemoryStore(db, redis, agent_id="critic")
tools = ServiceClient(settings.tools_url, settings.http_timeout_seconds)
ticketing = ServiceClient(settings.ticketing_url, settings.http_timeout_seconds)
chat = ServiceClient(settings.iar_chat_url, settings.http_timeout_seconds)
llm = LLMRouter(settings, redis)
graph = build_critic_graph(Deps(settings, llm, tools))

CRITIC_RUNS = Counter("iar_critic_runs_total", "Critic loop outcomes", ["route"])
CRITIC_ROUNDS = Histogram("iar_critic_rounds", "Critique rounds per incident", buckets=(1, 2, 3, 4, 5))


async def comment(ticket_key: str | None, kind: str, body: str) -> None:
    if ticket_key:
        try:
            await ticketing.post_json(f"/tickets/{ticket_key}/comments", {"author": "iar-critic", "kind": kind, "body": body})
        except Exception as exc:  # noqa: BLE001
            log.warning("ticket.comment_failed", error=str(exc))


async def handle(msg: dict[str, Any]) -> None:
    iid = msg["incident_id"]
    lock = DistributedLock(redis, f"lock:critic:{iid}", ttl_ms=15 * 60_000)
    if not await lock.acquire():
        return
    bind_context(incident_id=iid)
    try:
        inc = await store.get(iid)
        if not inc or inc["status"] != IncidentStatus.CRITIC_REVIEW.value:
            return
        await memory.record_event(iid, "critic_started", {"initial_confidence": msg["report"].get("confidence")})
        budget = Budget.from_settings(settings)
        state = await graph.ainvoke({"incident_id": iid, "alert": msg["alert"], "report": msg["report"],
                                     "findings": msg.get("findings", []), "iteration": 0},
                                    config={"configurable": {"budget": budget}})
        report, route = state["report"], state["final_route"]
        CRITIC_RUNS.labels(route).inc()
        CRITIC_ROUNDS.observe(state["iteration"])
        providers = list(dict.fromkeys((inc.get("llm_providers") or []) + state.get("providers", [])))
        critic_report = {"route": route, "reason": state["final_reason"], "iterations": state["iteration"],
                         "critiques": state.get("critiques", []), "trace": state.get("trace", []),
                         "evidence_tools": [e["tool"] for e in state.get("new_evidence", [])]}
        await store.set_status(iid, IncidentStatus.CRITIC_REVIEW, triage_report=report, critic_report=critic_report,
                               confidence=report["confidence"], llm_providers=providers)
        await memory.record_event(iid, "critic_completed", {"route": route, "reason": state["final_reason"],
                                                            "confidence": report["confidence"], "trace": state.get("trace", [])})
        issues = "; ".join(i["problem"] for c in state.get("critiques", []) for i in c.get("issues", [])) or "none"
        await comment(inc["ticket_key"], "critic",
                      f"Critic review ({state['iteration']} round(s)): {route.upper()} - {state['final_reason']}.\n"
                      f"Issues raised: {issues}\n" + report_comment(report, providers, header="Refined triage"))

        if route == "approve":
            # write strategy: persist only after the critic has signed off
            await memory.log_decision(iid, "critic.approved_root_cause", report["root_cause"], state["final_reason"],
                                      report["confidence"], task_id=iid)
            await memory.remember(f"service.{inc['service']}.pattern.{report.get('category', 'unknown')}",
                                  {"root_cause": report["root_cause"], "actions": [action_line(a) for a in report["recommended_actions"]]},
                                  importance=0.7, scope=f"service:{inc['service']}", task_id=iid, tags=["critic-approved"])
            ids = await store.add_actions(iid, report["recommended_actions"], proposed_by="critic")
            for a in report["recommended_actions"]:
                await comment(inc["ticket_key"], "command",
                              f"Step to run (awaiting on-call approval in IAR Chat): {action_line(a)}\n$ {command_for(a)}")
            await store.set_status(iid, IncidentStatus.AWAITING_APPROVAL)
            await memory.record_event(iid, "awaiting_approval", {"action_ids": ids})
            if settings.auto_remediate_low_risk and report["confidence"] >= 0.9:
                real = [a for a in report["recommended_actions"] if a.get("tool") != "noop"]
                for aid, a in zip(ids, real, strict=False):
                    if a.get("risk") == "low" and a.get("reversible", True):
                        await chat.post_json(f"/incidents/{iid}/actions/{aid}/approve", {"approved_by": "iar-autopilot"})
        else:
            await store.set_status(iid, IncidentStatus.ESCALATED, escalated=True)
            await memory.log_decision(iid, "critic.escalated", "escalate to on-call", state["final_reason"], report["confidence"], task_id=iid)
            try:
                await ticketing.post_json("/oncall/page", {"incident_id": iid, "ticket_key": inc["ticket_key"], "severity": inc["severity"],
                                                           "reason": f"low confidence triage ({report['confidence']}): {state['final_reason']}"})
            except Exception as exc:  # noqa: BLE001
                log.warning("page.failed", error=str(exc))
        log.info("critic.done", route=route, confidence=report["confidence"], rounds=state["iteration"])
    finally:
        clear_context("incident_id")
        await lock.release()


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    await bus.start()
    consumer = asyncio.create_task(bus.consume([Topics.CRITIC], "critics", handle, concurrency=settings.kafka_consumer_concurrency))
    yield
    consumer.cancel()
    await bus.stop()
    await db.close()


async def _kafka_ok() -> bool:
    return bus.ready


app = create_app("critic", lifespan=lifespan, readiness={"postgres": db.ping, "kafka": _kafka_ok},
                 description="Phase-2 critic/refiner loop")


@app.get("/llm/status")
async def llm_status() -> dict[str, Any]:
    return await llm.status()
