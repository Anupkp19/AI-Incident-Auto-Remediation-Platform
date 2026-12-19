"""IAR Chat - the human-in-the-loop surface.

* chat sessions per incident, backed by the chat graph, with rolling summarization
  of older messages (keeps the context window bounded, as in the design notes)
* the approval gate: approving an action mints a short-lived HMAC token and calls the
  actuator; nothing changes production without a human (or an explicit autopilot policy)
* postmortem generation once the incident is resolved
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import HTTPException
from prometheus_client import Counter
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from iar_common import prompts
from iar_common.approval import mint_approval_token
from iar_common.config import get_settings
from iar_common.db import Database, Jsonb
from iar_common.formatting import action_line
from iar_common.http import ServiceClient
from iar_common.llm import AllProvidersFailedError, Budget, BudgetExceededError, LLMRouter
from iar_common.logging import get_logger
from iar_common.memory import MemoryStore
from iar_common.models import AlertContext, IncidentStatus, Postmortem, ProposedAction, RollingSummary, new_id
from iar_common.service import create_app
from iar_common.store import IncidentStore

from .graph import ChatDeps, build_chat_graph

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
store = IncidentStore(db)
memory = MemoryStore(db, redis, agent_id="iar-chat")
tools = ServiceClient(settings.tools_url, settings.http_timeout_seconds)
ticketing = ServiceClient(settings.ticketing_url, settings.http_timeout_seconds)
actuator = ServiceClient(settings.actuator_url, 60.0)
orchestrator = ServiceClient(settings.orchestrator_url, settings.http_timeout_seconds)
llm = LLMRouter(settings, redis)
graph = build_chat_graph(ChatDeps(llm, tools))

APPROVALS = Counter("iar_approvals_total", "Approval decisions", ["decision"])


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    yield
    await db.close()


app = create_app("iar-chat", lifespan=lifespan, readiness={"postgres": db.ping}, description="IAR Chat and approval gate")


class StartSession(BaseModel):
    incident_id: str
    user: str = "oncall"


class ChatIn(BaseModel):
    message: str = Field(min_length=1, max_length=4000)


class Approve(BaseModel):
    approved_by: str = Field(min_length=1, max_length=120)


class Reject(BaseModel):
    rejected_by: str
    reason: str = ""


class HumanProposal(ProposedAction):
    """A fix proposed by the on-call engineer, e.g. for an incident the AI escalated."""

    proposed_by: str = Field(min_length=1, max_length=120)


async def _comment(ticket_key: str | None, kind: str, body: str, author: str = "iar-chat") -> None:
    if ticket_key:
        try:
            await ticketing.post_json(f"/tickets/{ticket_key}/comments", {"author": author, "kind": kind, "body": body})
        except Exception as exc:  # noqa: BLE001
            log.warning("ticket.comment_failed", error=str(exc))


async def _incident_or_404(incident_id: str) -> dict[str, Any]:
    inc = await store.get(incident_id)
    if not inc:
        raise HTTPException(404, "incident not found")
    return inc


def _incident_view(inc: dict[str, Any]) -> dict[str, Any]:
    keep = ("id", "title", "service", "environment", "severity", "status", "ticket_key", "confidence", "triage_report", "created_at")
    view = {k: inc.get(k) for k in keep}
    if inc.get("context"):  # owner, runbook, dashboard, metrics and logs the monitoring tool sent
        view["context"] = AlertContext.model_validate(inc["context"]).for_prompt(max_log_lines=5)
    return view


@app.post("/sessions")
async def start_session(body: StartSession) -> dict[str, Any]:
    await _incident_or_404(body.incident_id)
    sid = new_id()
    await db.execute("INSERT INTO chat_sessions (id, incident_id, user_name) VALUES (%s,%s,%s)", sid, body.incident_id, body.user)
    return {"session_id": sid, "incident_id": body.incident_id}


async def _summarize_if_needed(sid: str, budget: Budget) -> None:
    """Rolling summarization: once enough unsummarized messages pile up, fold the older
    ones into the session summary and keep only the most recent turns verbatim."""
    rows = await db.fetch("SELECT id, role, content FROM chat_messages WHERE session_id=%s AND NOT summarized ORDER BY id", sid)
    if len(rows) < settings.chat_summarize_every:
        return
    old, keep_from = rows[:-2], rows[-2]["id"]
    current = await db.fetchval("SELECT summary FROM chat_sessions WHERE id=%s", sid)
    items = ([{"role": "summary", "content": current}] if current else []) + [{"role": r["role"], "content": r["content"]} for r in old]
    try:
        res, _ = await llm.structured("summarize", prompts.SUMMARIZE, {"items": items}, RollingSummary, budget)
        text = res.narrative + ("\nKey facts: " + "; ".join(res.key_facts) if res.key_facts else "") + \
            ("\nDecisions: " + "; ".join(res.decisions) if res.decisions else "")
    except (AllProvidersFailedError, BudgetExceededError):
        text = (current or "") + "\n" + "\n".join(f"{r['role']}: {r['content'][:160]}" for r in old)
    await db.execute("UPDATE chat_sessions SET summary=%s WHERE id=%s", text[-4000:], sid)
    await db.execute("UPDATE chat_messages SET summarized=true WHERE session_id=%s AND id < %s", sid, keep_from)


@app.post("/sessions/{sid}/messages")
async def chat(sid: str, body: ChatIn) -> dict[str, Any]:
    sess = await db.fetchrow("SELECT * FROM chat_sessions WHERE id=%s", sid)
    if not sess:
        raise HTTPException(404, "session not found")
    inc = await _incident_or_404(str(sess["incident_id"]))
    history = await db.fetch("SELECT role, content FROM chat_messages WHERE session_id=%s AND NOT summarized ORDER BY id", sid)
    await db.execute("INSERT INTO chat_messages (session_id, role, content) VALUES (%s,'user',%s)", sid, body.message)
    budget = Budget.from_settings(settings)
    state = await graph.ainvoke({"message": body.message, "incident": _incident_view(inc), "summary": sess["summary"],
                                 "history": [dict(h) for h in history]},
                                config={"configurable": {"budget": budget}})
    action_id = None
    if state.get("proposal"):
        ids = await store.add_actions(str(inc["id"]), [state["proposal"]], proposed_by=f"chat:{sess['user_name']}")
        action_id = ids[0] if ids else None
        await memory.record_event(str(inc["id"]), "action_proposed_in_chat", {"action_id": action_id, "action": state["proposal"]},
                                  actor=sess["user_name"])
    await db.execute("INSERT INTO chat_messages (session_id, role, content, data) VALUES (%s,'assistant',%s,%s)",
                     sid, state["answer"], Jsonb({"plan": state.get("plan"), "action_id": action_id, "providers": state.get("providers", [])}))
    await _summarize_if_needed(sid, budget)
    return {"answer": state["answer"], "plan": state.get("plan", {}).get("action"), "tool": state.get("plan", {}).get("tool"),
            "proposed_action_id": action_id, "providers": state.get("providers", [])}


@app.get("/sessions/{sid}")
async def get_session(sid: str) -> dict[str, Any]:
    sess = await db.fetchrow("SELECT * FROM chat_sessions WHERE id=%s", sid)
    if not sess:
        raise HTTPException(404, "session not found")
    msgs = await db.fetch("SELECT role, content, summarized, created_at FROM chat_messages WHERE session_id=%s ORDER BY id", sid)
    return {"session": sess, "messages": msgs}


@app.get("/incidents/{incident_id}/actions")
async def list_actions(incident_id: str) -> list[dict[str, Any]]:
    return await db.fetch("SELECT * FROM proposed_actions WHERE incident_id=%s ORDER BY created_at", incident_id)


@app.post("/incidents/{incident_id}/actions", status_code=201)
async def propose_action(incident_id: str, body: HumanProposal) -> dict[str, Any]:
    """On-call proposes a fix. It goes through the same gate as the AI's proposals: it waits
    for approval, the actuator checks the signed approval token and its safety rules, applies
    it under a per-target lock and verifies the service before the incident is resolved."""
    inc = await _incident_or_404(incident_id)
    if inc["status"] == IncidentStatus.RESOLVED.value:
        raise HTTPException(409, "incident is already resolved")
    if body.tool == "noop":
        raise HTTPException(422, "noop is not an action")
    action = body.model_dump(exclude={"proposed_by"})
    action["target"] = body.target.model_dump()
    [action_id] = await store.add_actions(incident_id, [action], proposed_by=body.proposed_by)
    row = await db.fetchrow("SELECT * FROM proposed_actions WHERE id=%s", action_id)
    await memory.record_event(incident_id, "action_proposed", {"action_id": action_id, "tool": body.tool, "by": "human"},
                              actor=body.proposed_by)
    await memory.log_decision(incident_id, "human.proposed_action", action_line(row), body.rationale, 1.0, task_id=incident_id)
    await _comment(inc["ticket_key"], "human", f"{body.proposed_by} proposed: {action_line(row)}. {body.rationale}".strip(),
                   author=body.proposed_by)
    await store.set_status(incident_id, IncidentStatus.AWAITING_APPROVAL)
    return dict(row)


@app.post("/incidents/{incident_id}/actions/{action_id}/approve")
async def approve(incident_id: str, action_id: str, body: Approve) -> dict[str, Any]:
    inc = await _incident_or_404(incident_id)
    row = await db.fetchrow("UPDATE proposed_actions SET status='approved', approved_by=%s, updated_at=now() "
                            "WHERE id=%s AND incident_id=%s AND status='pending' RETURNING *", body.approved_by, action_id, incident_id)
    if not row:
        existing = await db.fetchrow("SELECT status FROM proposed_actions WHERE id=%s AND incident_id=%s", action_id, incident_id)
        if not existing:
            raise HTTPException(404, "action not found")
        raise HTTPException(409, f"action is already {existing['status']}")
    APPROVALS.labels("approved").inc()
    await memory.record_event(incident_id, "action_approved", {"action_id": action_id, "tool": row["tool"]}, actor=body.approved_by)
    await memory.log_decision(incident_id, "human.approved_action", action_line(row), f"approved by {body.approved_by}", 1.0, task_id=incident_id)
    await _comment(inc["ticket_key"], "human", f"{body.approved_by} approved: {action_line(row)}", author=body.approved_by)
    await store.set_status(incident_id, IncidentStatus.REMEDIATING)

    token = mint_approval_token(settings.approval_secret, action_id, incident_id, body.approved_by, settings.approval_ttl_seconds)
    try:
        result = await actuator.post_json("/actions/execute", {"action_id": action_id, "approval_token": token})
    except Exception as exc:  # noqa: BLE001
        await db.execute("UPDATE proposed_actions SET status='failed', result=%s, updated_at=now() WHERE id=%s",
                         Jsonb({"error": str(exc)}), action_id)
        await store.set_status(incident_id, IncidentStatus.AWAITING_APPROVAL)
        await _comment(inc["ticket_key"], "action", f"Execution failed: {exc}")
        raise HTTPException(502, f"actuator failed: {exc}") from exc

    verified = bool(result.get("verified"))
    await _comment(inc["ticket_key"], "action",
                   f"Executed {action_line(row)} via {result.get('backend')}: {result.get('outcome')}. "
                   f"Verification: {'healthy' if verified else 'not yet healthy'} ({result.get('verification', {}).get('summary', '')})")
    if verified:
        await orchestrator.post_json(f"/incidents/{incident_id}/resolve",
                                     {"resolved_by": body.approved_by, "resolution": action_line(row)})
    else:
        await store.set_status(incident_id, IncidentStatus.AWAITING_APPROVAL)
    return {"action_id": action_id, **result}


@app.post("/incidents/{incident_id}/actions/{action_id}/reject")
async def reject(incident_id: str, action_id: str, body: Reject) -> dict[str, Any]:
    inc = await _incident_or_404(incident_id)
    row = await db.fetchrow("UPDATE proposed_actions SET status='rejected', approved_by=%s, result=%s, updated_at=now() "
                            "WHERE id=%s AND incident_id=%s AND status='pending' RETURNING *",
                            body.rejected_by, Jsonb({"reason": body.reason}), action_id, incident_id)
    if not row:
        raise HTTPException(409, "action not pending")
    APPROVALS.labels("rejected").inc()
    await memory.record_event(incident_id, "action_rejected", {"action_id": action_id, "reason": body.reason}, actor=body.rejected_by)
    await _comment(inc["ticket_key"], "human", f"{body.rejected_by} rejected {action_line(row)}: {body.reason}", author=body.rejected_by)
    return {"action_id": action_id, "status": "rejected"}


@app.post("/incidents/{incident_id}/postmortem")
async def postmortem(incident_id: str) -> dict[str, Any]:
    inc = await _incident_or_404(incident_id)
    timeline = await memory.timeline(incident_id)
    actions = await db.fetch("SELECT tool, params, status, approved_by FROM proposed_actions WHERE incident_id=%s ORDER BY created_at", incident_id)
    payload = {"incident": {k: inc.get(k) for k in ("title", "service", "severity", "ticket_key", "alert_count", "status")},
               "report": inc.get("triage_report"), "timeline": timeline, "actions": actions}
    res, meta = await llm.structured("postmortem", prompts.POSTMORTEM, payload, Postmortem, Budget.from_settings(settings))
    md = (f"# {res.title}\n\n## Summary\n{res.summary}\n\n## Impact\n{res.impact}\n\n## Timeline\n" +
          "\n".join(f"- {t}" for t in res.timeline) + f"\n\n## Root cause\n{res.root_cause}\n\n## Resolution\n{res.resolution}\n\n"
          "## Action items\n" + "\n".join(f"- [ ] {a}" for a in res.action_items) + f"\n\n_Generated by IAR via {meta['provider']}_\n")
    await db.execute("INSERT INTO postmortems (incident_id, markdown) VALUES (%s,%s) "
                     "ON CONFLICT (incident_id) DO UPDATE SET markdown=EXCLUDED.markdown, created_at=now()", incident_id, md)
    await _comment(inc["ticket_key"], "postmortem", md)
    return {"incident_id": incident_id, "markdown": md, "provider": meta["provider"]}
