"""Ticket System / Connectors service.

Built-in ticket store (JIRA-like keys IAR-100, IAR-101, ...) with correspondence threads,
plus connectors: optional mirroring to a real Jira Cloud project, Slack notifications and
on-call paging. Agents post triage, critic findings and commands to run as separate
comments ("correspondence on the ticket").
"""

from __future__ import annotations

import base64
from contextlib import asynccontextmanager
from typing import Any, Literal

import httpx
from fastapi import HTTPException
from pydantic import BaseModel

from iar_common.config import get_settings
from iar_common.db import Database
from iar_common.logging import get_logger
from iar_common.service import create_app

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
http = httpx.AsyncClient(timeout=10)


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    yield
    await db.close()
    await http.aclose()


app = create_app("ticketing", lifespan=lifespan, readiness={"postgres": db.ping},
                 description="Ticket system (JIRA connector), Slack and on-call notifications")


# --------------------------------------------------------------- connectors
class JiraConnector:
    enabled = bool(settings.jira_base_url and settings.jira_api_token)

    @staticmethod
    def _headers() -> dict[str, str]:
        token = base64.b64encode(f"{settings.jira_email}:{settings.jira_api_token}".encode()).decode()
        return {"Authorization": f"Basic {token}", "Content-Type": "application/json"}

    async def create(self, title: str, description: str, severity: str) -> str | None:
        if not self.enabled:
            return None
        try:
            r = await http.post(f"{settings.jira_base_url}/rest/api/2/issue", headers=self._headers(), json={
                "fields": {"project": {"key": settings.jira_project_key}, "summary": title,
                           "description": description, "issuetype": {"name": "Incident"}, "labels": ["iar", severity]}})
            r.raise_for_status()
            return r.json()["key"]
        except Exception as exc:  # noqa: BLE001
            log.warning("jira.create_failed", error=str(exc))
            return None

    async def comment(self, external_key: str | None, body: str) -> None:
        if not (self.enabled and external_key):
            return
        try:
            await http.post(f"{settings.jira_base_url}/rest/api/2/issue/{external_key}/comment",
                            headers=self._headers(), json={"body": body})
        except Exception as exc:  # noqa: BLE001
            log.warning("jira.comment_failed", error=str(exc))


jira = JiraConnector()


async def notify(channel: str, text: str) -> bool:
    delivered = False
    if settings.slack_webhook_url:
        try:
            r = await http.post(settings.slack_webhook_url, json={"text": f"[{channel}] {text}"})
            delivered = r.status_code < 300
        except Exception as exc:  # noqa: BLE001
            log.warning("slack.post_failed", error=str(exc))
    await db.execute("INSERT INTO notifications (channel, text, delivered) VALUES (%s,%s,%s)", channel, text, delivered)
    log.info("notification", channel=channel, delivered=delivered, text=text[:200])
    return delivered


# --------------------------------------------------------------- API
class TicketIn(BaseModel):
    incident_id: str
    title: str
    severity: str
    description: str = ""


class CommentIn(BaseModel):
    author: str
    kind: Literal["triage", "critic", "command", "human", "system", "escalation", "action", "postmortem", "note"] = "note"
    body: str


class StatusIn(BaseModel):
    status: str


class NotifyIn(BaseModel):
    channel: str = "#incidents"
    text: str


class PageIn(BaseModel):
    incident_id: str
    ticket_key: str | None = None
    severity: str = "P2"
    reason: str


@app.post("/tickets", status_code=201)
async def create_ticket(t: TicketIn) -> dict[str, Any]:
    existing = await db.fetchrow("SELECT key FROM tickets WHERE incident_id=%s", t.incident_id)
    if existing:
        return {"key": existing["key"], "created": False}
    seq = await db.fetchval("SELECT nextval('ticket_seq')")
    key = f"{settings.jira_project_key}-{seq}"
    external = await jira.create(t.title, t.description, t.severity)
    await db.execute("INSERT INTO tickets (key, incident_id, title, severity, description, external_key) VALUES (%s,%s,%s,%s,%s,%s)",
                     key, t.incident_id, t.title, t.severity, t.description, external)
    await notify("#incidents", f"{key} opened ({t.severity}): {t.title}")
    return {"key": key, "created": True, "external_key": external}


@app.get("/tickets")
async def list_tickets(incident_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
    if incident_id:
        return await db.fetch("SELECT * FROM tickets WHERE incident_id=%s", incident_id)
    return await db.fetch("SELECT * FROM tickets ORDER BY created_at DESC LIMIT %s", limit)


@app.get("/tickets/{key}")
async def get_ticket(key: str) -> dict[str, Any]:
    t = await db.fetchrow("SELECT * FROM tickets WHERE key=%s", key)
    if not t:
        raise HTTPException(404, "ticket not found")
    t["comments"] = await db.fetch("SELECT author, kind, body, created_at FROM ticket_comments WHERE ticket_key=%s ORDER BY id", key)
    return t


@app.post("/tickets/{key}/comments", status_code=201)
async def add_comment(key: str, c: CommentIn) -> dict[str, Any]:
    t = await db.fetchrow("SELECT key, external_key FROM tickets WHERE key=%s", key)
    if not t:
        raise HTTPException(404, "ticket not found")
    cid = await db.fetchval("INSERT INTO ticket_comments (ticket_key, author, kind, body) VALUES (%s,%s,%s,%s) RETURNING id",
                            key, c.author, c.kind, c.body)
    await db.execute("UPDATE tickets SET updated_at=now() WHERE key=%s", key)
    await jira.comment(t["external_key"], f"[{c.kind}] {c.author}: {c.body}")
    return {"id": cid}


@app.patch("/tickets/{key}")
async def set_status(key: str, s: StatusIn) -> dict[str, str]:
    n = await db.execute("UPDATE tickets SET status=%s, updated_at=now() WHERE key=%s", s.status, key)
    if not n:
        raise HTTPException(404, "ticket not found")
    return {"key": key, "status": s.status}


@app.post("/notify")
async def post_notification(n: NotifyIn) -> dict[str, bool]:
    return {"delivered": await notify(n.channel, n.text)}


@app.post("/oncall/page")
async def page_oncall(p: PageIn) -> dict[str, Any]:
    # route the page with the alert context: owner team's channel, runbook and dashboard
    row = await db.fetchrow("SELECT context FROM incidents WHERE id=%s", p.incident_id)
    ctx = (row or {}).get("context") or {}
    team = ctx.get("team")
    channel = f"#oncall-{team}" if team else "#oncall"
    extra = "".join(f" | {label}: {ctx[k]}" for label, k in (("owner", "owner"), ("runbook", "runbook_url"),
                                                               ("dashboard", "dashboard_url")) if ctx.get(k))
    text = f"PAGE on-call ({p.severity}) incident {p.incident_id} {p.ticket_key or ''}: {p.reason}{extra}"
    delivered = await notify(channel, text)
    if p.ticket_key:
        body = f"Escalated to on-call{f' ({team})' if team else ''}: {p.reason}"
        if ctx.get("runbook_url"):
            body += f"\nRunbook: {ctx['runbook_url']}"
        await add_comment(p.ticket_key, CommentIn(author="iar-ticketing", kind="escalation", body=body))
    return {"paged": True, "delivered": delivered, "channel": channel}


@app.get("/notifications")
async def list_notifications(limit: int = 50) -> list[dict[str, Any]]:
    return await db.fetch("SELECT channel, text, delivered, created_at FROM notifications ORDER BY id DESC LIMIT %s", limit)
