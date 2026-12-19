"""Incident state store (PostgreSQL "memory + state" in the diagram)."""

from __future__ import annotations

from typing import Any

from .db import Database, Jsonb
from .ids import new_id
from .models import IncidentStatus

INCIDENT_COLUMNS = (
    "id, ticket_key, service, fingerprint, title, description, severity, status, category, environment, "
    "sla_deadline, first_action_at, created_at, updated_at, resolved_at, escalated, alert_count, "
    "triage_report, critic_report, llm_providers, confidence, labels, context"
)


class IncidentStore:
    def __init__(self, db: Database):
        self.db = db

    async def get(self, incident_id: str) -> dict[str, Any] | None:
        return await self.db.fetchrow(f"SELECT {INCIDENT_COLUMNS} FROM incidents WHERE id=%s", incident_id)

    async def set_status(self, incident_id: str, status: IncidentStatus, **fields: Any) -> None:
        sets = ["status=%s", "updated_at=now()"]
        args: list[Any] = [status.value]
        for k, v in fields.items():
            sets.append(f"{k}=%s")
            args.append(Jsonb(v) if isinstance(v, (dict, list)) else v)
        if status == IncidentStatus.RESOLVED:
            sets.append("resolved_at=now()")
        args.append(incident_id)
        await self.db.execute(f"UPDATE incidents SET {', '.join(sets)} WHERE id=%s", *args)

    async def mark_first_action(self, incident_id: str) -> float | None:
        """Sets first_action_at once; returns time-to-first-action in seconds."""
        row = await self.db.fetchrow(
            """UPDATE incidents SET first_action_at=now() WHERE id=%s AND first_action_at IS NULL
               RETURNING EXTRACT(EPOCH FROM (now() - created_at)) AS ttfa""",
            incident_id,
        )
        return float(row["ttfa"]) if row else None

    async def add_actions(self, incident_id: str, actions: list[dict[str, Any]], proposed_by: str) -> list[str]:
        ids = []
        for a in actions:
            if a.get("tool") == "noop":
                continue
            row = await self.db.fetchrow(
                """INSERT INTO proposed_actions (id, incident_id, tool, target, params, rationale, risk, reversible, proposed_by)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                new_id(), incident_id, a["tool"], Jsonb(a["target"]), Jsonb(a.get("params", {})), a.get("rationale", ""),
                a.get("risk", "medium"), a.get("reversible", True), proposed_by,
            )
            ids.append(str(row["id"]))
        return ids
