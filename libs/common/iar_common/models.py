"""Domain models shared across services (alerts, incidents, agent outputs)."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from .ids import new_id  # re-exported: incident, alert and action IDs are UUIDv7


def utcnow() -> datetime:
    return datetime.now(UTC)


class Severity(StrEnum):
    P1 = "P1"
    P2 = "P2"
    P3 = "P3"
    P4 = "P4"

    @property
    def rank(self) -> int:
        return int(self.value[1])


class IncidentStatus(StrEnum):
    """Incident lifecycle (functional requirement #3)."""

    OPEN = "OPEN"  # created from an alert, queued for triage
    TRIAGING = "TRIAGING"  # executor agentic loop running
    CRITIC_REVIEW = "CRITIC_REVIEW"  # phase-2 critic loop is building confidence
    AWAITING_APPROVAL = "AWAITING_APPROVAL"  # report ready, human approval pending
    REMEDIATING = "REMEDIATING"  # approved action executing
    VERIFYING = "VERIFYING"  # post-action health verification
    RESOLVED = "RESOLVED"
    ESCALATED = "ESCALATED"  # handed to on-call (low confidence / triage failed / SLA)


TERMINAL_STATUSES = {IncidentStatus.RESOLVED}


class NormalizedAlert(BaseModel):
    """Alert after standardization, independent of the monitoring vendor."""

    alert_id: str = Field(default_factory=new_id)
    source: str
    source_alert_id: str | None = None
    service: str
    condition: str
    title: str
    description: str = ""
    severity: Severity = Severity.P3
    environment: str = "prod"
    labels: dict[str, str] = Field(default_factory=dict)
    fired_at: datetime = Field(default_factory=utcnow)
    raw: dict[str, Any] = Field(default_factory=dict)

    @field_validator("service", "condition")
    @classmethod
    def _normalize_key(cls, v: str) -> str:
        return v.strip().lower().replace(" ", "-")

    @property
    def fingerprint(self) -> str:
        """Dedup key: hash(service + condition) as in the design."""
        return hashlib.sha256(f"{self.environment}|{self.service}|{self.condition}".encode()).hexdigest()[:32]


class Target(BaseModel):
    kind: str = "deployment"
    namespace: str = "prod"
    name: str


ActionTool = Literal[
    "deploy_service",  # rollback / redeploy a version
    "modify_infra",  # restart pods, resize resources, scale
    "update_database",  # pre-approved database operations only
    "toggle_feature_flag",
    "noop",
]


class ProposedAction(BaseModel):
    tool: ActionTool
    target: Target
    params: dict[str, Any] = Field(default_factory=dict)
    rationale: str = ""
    risk: Literal["low", "medium", "high"] = "medium"
    reversible: bool = True


class EvidenceItem(BaseModel):
    source: str = Field(description="which specialist/tool produced it: metrics, logs, deployments, runbooks, feature_flags, similar_incidents, code")
    claim: str
    citation: str = ""


class Classification(BaseModel):
    category: str = Field(description="deployment | resource | database | dependency | config | network | unknown")
    affected_service: str
    specialists: list[str] = Field(description="subset of: metrics, logs, deployments, runbooks, feature_flags, similar_incidents")
    hypothesis: str = ""
    rationale: str = ""


class SpecialistFinding(BaseModel):
    specialist: str
    key_claims: list[str] = Field(default_factory=list, description="short, factual claims backed by the tool output")
    anomalies_detected: bool = False
    signal_strength: float = Field(0.0, ge=0.0, le=1.0)
    citations: list[str] = Field(default_factory=list)


class TriageReport(BaseModel):
    """Output of the AI loop: root cause, confidence, evidence, runbook refs. No actions taken."""

    summary: str
    root_cause: str
    category: str = "unknown"
    confidence: float = Field(ge=0.0, le=1.0)
    supporting_evidence: list[EvidenceItem] = Field(default_factory=list)
    runbook_refs: list[str] = Field(default_factory=list)
    citations: list[str] = Field(default_factory=list)
    recommended_actions: list[ProposedAction] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)
    actions_taken: list[str] = Field(default_factory=list, description="always empty: the triage loop never acts")


class CritiqueIssue(BaseModel):
    location: str = Field(description="which part of the report is weak (root_cause, evidence, action...)")
    problem: str
    suggested_fix: str


class ToolRequest(BaseModel):
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


class Critique(BaseModel):
    verdict: Literal["approve", "revise", "escalate"]
    confidence_assessment: float = Field(ge=0.0, le=1.0)
    issues: list[CritiqueIssue] = Field(default_factory=list)
    requested_tools: list[ToolRequest] = Field(default_factory=list)


class ChatPlan(BaseModel):
    action: Literal["tool", "propose", "answer"]
    tool: str | None = None
    args: dict[str, Any] = Field(default_factory=dict)
    proposed_action: ProposedAction | None = None
    answer: str | None = None


class ChatAnswer(BaseModel):
    answer: str


class Postmortem(BaseModel):
    title: str
    summary: str
    impact: str
    timeline: list[str]
    root_cause: str
    resolution: str
    action_items: list[str]


class RollingSummary(BaseModel):
    decisions: list[str] = Field(default_factory=list)
    open_items: list[str] = Field(default_factory=list)
    key_facts: list[str] = Field(default_factory=list)
    narrative: str = ""
