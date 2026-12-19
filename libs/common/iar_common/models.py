"""Domain models shared across services (alerts, incidents, agent outputs)."""

from __future__ import annotations

import hashlib
import json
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


# --- alert context ---------------------------------------------------------------
# Monitoring tools send far more than a title: where it runs, who owns it, the runbook,
# the dashboard, the numbers that tripped the alert, the last deploy and a few log lines.
# Normalizers map each vendor's fields onto this one shape so every service can use it.

CONTEXT_LIST_LIMIT = 20  # log lines / links kept per alert
CONTEXT_TEXT_LIMIT = 500  # characters kept per log line or value
CONTEXT_METRICS_LIMIT = 30


def _clip(value: Any, limit: int = CONTEXT_TEXT_LIMIT) -> str:
    text = str(value)
    return text if len(text) <= limit else text[: limit - 3] + "..."


class AlertContext(BaseModel):
    """Structured context carried by an alert (everything optional)."""

    region: str | None = None
    cluster: str | None = None
    namespace: str | None = None
    host: str | None = None
    team: str | None = None
    owner: str | None = None
    tier: str | None = None
    runbook_url: str | None = None
    dashboard_url: str | None = None
    source_url: str | None = None
    query: str | None = None  # the monitor expression that fired
    threshold: str | None = None
    value: str | None = None  # observed value when it fired
    metrics: dict[str, Any] = Field(default_factory=dict)  # snapshot of related numbers
    recent_deploy: dict[str, Any] | None = None  # what the monitoring tool knows about the last deploy
    log_excerpt: list[str] = Field(default_factory=list)
    affected_endpoints: list[str] = Field(default_factory=list)
    customer_impact: str | None = None
    links: list[str] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)  # vendor fields with no slot above

    @field_validator("log_excerpt", "links", "affected_endpoints", mode="before")
    @classmethod
    def _bounded_list(cls, v: Any) -> list[str]:
        if v is None:
            return []
        if isinstance(v, str):
            v = [line for line in v.splitlines() if line.strip()]
        return [_clip(x) for x in list(v)[:CONTEXT_LIST_LIMIT]]

    @field_validator("metrics", mode="before")
    @classmethod
    def _bounded_metrics(cls, v: Any) -> dict[str, Any]:
        if not isinstance(v, dict):
            return {}
        return {str(k)[:80]: (x if isinstance(x, (int, float)) else _clip(x, 120)) for k, x in list(v.items())[:CONTEXT_METRICS_LIMIT]}

    @field_validator("region", "cluster", "namespace", "host", "team", "owner", "tier", "runbook_url", "dashboard_url",
                     "source_url", "query", "threshold", "value", "customer_impact", mode="before")
    @classmethod
    def _text(cls, v: Any) -> str | None:
        return None if v in (None, "") else _clip(v)

    def is_empty(self) -> bool:
        return not self.model_dump(exclude_defaults=True)

    def for_prompt(self, max_log_lines: int = 8) -> dict[str, Any]:
        """Compact view for LLM prompts: drops empty fields, keeps the newest log lines."""
        d = self.model_dump(exclude_defaults=True)
        if "log_excerpt" in d:
            d["log_excerpt"] = d["log_excerpt"][-max_log_lines:]
        if "extra" in d:
            d["extra"] = {k: _clip(v, 200) for k, v in list(d["extra"].items())[:10]}
        return d

    def merged_with(self, newer: AlertContext) -> AlertContext:
        """Context of an incident after another alert joins it: newer values win, numbers are
        refreshed, log lines and links are appended (bounded)."""
        old, new = self.model_dump(), newer.model_dump(exclude_defaults=True)
        for k, v in new.items():
            if k in ("log_excerpt", "links", "affected_endpoints"):
                old[k] = list(dict.fromkeys([*old.get(k, []), *v]))[-CONTEXT_LIST_LIMIT:]
            elif k in ("metrics", "extra"):
                old[k] = {**old.get(k, {}), **v}
            else:
                old[k] = v
        return AlertContext.model_validate(old)


_CONTEXT_ALIASES: dict[str, tuple[str, ...]] = {
    "region": ("region", "aws_region", "location", "zone", "availability_zone", "datacenter", "dc"),
    "cluster": ("cluster", "kube_cluster_name", "cluster_name", "k8s_cluster", "ecs_cluster"),
    "namespace": ("namespace", "kube_namespace", "k8s_namespace"),
    "host": ("host", "hostname", "instance", "pod", "pod_name", "node"),
    "team": ("team", "owner_team", "squad", "escalation_team"),
    "owner": ("owner", "service_owner", "oncall", "on_call"),
    "tier": ("tier", "criticality", "service_tier"),
    "runbook_url": ("runbook_url", "runbook", "playbook", "playbook_url"),
    "dashboard_url": ("dashboard_url", "dashboard", "grafana_url", "snapshot", "snapshot_url"),
    "source_url": ("source_url", "generatorurl", "generator_url", "link", "html_url", "event_url", "alert_url"),
    "query": ("query", "alert_query", "expr", "expression"),
    "threshold": ("threshold",),
    "value": ("value", "current_value", "alert_value", "observed_value"),
    "metrics": ("metrics", "metrics_snapshot", "snapshot_metrics"),
    "recent_deploy": ("recent_deploy", "last_deploy", "deployment", "last_deployment"),
    "log_excerpt": ("log_excerpt", "logs", "log_lines", "sample_logs", "error_logs"),
    "affected_endpoints": ("affected_endpoints", "endpoints", "routes"),
    "customer_impact": ("customer_impact", "impact", "business_impact"),
    "links": ("links", "urls"),
}
_ALIAS_TO_FIELD = {alias: f for f, aliases in _CONTEXT_ALIASES.items() for alias in aliases}


def context_from(*sources: dict[str, Any] | None, extra_keys: tuple[str, ...] = ()) -> AlertContext:
    """Build an AlertContext from vendor dicts (labels, annotations, custom details ...).
    Known keys fill their slot (first source wins); `extra_keys` are kept under `extra`."""
    found: dict[str, Any] = {}
    extra: dict[str, Any] = {}
    for src in sources:
        for key, value in (src or {}).items():
            if value in (None, "", [], {}):
                continue
            k = str(key).strip().lower().replace("-", "_").replace(" ", "_")
            field = _ALIAS_TO_FIELD.get(k)
            if field and field not in found:
                if field in ("metrics", "recent_deploy") and isinstance(value, str) and value.strip().startswith("{"):
                    try:
                        value = json.loads(value)
                    except ValueError:
                        continue
                if field == "links" and isinstance(value, list):
                    value = [x.get("href", x) if isinstance(x, dict) else x for x in value]
                found[field] = value
            elif k in extra_keys and k not in extra:
                extra[k] = value
    if extra:
        found["extra"] = extra
    try:
        return AlertContext.model_validate(found)
    except ValueError:  # a vendor sent an odd type: keep what validates on its own
        ok = {}
        for k, v in found.items():
            try:
                AlertContext.model_validate({k: v})
                ok[k] = v
            except ValueError:
                continue
        return AlertContext.model_validate(ok)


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
    annotations: dict[str, str] = Field(default_factory=dict)  # free-text vendor annotations
    context: AlertContext = Field(default_factory=AlertContext)
    fired_at: datetime = Field(default_factory=utcnow)
    raw: dict[str, Any] = Field(default_factory=dict)

    @field_validator("annotations", mode="before")
    @classmethod
    def _bounded_annotations(cls, v: Any) -> dict[str, str]:
        return {str(k)[:80]: _clip(x, 2000) for k, x in list((v or {}).items())[:50]}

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


def alert_prompt_view(alert: dict[str, Any], max_log_lines: int = 8) -> dict[str, Any]:
    """The alert as LLM prompts see it: core fields plus a compact context block.
    Bounded so a large vendor payload cannot blow the agent's token budget."""
    keep = ("service", "title", "description", "severity", "environment", "condition", "source", "fired_at", "labels")
    view = {k: alert[k] for k in keep if alert.get(k) not in (None, "", {}, [])}
    if view.get("description"):
        view["description"] = _clip(view["description"], 1000)
    ctx = alert.get("context") or {}
    if ctx:
        compact = AlertContext.model_validate(ctx).for_prompt(max_log_lines)
        if compact:
            view["context"] = compact
    ann = {k: _clip(v, 300) for k, v in (alert.get("annotations") or {}).items()
           if k.lower() not in ("summary", "description", "runbook_url", "dashboard_url")}
    if ann:
        view["annotations"] = dict(list(ann.items())[:10])
    return view
