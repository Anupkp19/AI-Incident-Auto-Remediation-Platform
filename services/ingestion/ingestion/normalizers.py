"""Alert/event standardization: vendor payload -> NormalizedAlert.

Supported sources: pagerduty, datadog, cloudwatch (SNS), alertmanager (Prometheus),
zenduty and a generic JSON schema. Recovery/OK notifications are dropped.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import Any

from iar_common.models import NormalizedAlert, Severity

SEVERITY_WORDS = {
    "critical": Severity.P1, "p1": Severity.P1, "sev1": Severity.P1, "high": Severity.P1, "page": Severity.P1,
    "error": Severity.P2, "p2": Severity.P2, "sev2": Severity.P2, "major": Severity.P2,
    "warning": Severity.P3, "warn": Severity.P3, "p3": Severity.P3, "sev3": Severity.P3, "medium": Severity.P3,
    "low": Severity.P4, "info": Severity.P4, "p4": Severity.P4, "p5": Severity.P4,
}


def to_severity(value: Any, default: Severity = Severity.P3) -> Severity:
    if value is None:
        return default
    return SEVERITY_WORDS.get(str(value).strip().lower(), default)


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(text).lower()).strip("-")[:80] or "unknown"


def parse_time(value: Any) -> datetime:
    if not value:
        return datetime.now(UTC)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / (1000 if value > 1e12 else 1), UTC)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return datetime.now(UTC)


def _tags_to_dict(tags: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    if isinstance(tags, str):
        tags = [t for t in tags.split(",") if t]
    for t in tags or []:
        k, _, v = str(t).partition(":")
        out[k.strip()] = v.strip() or "true"
    return out


def normalize_pagerduty(p: dict) -> list[NormalizedAlert]:
    ev = p.get("event", p)
    data = ev.get("data", ev)
    if ev.get("event_type", "").endswith(("resolved", "acknowledged")):
        return []
    service = (data.get("service") or {}).get("summary") or data.get("service_name") or "unknown"
    title = data.get("title") or data.get("summary") or "PagerDuty incident"
    sev = (data.get("priority") or {}).get("summary") if isinstance(data.get("priority"), dict) else data.get("priority")
    sev = sev or data.get("urgency")
    return [NormalizedAlert(source="pagerduty", source_alert_id=data.get("id"), service=service, condition=slug(title),
                            title=title, description=data.get("description", ""), severity=to_severity(sev),
                            fired_at=parse_time(ev.get("occurred_at") or data.get("created_at")), raw=p)]


def normalize_datadog(p: dict) -> list[NormalizedAlert]:
    if str(p.get("alert_transition", p.get("transition", ""))).lower() in ("recovered", "ok"):
        return []
    tags = _tags_to_dict(p.get("tags"))
    service = tags.get("service") or p.get("service") or "unknown"
    title = re.sub(r"^\[(Triggered|Warn|Alert)[^\]]*\]\s*", "", p.get("title", "Datadog monitor"))
    sev = p.get("priority") or ("critical" if p.get("alert_type") == "error" else p.get("alert_type"))
    return [NormalizedAlert(source="datadog", source_alert_id=str(p.get("alert_id") or p.get("id") or ""), service=service,
                            condition=slug(p.get("monitor_name") or p.get("alert_metric") or title), title=title,
                            description=p.get("body", p.get("text", "")), severity=to_severity(sev),
                            environment=tags.get("env", "prod"), labels=tags, fired_at=parse_time(p.get("date") or p.get("last_updated")), raw=p)]


def normalize_cloudwatch(p: dict) -> list[NormalizedAlert]:
    msg = p.get("Message", p)
    if isinstance(msg, str):
        msg = json.loads(msg)
    if msg.get("NewStateValue") != "ALARM":
        return []
    dims = {d.get("name") or d.get("Name"): d.get("value") or d.get("Value") for d in (msg.get("Trigger", {}).get("Dimensions") or [])}
    service = dims.get("ServiceName") or dims.get("service") or dims.get("FunctionName") or dims.get("ClusterName") or "unknown"
    sev = "critical" if "critical" in msg.get("AlarmName", "").lower() else msg.get("AlarmDescription", "").split(" ")[0]
    return [NormalizedAlert(source="cloudwatch", source_alert_id=msg.get("AlarmArn"), service=service,
                            condition=slug(msg.get("Trigger", {}).get("MetricName") or msg.get("AlarmName", "alarm")),
                            title=msg.get("AlarmName", "CloudWatch alarm"), description=msg.get("NewStateReason", ""),
                            severity=to_severity(sev), labels={k: str(v) for k, v in dims.items()},
                            fired_at=parse_time(msg.get("StateChangeTime")), raw=p)]


def normalize_alertmanager(p: dict) -> list[NormalizedAlert]:
    out = []
    for a in p.get("alerts", []):
        if a.get("status") == "resolved":
            continue
        labels = a.get("labels", {})
        ann = a.get("annotations", {})
        service = labels.get("service") or labels.get("app") or labels.get("job") or labels.get("deployment") or "unknown"
        out.append(NormalizedAlert(source="alertmanager", source_alert_id=a.get("fingerprint"), service=service,
                                   condition=slug(labels.get("alertname", "alert")), title=ann.get("summary") or labels.get("alertname", "alert"),
                                   description=ann.get("description", ""), severity=to_severity(labels.get("severity")),
                                   environment=labels.get("env", "prod"), labels={k: str(v) for k, v in labels.items()},
                                   fired_at=parse_time(a.get("startsAt")), raw=a))
    return out


def normalize_zenduty(p: dict) -> list[NormalizedAlert]:
    if str(p.get("alert_type", "")).lower() in ("resolved", "acknowledged"):
        return []
    payload = p.get("payload", {})
    service = p.get("service") or payload.get("service") or "unknown"
    title = p.get("message") or p.get("summary") or "Zenduty alert"
    return [NormalizedAlert(source="zenduty", source_alert_id=p.get("entity_id"), service=service, condition=slug(title),
                            title=title, description=p.get("summary", ""), severity=to_severity(p.get("alert_type")), raw=p)]


def normalize_generic(p: dict) -> list[NormalizedAlert]:
    return [NormalizedAlert(source=p.get("source", "generic"), source_alert_id=p.get("id"), service=p["service"],
                            condition=p.get("condition") or slug(p["title"]), title=p["title"],
                            description=p.get("description", ""), severity=to_severity(p.get("severity")),
                            environment=p.get("environment", "prod"), labels=p.get("labels", {}),
                            fired_at=parse_time(p.get("fired_at")), raw=p)]


NORMALIZERS = {
    "pagerduty": normalize_pagerduty,
    "datadog": normalize_datadog,
    "cloudwatch": normalize_cloudwatch,
    "alertmanager": normalize_alertmanager,
    "zenduty": normalize_zenduty,
    "generic": normalize_generic,
}
