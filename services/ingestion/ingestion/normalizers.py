"""Alert/event standardization: vendor payload -> NormalizedAlert.

Supported sources: pagerduty, datadog, cloudwatch (SNS), alertmanager (Prometheus),
zenduty and a generic JSON schema. Recovery/OK notifications are dropped.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import Any

from iar_common.models import AlertContext, NormalizedAlert, Severity, context_from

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


URL_RE = re.compile(r"https?://[^\s\"'<>)]+")


def _urls(text: Any) -> list[str]:
    return URL_RE.findall(str(text or ""))


def _str_map(d: dict | None) -> dict[str, str]:
    return {str(k): str(v) for k, v in (d or {}).items() if isinstance(v, (str, int, float, bool))}


def _with_links(ctx: AlertContext, *texts: Any) -> AlertContext:
    """Pick up runbook/dashboard links written into free text when no field carried them."""
    urls = [u for t in texts for u in _urls(t)]
    if not urls:
        return ctx
    upd: dict[str, Any] = {"links": list(dict.fromkeys([*ctx.links, *urls]))}
    if not ctx.runbook_url:
        upd["runbook_url"] = next((u for u in urls if "runbook" in u.lower() or "playbook" in u.lower()), None)
    if not ctx.dashboard_url:
        upd["dashboard_url"] = next((u for u in urls if any(w in u.lower() for w in ("dashboard", "grafana", "/d/"))), None)
    return ctx.model_copy(update={k: v for k, v in upd.items() if v})


def normalize_pagerduty(p: dict) -> list[NormalizedAlert]:
    ev = p.get("event", p)
    data = ev.get("data", ev)
    if ev.get("event_type", "").endswith(("resolved", "acknowledged")):
        return []
    service = (data.get("service") or {}).get("summary") or data.get("service_name") or "unknown"
    title = data.get("title") or data.get("summary") or "PagerDuty incident"
    sev = (data.get("priority") or {}).get("summary") if isinstance(data.get("priority"), dict) else data.get("priority")
    sev = sev or data.get("urgency")
    details = data.get("custom_details") or (data.get("body") or {}).get("details") or {}
    if isinstance(details, str):
        details = {"details": details}
    teams = [t.get("summary") for t in data.get("teams") or [] if isinstance(t, dict) and t.get("summary")]
    meta = {"html_url": data.get("html_url"), "team": teams[0] if teams else None,
            "links": data.get("links") or []}
    ctx = _with_links(context_from(details, meta, extra_keys=("incident_number", "conference_bridge")), data.get("description"))
    labels = _str_map({"urgency": data.get("urgency"), "escalation_policy": (data.get("escalation_policy") or {}).get("summary"),
                       "team": teams[0] if teams else None} | _str_map({k: v for k, v in details.items()
                                                                     if k in ("region", "cluster", "namespace", "tier")}))
    return [NormalizedAlert(source="pagerduty", source_alert_id=data.get("id"), service=service, condition=slug(title),
                            title=title, description=data.get("description", ""), severity=to_severity(sev),
                            environment=str(details.get("env") or details.get("environment") or "prod"),
                            labels={k: v for k, v in labels.items() if v not in ("None", "")},
                            annotations=_str_map(details), context=ctx,
                            fired_at=parse_time(ev.get("occurred_at") or data.get("created_at")), raw=p)]


def normalize_datadog(p: dict) -> list[NormalizedAlert]:
    if str(p.get("alert_transition", p.get("transition", ""))).lower() in ("recovered", "ok"):
        return []
    tags = _tags_to_dict(p.get("tags"))
    service = tags.get("service") or p.get("service") or "unknown"
    title = re.sub(r"^\[(Triggered|Warn|Alert)[^\]]*\]\s*", "", p.get("title", "Datadog monitor"))
    sev = p.get("priority") or ("critical" if p.get("alert_type") == "error" else p.get("alert_type"))
    body = p.get("body", p.get("text", ""))
    ctx = context_from(p.get("context"), p, tags, extra_keys=("alert_metric", "alert_scope", "alert_status", "org"))
    if not ctx.value and p.get("alert_status"):
        ctx = ctx.model_copy(update={"value": str(p["alert_status"])})
    ctx = _with_links(ctx, body)
    return [NormalizedAlert(source="datadog", source_alert_id=str(p.get("alert_id") or p.get("id") or ""), service=service,
                            condition=slug(p.get("monitor_name") or p.get("alert_metric") or title), title=title,
                            description=body.split("\n\n")[0] if body else "", severity=to_severity(sev),
                            environment=tags.get("env", "prod"), labels=tags, context=ctx,
                            annotations=_str_map({k: p[k] for k in ("alert_metric", "alert_scope", "alert_status", "event_msg") if k in p}),
                            fired_at=parse_time(p.get("date") or p.get("last_updated")), raw=p)]


def normalize_cloudwatch(p: dict) -> list[NormalizedAlert]:
    msg = p.get("Message", p)
    if isinstance(msg, str):
        msg = json.loads(msg)
    if msg.get("NewStateValue") != "ALARM":
        return []
    dims = {d.get("name") or d.get("Name"): d.get("value") or d.get("Value") for d in (msg.get("Trigger", {}).get("Dimensions") or [])}
    service = dims.get("ServiceName") or dims.get("service") or dims.get("FunctionName") or dims.get("ClusterName") or "unknown"
    desc = msg.get("AlarmDescription", "")
    sev = "critical" if "critical" in msg.get("AlarmName", "").lower() else desc.split(" ")[0]
    trig = msg.get("Trigger", {}) or {}
    arn = str(msg.get("AlarmArn") or "")
    region = arn.split(":")[3] if arn.count(":") >= 5 else msg.get("Region")
    reason_data = msg.get("NewStateReasonData") or {}
    if isinstance(reason_data, str):
        try:
            reason_data = json.loads(reason_data)
        except ValueError:
            reason_data = {}
    points = reason_data.get("recentDatapoints") or []
    # "key: value" lines in the alarm description carry owner, runbook, tier ...
    desc_kv = dict(m.groups() for m in re.finditer(r"^\s*([A-Za-z_ ]{2,30}):\s*(.+?)\s*$", desc, re.M))
    base = {
        "region": region, "threshold": f"{trig.get('ComparisonOperator', '')} {trig.get('Threshold', '')}".strip() or None,
        "query": (f"{trig.get('Statistic', '')}({trig.get('Namespace', '')}/{trig.get('MetricName', '')}) "
                  f"over {trig.get('Period', '?')}s x {trig.get('EvaluationPeriods', '?')}") if trig.get("MetricName") else None,
        "value": str(points[-1]) if points else None,
        "metrics": {"recent_datapoints": points[-10:]} if points else None,
    }
    ctx = _with_links(context_from(msg.get("Context"), desc_kv, base, dims), desc)
    acct = {k: v for k, v in {"aws_account": msg.get("AWSAccountId"), "previous_state": msg.get("OldStateValue")}.items() if v}
    if acct:
        ctx = ctx.model_copy(update={"extra": {**ctx.extra, **acct}})
    return [NormalizedAlert(source="cloudwatch", source_alert_id=msg.get("AlarmArn"), service=service,
                            condition=slug(trig.get("MetricName") or msg.get("AlarmName", "alarm")),
                            title=msg.get("AlarmName", "CloudWatch alarm"), description=msg.get("NewStateReason", ""),
                            severity=to_severity(sev), labels={k: str(v) for k, v in dims.items()} | ({"region": region} if region else {}),
                            annotations=_str_map({"alarm_description": desc}), context=ctx,
                            fired_at=parse_time(msg.get("StateChangeTime")), raw=p)]


def normalize_alertmanager(p: dict) -> list[NormalizedAlert]:
    out = []
    common = {**(p.get("commonLabels") or {}), **(p.get("commonAnnotations") or {})}
    for a in p.get("alerts", []):
        if a.get("status") == "resolved":
            continue
        labels = {**(p.get("commonLabels") or {}), **a.get("labels", {})}
        ann = {**(p.get("commonAnnotations") or {}), **a.get("annotations", {})}
        ctx = _with_links(context_from(ann, labels, {"generator_url": a.get("generatorURL")}, common,
                                       extra_keys=("prometheus", "receiver")), ann.get("description"))
        service = labels.get("service") or labels.get("app") or labels.get("job") or labels.get("deployment") or "unknown"
        out.append(NormalizedAlert(source="alertmanager", source_alert_id=a.get("fingerprint"), service=service,
                                   condition=slug(labels.get("alertname", "alert")), title=ann.get("summary") or labels.get("alertname", "alert"),
                                   description=ann.get("description", ""), severity=to_severity(labels.get("severity")),
                                   environment=labels.get("env", "prod"), labels={k: str(v) for k, v in labels.items()},
                                   annotations=_str_map(ann), context=ctx,
                                   fired_at=parse_time(a.get("startsAt")), raw=a))
    return out


def normalize_zenduty(p: dict) -> list[NormalizedAlert]:
    if str(p.get("alert_type", "")).lower() in ("resolved", "acknowledged"):
        return []
    payload = p.get("payload", {})
    service = p.get("service") or payload.get("service") or "unknown"
    title = p.get("message") or p.get("summary") or "Zenduty alert"
    ctx = _with_links(context_from(payload, {"links": p.get("urls")}, extra_keys=("urgency",)), p.get("summary"))
    return [NormalizedAlert(source="zenduty", source_alert_id=p.get("entity_id"), service=service, condition=slug(title),
                            title=title, description=p.get("summary", ""), severity=to_severity(p.get("alert_type")),
                            environment=str(payload.get("env") or payload.get("environment") or "prod"),
                            labels=_str_map({k: payload[k] for k in ("region", "team", "cluster", "tier") if k in payload}),
                            annotations=_str_map(payload), context=ctx, raw=p)]


def normalize_generic(p: dict) -> list[NormalizedAlert]:
    return [NormalizedAlert(source=p.get("source", "generic"), source_alert_id=p.get("id"), service=p["service"],
                            condition=p.get("condition") or slug(p["title"]), title=p["title"],
                            description=p.get("description", ""), severity=to_severity(p.get("severity")),
                            environment=p.get("environment", "prod"), labels=_str_map(p.get("labels")),
                            annotations=_str_map(p.get("annotations")),
                            context=_with_links(context_from(p.get("context"), p.get("annotations"), p.get("labels")),
                                                p.get("description")),
                            fired_at=parse_time(p.get("fired_at")), raw=p)]


NORMALIZERS = {
    "pagerduty": normalize_pagerduty,
    "datadog": normalize_datadog,
    "cloudwatch": normalize_cloudwatch,
    "alertmanager": normalize_alertmanager,
    "zenduty": normalize_zenduty,
    "generic": normalize_generic,
}
