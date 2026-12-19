"""Ticket comment formatting: crisp and short, with clear actions."""

from __future__ import annotations

from typing import Any


def action_line(a: dict[str, Any]) -> str:
    t = a.get("target", {})
    params = ", ".join(f"{k}={v}" for k, v in (a.get("params") or {}).items())
    return f"{a['tool']} {t.get('kind', '')}/{t.get('namespace', '')}/{t.get('name', '')} ({params}) risk={a.get('risk')} reversible={a.get('reversible')}"


def report_comment(report: dict[str, Any], provider_path: list[str], header: str = "AI triage") -> str:
    lines = [
        f"{header}: {report.get('summary', '')}",
        f"Root cause: {report.get('root_cause')} (confidence {report.get('confidence')})",
        "Evidence:",
        *[f"  - [{e.get('source')}] {e.get('claim')}" for e in report.get("supporting_evidence", [])[:6]],
    ]
    if report.get("runbook_refs"):
        lines.append("Runbooks: " + ", ".join(report["runbook_refs"]))
    if report.get("recommended_actions"):
        lines.append("Recommended (needs approval, nothing executed):")
        lines += [f"  - {action_line(a)}" for a in report["recommended_actions"]]
    if report.get("open_questions"):
        lines.append("Open questions: " + "; ".join(report["open_questions"]))
    if provider_path:
        lines.append("LLM path: " + " > ".join(provider_path))
    return "\n".join(lines)


def command_for(a: dict[str, Any]) -> str:
    """Human-runnable equivalent of a proposed action (posted as a separate ticket comment)."""
    t = a.get("target", {})
    ns, name = t.get("namespace", "prod"), t.get("name", "")
    p = a.get("params") or {}
    op = p.get("operation", "")
    if a["tool"] == "deploy_service":
        if op == "rollback":
            return (f"kubectl -n {ns} rollout undo deployment/{name}" + (f"  # back to {p['to_version']}" if p.get("to_version") else ""))
        return f"kubectl -n {ns} set image deployment/{name} {name}={p.get('image', '<image:tag>')}"
    if a["tool"] == "modify_infra":
        cmds = []
        if p.get("memory_limit"):
            cmds.append(f"kubectl -n {ns} set resources deployment/{name} --limits=memory={p['memory_limit']}")
        if p.get("replicas"):
            cmds.append(f"kubectl -n {ns} scale deployment/{name} --replicas={p['replicas']}")
        cmds.append(f"kubectl -n {ns} rollout restart deployment/{name}")
        return " && ".join(cmds)
    if a["tool"] == "toggle_feature_flag":
        return f"iar-flags set {p.get('flag', name)} {str(p.get('value')).lower()}"
    if a["tool"] == "update_database":
        return f"# pre-approved database operation '{p.get('operation', '<operation>')}' (actuator allow-list only)"
    return "# no-op"


def context_lines(ctx: dict[str, Any] | None) -> list[str]:
    """Human-readable summary of an alert/incident context for tickets and pages."""
    c = ctx or {}
    out = []
    where = ", ".join(f"{k} {c[k]}" for k in ("region", "cluster", "namespace") if c.get(k))
    if where:
        out.append(f"Where: {where}")
    who = ", ".join(x for x in (c.get("team") and f"team {c['team']}", c.get("owner") and f"owner {c['owner']}",
                                c.get("tier")) if x)
    if who:
        out.append(f"Owner: {who}")
    if c.get("customer_impact"):
        out.append(f"Impact: {c['customer_impact']}")
    if c.get("affected_endpoints"):
        out.append("Endpoints: " + ", ".join(c["affected_endpoints"][:5]))
    if c.get("value") or c.get("threshold"):
        out.append(f"Fired at: {c.get('value', '?')} (threshold {c.get('threshold', '?')})")
    if c.get("metrics"):
        out.append("Metrics: " + ", ".join(f"{k}={v}" for k, v in list(c["metrics"].items())[:8]))
    d = c.get("recent_deploy") or {}
    if d:
        out.append(f"Last deploy (per alert): {d.get('version', '?')} at {d.get('deployed_at', '?')} {d.get('change', '')}".rstrip())
    if c.get("log_excerpt"):
        out.append("Log excerpt:")
        out.extend(f"  {line}" for line in c["log_excerpt"][-5:])
    for label, key in (("Runbook", "runbook_url"), ("Dashboard", "dashboard_url"), ("Source", "source_url")):
        if c.get(key):
            out.append(f"{label}: {c[key]}")
    return out
