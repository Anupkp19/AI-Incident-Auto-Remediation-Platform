#!/usr/bin/env python3
"""End-to-end demo of the AI Incident Auto-Remediation Platform.

Runs against a live stack (docker compose or kubernetes port-forwards):

  1. fires four production alerts from four different vendors, then re-fires one of them
     as an alert storm that Redis dedup folds into a single incident
  2. watches dedup/correlation, triage (LangGraph fan-out), the critic loop and escalation
  3. prints each incident's root cause, evidence, confidence and the LLM provider path
     (shows the switch to another provider when a vendor returns 403)
  4. talks to an incident through IAR Chat, approves the proposed fixes (human in the loop),
     watches the actuator apply and verify them
  5. lets the paged on-call engineer finish any incident the AI escalated: they find the
     cause, propose a fix, approve it, and the actuator applies and verifies it
  6. shows the outcome, a postmortem and the ticket history

Only the standard library and httpx are used. Service URLs come from the environment.
"""

from __future__ import annotations

import os
import sys
import time
from datetime import UTC, datetime
from typing import Any

import httpx

URL = {
    "ingestion": os.getenv("INGESTION_URL", "http://localhost:8001"),
    "orchestrator": os.getenv("ORCHESTRATOR_URL", "http://localhost:8002"),
    "executor": os.getenv("EXECUTOR_URL", "http://executor:8003" if os.getenv("ORCHESTRATOR_URL") else "http://localhost:8003"),
    "tools": os.getenv("TOOLS_URL", "http://localhost:8005"),
    "ticketing": os.getenv("TICKETING_URL", "http://localhost:8006"),
    "chat": os.getenv("IAR_CHAT_URL", "http://localhost:8007"),
}
TIMEOUT = float(os.getenv("DEMO_TIMEOUT_SECONDS", "240"))
APPROVER = os.getenv("DEMO_APPROVER", "oncall@example.com")
STORM_REPEATS = int(os.getenv("DEMO_STORM_REPEATS", "5"))

BOLD, DIM, GREEN, YELLOW, RED, CYAN, RESET = ("\033[1m", "\033[2m", "\033[32m", "\033[33m", "\033[31m", "\033[36m", "\033[0m") \
    if sys.stdout.isatty() or os.getenv("FORCE_COLOR") else ("",) * 7

http = httpx.Client(timeout=60.0)


def now() -> str:
    return datetime.now(UTC).isoformat()


# What the paged on-call engineer finds outside the AI's tools, and the fix they apply.
ON_CALL_FIXES: dict[str, tuple[str, str, dict[str, Any]]] = {
    "auth-service": (
        "the node running one auth-service pod has a full conntrack table and drops upstream connections; "
        "a rolling restart moves the pods to healthy nodes",
        "modify_infra", {"operation": "rolling_restart"}),
}


def h1(text: str) -> None:
    print(f"\n{BOLD}{CYAN}== {text} {'=' * max(0, 70 - len(text))}{RESET}")


def call(method: str, svc: str, path: str, **kw) -> Any:
    r = http.request(method, URL[svc] + path, **kw)
    r.raise_for_status()
    return r.json()


def alerts() -> list[tuple[str, str, dict]]:
    """(label, source, payload) - one alert per vendor format."""
    return [
        ("checkout-api 5xx spike (PagerDuty)", "pagerduty", {
            "event": {"event_type": "incident.triggered", "occurred_at": now(), "data": {
                "id": "PD-Q1W2E3", "title": "checkout-api HTTP 5xx error rate above 5%",
                "service": {"summary": "checkout-api"}, "priority": {"summary": "P1"},
                "description": "Error rate 18% over 5m on POST /v1/checkout"}}}),
        ("payments-service OOMKilled (Datadog)", "datadog", {
            "alert_id": "DD-88231", "title": "[Triggered] payments-service pods OOMKilled", "alert_type": "error",
            "monitor_name": "payments-service container memory", "priority": "P2", "date": int(time.time() * 1000),
            "tags": "service:payments-service,env:prod,team:payments", "body": "3 restarts in 10m, memory at 100% of limit"}),
        ("inventory-service DB pool exhausted (Alertmanager)", "alertmanager", {
            "alerts": [{"status": "firing", "fingerprint": "am-7f3a", "startsAt": now(),
                        "labels": {"alertname": "HikariPoolExhausted", "service": "inventory-service", "severity": "critical", "env": "prod"},
                        "annotations": {"summary": "inventory-service connection pool exhausted",
                                        "description": "p99 latency 4.2s, pending connections 64"}}]}),
        ("auth-service intermittent 502 (CloudWatch)", "cloudwatch", {
            "Type": "Notification", "Message": {
                "AlarmName": "auth-service-ALB-5xx", "NewStateValue": "ALARM", "StateChangeTime": now(),
                "AlarmDescription": "warning ALB 502s on auth-service", "NewStateReason": "Threshold crossed: 7 datapoints > 10",
                "AlarmArn": "arn:aws:cloudwatch:eu-west-1:123456789012:alarm:auth-service-ALB-5xx",
                "Trigger": {"MetricName": "HTTPCode_Target_5XX_Count", "Dimensions": [{"name": "ServiceName", "value": "auth-service"}]}}}),
    ]


def wait_for(predicate, what: str, timeout: float = TIMEOUT, every: float = 2.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(every)
    raise TimeoutError(f"timed out waiting for {what}")


def show_incident(inc: dict) -> None:
    rep = inc.get("triage_report") or {}
    colour = {"AWAITING_APPROVAL": GREEN, "RESOLVED": GREEN, "ESCALATED": YELLOW}.get(inc["status"], RESET)
    print(f"\n{BOLD}{inc['ticket_key']}  {inc['service']}  [{inc['severity']}]{RESET}  status={colour}{inc['status']}{RESET}"
          f"  alerts={inc['alert_count']}  confidence={inc.get('confidence')}")
    print(f"  root cause : {rep.get('root_cause', '-')}")
    for ev in (rep.get("supporting_evidence") or [])[:4]:
        print(f"  {DIM}evidence   : [{ev.get('source')}] {ev.get('claim', '')[:110]}{RESET}")
    for a in rep.get("recommended_actions") or []:
        print(f"  action     : {a['tool']} {a.get('params', {})} risk={a.get('risk')}")
    crit = inc.get("critic_report") or {}
    if crit:
        print(f"  critic     : {crit.get('route')} after {crit.get('iterations')} round(s) - {crit.get('reason')}")
        for line in crit.get("trace", []):
            print(f"  {DIM}             {line}{RESET}")
    print(f"  LLM path   : {' -> '.join(inc.get('llm_providers') or []) or '-'}")
    for ev in inc.get("timeline", []):
        if ev["kind"] == "triage_completed":
            for att in (ev["data"].get("llm_fallbacks") or [])[:4]:
                print(f"  {YELLOW}fallback   : {att}{RESET}")
            break


def main() -> int:
    h1("0. Health")
    for name, base in URL.items():
        try:
            http.get(base + "/readyz").raise_for_status()
            print(f"  {GREEN}ok{RESET}  {name:12s} {base}")
        except Exception as exc:  # noqa: BLE001
            if name == "executor":
                continue
            print(f"  {RED}down{RESET} {name:12s} {base}: {exc}")
            return 1
    print("  reset simulated estate:", call("POST", "tools", "/simulator/reset"))
    try:
        status = call("GET", "executor", "/llm/status")
        chain = [f"{p['provider']}({p['model']})" + (f" [simulated {p['simulated_status']}]" if p.get("simulated_status") else "")
                 for p in status.get("chain", [])]
        print(f"  LLM chain  : {' -> '.join(chain)}")
    except Exception:  # noqa: BLE001
        pass

    h1("1. Fire alerts from four monitoring vendors (+ an alert storm)")
    fired: dict[str, str] = {}
    for label, source, payload in alerts():
        res = call("POST", "ingestion", f"/v1/alerts/{source}", json=payload)["results"][0]
        fired[res["service"]] = res["alert_id"]
        print(f"  {label:52s} -> {res['status']}  severity={res['severity']}  fp={res['fingerprint'][:10]}")
    # cascading failure: the checkout-api monitor keeps re-firing; Redis dedup on
    # hash(env + service + condition) folds the storm into the first alert's incident
    label, source, payload = alerts()[0]
    for _ in range(STORM_REPEATS):
        dup = call("POST", "ingestion", f"/v1/alerts/{source}", json=payload)["results"][0]
    print(f"  {f'checkout-api page re-fired x{STORM_REPEATS} (alert storm)':52s} -> {dup['status']}"
          f" (dedup_of={str(dup['dedup_of'])[:8]}, count={dup.get('dedup_count')}, window={dup.get('dedup_window_seconds')}s)")
    window = call("GET", "ingestion", f"/v1/dedup/{dup['fingerprint']}")
    print(f"  {DIM}redis dedup:{dup['fingerprint'][:10]}... first={window['first_alert_id'][:8]}"
          f" count={window['count']} closes_in={window['expires_in']}s{RESET}")

    h1("2. Correlate, triage (LangGraph fan-out) and critic loop")
    services = list(fired)

    def incidents_by_service() -> dict[str, dict] | None:
        rows = call("GET", "orchestrator", "/incidents?limit=100")
        latest: dict[str, dict] = {}
        for r in rows:  # newest first
            latest.setdefault(r["service"], r)
        if all(s in latest and latest[s]["status"] in ("AWAITING_APPROVAL", "ESCALATED", "RESOLVED") for s in services):
            return latest
        pending = {s: latest.get(s, {}).get("status", "-") for s in services}
        print(f"  {DIM}waiting: {pending}{RESET}")
        return None

    latest = wait_for(incidents_by_service, "triage of all incidents", every=3.0)
    full = {s: call("GET", "orchestrator", f"/incidents/{latest[s]['id']}") for s in services}
    for s in services:
        show_incident(full[s])

    h1("3. IAR Chat with the on-call engineer")
    co = full["checkout-api"]
    sess = call("POST", "chat", "/sessions", json={"incident_id": co["id"], "user": APPROVER})
    for q in ("what changed in deployments recently?", "show me the error logs", "what is the root cause and what should we do?"):
        ans = call("POST", "chat", f"/sessions/{sess['session_id']}/messages", json={"message": q})
        print(f"  {BOLD}you{RESET}: {q}\n  {BOLD}iar{RESET}: {ans['answer'][:400].replace(chr(10), chr(10) + '       ')}")

    h1("4. Human approval -> actuator -> verification")
    for s in services:
        inc = full[s]
        pending = [a for a in inc.get("actions", []) if a["status"] == "pending"]
        if inc["status"] != "AWAITING_APPROVAL" or not pending:
            print(f"  {inc['ticket_key']} {s}: nothing to approve ({inc['status']}) - on-call was paged")
            continue
        a = pending[0]
        res = call("POST", "chat", f"/incidents/{inc['id']}/actions/{a['id']}/approve", json={"approved_by": APPROVER})
        verdict = f"{GREEN}verified healthy{RESET}" if res.get("verified") else f"{YELLOW}not verified{RESET}"
        print(f"  {inc['ticket_key']} {s}: {a['tool']} {a.get('params')} -> {res.get('outcome')}, {verdict}"
              f" ({res.get('verification', {}).get('summary', '')})")

    h1("5. On-call finishes what the AI escalated")
    escalated = [s for s in services if call("GET", "orchestrator", f"/incidents/{latest[s]['id']}")["status"] == "ESCALATED"]
    if not escalated:
        print("  nothing was escalated this run")
    for s in escalated:
        inc = call("GET", "orchestrator", f"/incidents/{latest[s]['id']}")
        why = next((e["data"].get("reason") for e in reversed(inc.get("timeline", []))
                    if e["kind"] in ("escalated", "critic_completed") and (e.get("data") or {}).get("reason")), None)
        print(f"  {inc['ticket_key']} {s}: paged on-call because {why or 'the AI could not reach a confident root cause'}")
        sess = call("POST", "chat", "/sessions", json={"incident_id": inc["id"], "user": APPROVER})
        q = "what do we know so far, and what did you rule out?"
        ans = call("POST", "chat", f"/sessions/{sess['session_id']}/messages", json={"message": q})
        print(f"  {BOLD}on-call{RESET}: {q}\n  {BOLD}iar{RESET}: {ans['answer'][:300].replace(chr(10), chr(10) + '       ')}")
        fix = ON_CALL_FIXES.get(s)
        if not fix:
            print(f"  {YELLOW}no scripted on-call fix for {s}; it stays with on-call{RESET}")
            continue
        finding, tool, params = fix
        print(f"  {BOLD}on-call finds{RESET}: {finding}")
        action = call("POST", "chat", f"/incidents/{inc['id']}/actions", json={
            "tool": tool, "target": {"kind": "deployment", "namespace": inc.get("environment") or "prod", "name": s},
            "params": params, "rationale": finding, "risk": "low", "reversible": True, "proposed_by": APPROVER})
        res = call("POST", "chat", f"/incidents/{inc['id']}/actions/{action['id']}/approve", json={"approved_by": APPROVER})
        verdict = f"{GREEN}verified healthy{RESET}" if res.get("verified") else f"{YELLOW}not verified{RESET}"
        print(f"  {inc['ticket_key']} {s}: {tool} {params} -> {res.get('outcome')}, {verdict}"
              f" ({res.get('verification', {}).get('summary', '')})")

    h1("6. Outcome, postmortem and ticket correspondence")
    outcome = {}
    for s in services:
        inc = call("GET", "orchestrator", f"/incidents/{latest[s]['id']}")
        outcome[s] = inc["status"]
        via = " (escalated, finished by on-call)" if s in escalated and inc["status"] == "RESOLVED" else ""
        print(f"  {inc['ticket_key']} {s:18s} -> {inc['status']}{via}")
    done = sum(st == "RESOLVED" for st in outcome.values())
    print(f"  {GREEN if done == len(services) else YELLOW}{done} of {len(services)} incidents resolved{RESET}")
    pm = call("POST", "chat", f"/incidents/{co['id']}/postmortem")
    print(f"\n{DIM}{pm['markdown'][:900]}{RESET}")
    for key in [full[s]["ticket_key"] for s in ("checkout-api", "payments-service", "auth-service") if s in full]:
        ticket = call("GET", "ticketing", f"/tickets/{key}")
        print(f"\n  {key} ({ticket['status']}) has {len(ticket['comments'])} comments:")
        for c in ticket["comments"]:
            print(f"   - [{c['kind']}] {c['author']}: {c['body'].splitlines()[0][:100]}")
    stats = call("GET", "orchestrator", "/stats")
    print(f"\n  stats: {stats}")
    print(f"\n{BOLD}{GREEN}Demo complete.{RESET} Dashboard: http://localhost:8002/  API docs: http://localhost:8001/docs")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (httpx.HTTPError, TimeoutError) as exc:
        print(f"{RED}demo failed: {exc}{RESET}")
        sys.exit(1)
