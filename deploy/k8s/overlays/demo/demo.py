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

import json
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
    """(label, source, payload) - one rich alert per vendor format, the same shapes as
    scripts/samples/*.json: labels, owner team, runbook and dashboard links, the query and
    value that fired, a metrics snapshot, the last deploy and a log excerpt."""
    return [
        ("checkout-api 5xx spike (PagerDuty)", "pagerduty", {
          "event": {
            "id": "01F9WEBHOOKEVT",
            "event_type": "incident.triggered",
            "resource_type": "incident",
            "occurred_at": now(),
            "agent": {
              "type": "service_reference",
              "summary": "Datadog integration"
            },
            "data": {
              "id": "PD-Q1W2E3",
              "type": "incident",
              "number": 48213,
              "title": "checkout-api HTTP 5xx error rate above 5%",
              "status": "triggered",
              "urgency": "high",
              "created_at": now(),
              "html_url": "https://acme.pagerduty.com/incidents/PD-Q1W2E3",
              "service": {
                "id": "PSVC01",
                "summary": "checkout-api",
                "html_url": "https://acme.pagerduty.com/service-directory/PSVC01"
              },
              "priority": {
                "summary": "P1"
              },
              "escalation_policy": {
                "summary": "Checkout primary on-call"
              },
              "teams": [
                {
                  "summary": "checkout"
                }
              ],
              "assignees": [
                {
                  "summary": "Checkout primary on-call"
                }
              ],
              "description": "Error rate 18% over 5m on POST /v1/checkout",
              "custom_details": {
                "env": "prod",
                "region": "eu-west-1",
                "cluster": "prod-eu-1",
                "namespace": "checkout",
                "tier": "tier-0",
                "owner": "checkout-oncall",
                "query": "sum(rate(http_requests_total{service=\"checkout-api\",code=~\"5..\"}[5m])) / sum(rate(http_requests_total{service=\"checkout-api\"}[5m]))",
                "threshold": "> 0.05",
                "value": "0.18",
                "affected_endpoints": [
                  "POST /v1/checkout",
                  "POST /v1/checkout/confirm"
                ],
                "customer_impact": "About 1 in 5 checkouts fail with HTTP 500; cart and browse are unaffected",
                "metrics": {
                  "error_rate": 0.18,
                  "requests_per_second": 1240,
                  "p99_latency_ms": 870,
                  "orders_per_minute": 312,
                  "orders_per_minute_baseline": 405
                },
                "recent_deploy": {
                  "version": "v2.14.0",
                  "previous_version": "v2.13.4",
                  "deployed_at": "2026-12-12T06:31:40Z",
                  "by": "ci-bot",
                  "change": "refactor price formatting; currency now read from request context"
                },
                "log_excerpt": [
                  "2026-12-12T06:49:41Z ERROR checkout.pricing KeyError: 'currency' (request_id=7f3a2c)",
                  "2026-12-12T06:49:42Z ERROR checkout.api POST /v1/checkout 500 in 41ms",
                  "2026-12-12T06:49:44Z ERROR checkout.pricing KeyError: 'currency' (request_id=9b1d0e)"
                ],
                "runbook_url": "https://runbooks.acme.internal/checkout-api/high-5xx",
                "dashboard_url": "https://grafana.acme.internal/d/checkout-golden/checkout-api?var-env=prod"
              }
            }
          }
        }),
        ("payments-service OOMKilled (Datadog)", "datadog", {
          "alert_id": "DD-88231",
          "id": "DD-88231",
          "title": "[Triggered] payments-service pods OOMKilled",
          "alert_type": "error",
          "alert_transition": "Triggered",
          "monitor_name": "payments-service container memory",
          "priority": "P2",
          "date": int(time.time() * 1000),
          "org": "acme-prod",
          "hostname": "ip-10-0-7-21.eu-west-1.compute.internal",
          "tags": "service:payments-service,env:prod,team:payments,region:eu-west-1,kube_cluster_name:prod-eu-1,kube_namespace:payments,tier:tier-0",
          "alert_metric": "kubernetes.memory.usage_pct",
          "alert_query": "max(last_5m):max:kubernetes.memory.usage_pct{service:payments-service,env:prod} by {pod_name} > 95",
          "alert_status": "Value 100.0 above threshold 95.0",
          "alert_scope": "pod_name:payments-service-6d9f7c-xk2lq",
          "snapshot": "https://p.datadoghq.com/snapshot/view/dd-snapshots-prod/org_1/payments-memory.png",
          "link": "https://app.datadoghq.com/monitors/88231",
          "body": "3 restarts in 10m, memory at 100% of limit\n\nThe JVM heap grows until the container hits its 2Gi limit and is OOMKilled. Runbook: https://runbooks.acme.internal/payments-service/oomkilled",
          "context": {
            "owner": "payments-oncall",
            "threshold": "> 95%",
            "value": "100%",
            "metrics": {
              "memory_usage_pct": 100,
              "memory_limit": "2Gi",
              "restarts_10m": 3,
              "heap_used_mb": 1980,
              "gc_pause_p99_ms": 740,
              "token_cache_entries": 4100000
            },
            "recent_deploy": {
              "version": "v3.2.0",
              "previous_version": "v3.1.7",
              "deployed_at": "2026-12-10T06:49:00Z",
              "change": "token cache for card tokenisation"
            },
            "log_excerpt": [
              "2026-12-12T06:48:57Z WARN  pay.TokenCache cache size 4.1M entries, no eviction configured",
              "2026-12-12T06:49:03Z ERROR java.lang.OutOfMemoryError: Java heap space",
              "2026-12-12T06:49:05Z INFO  kubelet container payments-service OOMKilled (exit 137)"
            ],
            "affected_endpoints": [
              "POST /v1/payments/authorize"
            ],
            "customer_impact": "Card payments retry and some time out during pod restarts",
            "dashboard_url": "https://app.datadoghq.com/dashboard/pay-jvm/payments-jvm"
          }
        }),
        ("inventory-service DB pool exhausted (Alertmanager)", "alertmanager", {
          "version": "4",
          "status": "firing",
          "receiver": "iar",
          "groupKey": "{}:{alertname=\"HikariPoolExhausted\"}",
          "externalURL": "https://alertmanager.acme.internal",
          "commonLabels": {
            "env": "prod",
            "cluster": "prod-eu-1",
            "region": "eu-west-1"
          },
          "commonAnnotations": {},
          "alerts": [
            {
              "status": "firing",
              "fingerprint": "am-7f3a",
              "startsAt": now(),
              "generatorURL": "https://prometheus.acme.internal/graph?g0.expr=hikaricp_connections_pending%7Bservice%3D%22inventory-service%22%7D+%3E+50",
              "labels": {
                "alertname": "HikariPoolExhausted",
                "service": "inventory-service",
                "severity": "critical",
                "env": "prod",
                "namespace": "inventory",
                "team": "inventory",
                "pod": "inventory-service-7c9d8b-5xq2m",
                "tier": "tier-1"
              },
              "annotations": {
                "summary": "inventory-service connection pool exhausted",
                "description": "p99 latency 4.2s, pending connections 64",
                "runbook_url": "https://runbooks.acme.internal/inventory-service/db-pool",
                "dashboard_url": "https://grafana.acme.internal/d/inventory-db/inventory-service-db",
                "query": "hikaricp_connections_pending{service=\"inventory-service\"} > 50",
                "value": "64",
                "threshold": "> 50",
                "owner": "inventory-oncall",
                "metrics": "{\"hikari_active\": 50, \"hikari_max\": 50, \"hikari_pending\": 64, \"p99_latency_s\": 4.2, \"db_cpu_pct\": 38}",
                "recent_deploy": "{\"version\": \"v5.8.1\", \"deployed_at\": \"2026-12-07T06:49:00Z\", \"change\": \"logging tweaks\"}",
                "log_excerpt": "2026-12-12T06:48:02Z WARN  HikariPool-1 - Connection is not available, request timed out after 30000ms\n2026-12-12T06:48:40Z ERROR inventory.sync bulk_v2 batch 1182 holding 48 connections\n2026-12-12T06:49:10Z WARN  HikariPool-1 - Pool stats (total=50, active=50, idle=0, waiting=64)",
                "customer_impact": "Stock checks are slow; some add-to-cart calls time out"
              }
            }
          ]
        }),
        ("auth-service intermittent 502 (CloudWatch)", "cloudwatch", {
          "Type": "Notification",
          "MessageId": "5a6b7c8d-0000-4000-8000-000000000001",
          "TopicArn": "arn:aws:sns:eu-west-1:123456789012:iar-alarms",
          "Subject": "ALARM: \"auth-service-ALB-5xx\" in EU (Ireland)",
          "Timestamp": now(),
          "Message": {
            "AlarmName": "auth-service-ALB-5xx",
            "AlarmDescription": "warning ALB 502s on auth-service\nTeam: identity\nOwner: identity-oncall\nTier: tier-1\nRunbook: https://runbooks.acme.internal/auth-service/upstream-502\nDashboard: https://grafana.acme.internal/d/auth-alb/auth-service-alb",
            "AWSAccountId": "123456789012",
            "NewStateValue": "ALARM",
            "OldStateValue": "OK",
            "NewStateReason": "Threshold crossed: 7 datapoints > 10",
            "NewStateReasonData": {
              "version": "1.0",
              "queryDate": "2026-12-12T06:49:54.000+0000",
              "statistic": "Sum",
              "period": 60,
              "threshold": 10.0,
              "recentDatapoints": [
                4.0,
                12.0,
                9.0,
                15.0,
                11.0,
                7.0,
                13.0
              ]
            },
            "StateChangeTime": now(),
            "Region": "EU (Ireland)",
            "AlarmArn": "arn:aws:cloudwatch:eu-west-1:123456789012:alarm:auth-service-ALB-5xx",
            "Trigger": {
              "MetricName": "HTTPCode_Target_5XX_Count",
              "Namespace": "AWS/ApplicationELB",
              "Statistic": "SUM",
              "Period": 60,
              "EvaluationPeriods": 7,
              "ComparisonOperator": "GreaterThanThreshold",
              "Threshold": 10.0,
              "Dimensions": [
                {
                  "name": "ServiceName",
                  "value": "auth-service"
                },
                {
                  "name": "LoadBalancer",
                  "value": "app/auth-prod/50dc6c495c0c9188"
                },
                {
                  "name": "TargetGroup",
                  "value": "targetgroup/auth-service/943f017f100becff"
                }
              ]
            },
            "Context": {
              "cluster": "prod-eu-1",
              "namespace": "identity",
              "metrics": {
                "http_502_rate_pct": 3.1,
                "target_response_time_p99_ms": 210,
                "healthy_targets": 3,
                "unhealthy_targets": 0
              },
              "recent_deploy": {
                "version": "v1.30.2",
                "deployed_at": "2026-12-03T06:49:00Z",
                "change": "jwt library patch"
              },
              "log_excerpt": [
                "2026-12-12T06:24:10Z WARN envoy upstream connect error or disconnect/reset before headers. reset reason: connection termination",
                "2026-12-12T06:31:52Z WARN envoy upstream connect error or disconnect/reset before headers. reset reason: connection termination"
              ],
              "affected_endpoints": [
                "POST /oauth/token",
                "GET /userinfo"
              ],
              "customer_impact": "About 3% of logins fail on the first try and succeed on retry"
            }
          }
        }),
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
    ctx = inc.get("context") or {}
    if ctx:
        owner = " / ".join(x for x in (ctx.get("team") and f"team {ctx['team']}", ctx.get("region"), ctx.get("cluster")) if x)
        print(f"  context    : {owner}  fired at {ctx.get('value', '?')} (threshold {ctx.get('threshold', '?')})")
        if ctx.get("customer_impact"):
            print(f"  {DIM}impact     : {ctx['customer_impact']}{RESET}")
        if ctx.get("runbook_url"):
            print(f"  {DIM}runbook    : {ctx['runbook_url']}{RESET}")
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
        size = len(json.dumps(payload))
        print(f"  {label:52s} -> {res['status']}  severity={res['severity']}  fp={res['fingerprint'][:10]}  {size:,} bytes")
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
