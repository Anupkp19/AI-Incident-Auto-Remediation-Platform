"""Simulated production environment used by the demo (and by tests).

Each scenario describes what the observability stack would show for one service around
an alert: metrics anomalies, log error clusters, deployments, feature-flag changes,
recent code changes and Kubernetes state. Remediations applied by the actuator mutate
the scenario state in Redis, so post-action verification sees the service recover only
when the *right* fix was applied.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from redis.asyncio import Redis


@dataclass
class Scenario:
    service: str
    deploys: list[dict] = field(default_factory=list)
    log_clusters: list[dict] = field(default_factory=list)
    anomalies: list[dict] = field(default_factory=list)
    flag_changes: list[dict] = field(default_factory=list)
    code_changes: list[dict] = field(default_factory=list)
    pods: dict = field(default_factory=dict)
    fix: tuple[str, dict] | None = None  # (tool, params subset) that resolves it


SCENARIOS: dict[str, Scenario] = {
    "checkout-api": Scenario(
        service="checkout-api",
        deploys=[
            {"version": "v2.14.0", "previous_version": "v2.13.4", "minutes_before_alert": 18, "author": "ci-bot",
             "change_summary": "refactor price formatting; currency now read from request context"},
            {"version": "v2.13.4", "previous_version": "v2.13.3", "minutes_before_alert": 4320, "author": "ci-bot",
             "change_summary": "dependency bumps"},
        ],
        log_clusters=[
            {"pattern": "KeyError: 'currency' at checkout/pricing.py:88", "count": 842, "first_seen_minutes_before_alert": 17, "level": "ERROR"},
            {"pattern": "HTTP 500 POST /v1/checkout", "count": 790, "first_seen_minutes_before_alert": 17, "level": "ERROR"},
        ],
        anomalies=[
            {"metric": "http_5xx_rate", "observation": "rose from 0.2% to 18.4%", "severity": "high", "started_minutes_before_alert": 17},
            {"metric": "p99_latency", "observation": "rose from 640ms to 2.1s", "severity": "medium", "started_minutes_before_alert": 17},
        ],
        flag_changes=[{"flag": "checkout.new-tax-engine", "from": False, "to": True, "changed_minutes_before_alert": 4400, "owner": "payments-team"}],
        code_changes=[
            {"commit": "a1f3c9e", "file": "checkout/pricing.py", "author": "dev-ana",
             "summary": "removed default currency fallback ('USD') when X-Currency header is missing", "minutes_before_alert": 40},
        ],
        pods={"desired": 6, "ready": 6, "image": "registry.local/checkout-api:v2.14.0", "restarts_last_hour": 0},
        fix=("deploy_service", {"operation": "rollback"}),
    ),
    "payments-service": Scenario(
        service="payments-service",
        deploys=[
            {"version": "v3.2.0", "previous_version": "v3.1.7", "minutes_before_alert": 2880, "author": "ci-bot",
             "change_summary": "idempotency keys cached in memory to cut DB reads"},
        ],
        log_clusters=[
            {"pattern": "java.lang.OutOfMemoryError: Java heap space", "count": 112, "first_seen_minutes_before_alert": 50, "level": "ERROR"},
            {"pattern": "Container payments killed: OOMKilled (exit code 137)", "count": 37, "first_seen_minutes_before_alert": 45, "level": "WARN"},
        ],
        anomalies=[
            {"metric": "container_memory_working_set", "observation": "memory climbed from 610Mi to 1.95Gi (limit 2Gi) over 6h, sawtooth after each restart",
             "severity": "high", "started_minutes_before_alert": 360},
            {"metric": "kube_pod_container_restarts", "observation": "14 restarts in the last hour", "severity": "high", "started_minutes_before_alert": 60},
        ],
        code_changes=[
            {"commit": "7be21d0", "file": "src/main/java/pay/TokenCache.java", "author": "dev-raj",
             "summary": "added in-memory idempotency-key cache with no eviction policy (unbounded growth)", "minutes_before_alert": 2900},
        ],
        pods={"desired": 4, "ready": 2, "image": "registry.local/payments-service:v3.2.0", "restarts_last_hour": 14, "memory_limit": "2Gi"},
        fix=("modify_infra", {}),
    ),
    "inventory-service": Scenario(
        service="inventory-service",
        deploys=[{"version": "v5.8.1", "previous_version": "v5.8.0", "minutes_before_alert": 7200, "author": "ci-bot", "change_summary": "logging tweaks"}],
        log_clusters=[
            {"pattern": "HikariPool-1 - connection pool exhausted, request timed out after 30000ms", "count": 455, "first_seen_minutes_before_alert": 30, "level": "ERROR"},
            {"pattern": "slow query (>2s): SELECT qty FROM stock_levels WHERE sku = $1", "count": 1210, "first_seen_minutes_before_alert": 31, "level": "WARN"},
        ],
        anomalies=[
            {"metric": "p99_latency", "observation": "rose from 180ms to 4.8s", "severity": "high", "started_minutes_before_alert": 30},
            {"metric": "db_active_connections", "observation": "rose from 40 to 100 (pool max 100)", "severity": "high", "started_minutes_before_alert": 31},
        ],
        flag_changes=[{"flag": "inventory.bulk-sync-v2", "from": False, "to": True, "changed_minutes_before_alert": 32, "owner": "inventory-team"}],
        code_changes=[
            {"commit": "c93e4aa", "file": "inventory/sync/bulk_v2.py", "author": "dev-li",
             "summary": "bulk-sync-v2 issues one stock query per SKU inside the loop (N+1) behind flag inventory.bulk-sync-v2", "minutes_before_alert": 1500},
        ],
        pods={"desired": 5, "ready": 5, "image": "registry.local/inventory-service:v5.8.1", "restarts_last_hour": 0},
        fix=("toggle_feature_flag", {"flag": "inventory.bulk-sync-v2"}),
    ),
    "auth-service": Scenario(
        service="auth-service",
        deploys=[{"version": "v1.30.2", "previous_version": "v1.30.1", "minutes_before_alert": 12960, "author": "ci-bot", "change_summary": "jwt library patch"}],
        log_clusters=[
            {"pattern": "upstream connect error or disconnect/reset before headers. reset reason: connection termination",
             "count": 63, "first_seen_minutes_before_alert": 25, "level": "WARN"},
        ],
        anomalies=[{"metric": "http_502_rate", "observation": "intermittent spikes up to 3%", "severity": "low", "started_minutes_before_alert": 25}],
        pods={"desired": 3, "ready": 3, "image": "registry.local/auth-service:v1.30.2", "restarts_last_hour": 0},
        # Deliberately ambiguous for the AI: no recent deploy, flag or code change and healthy pods, so
        # triage cannot reach the confidence threshold and the incident is escalated to on-call.
        # The real cause sits outside the AI's tools: the node running one auth-service pod has a full
        # conntrack table and drops upstream connections. The on-call engineer finds it on the node
        # dashboards and fixes it with a rolling restart, which reschedules the pods onto healthy nodes.
        fix=("modify_infra", {"operation": "rolling_restart"}),
    ),
}


def _ts(alert_time: datetime, minutes_before: float) -> str:
    return (alert_time - timedelta(minutes=minutes_before)).isoformat()


class Simulator:
    def __init__(self, redis: Redis):
        self.redis = redis

    async def remediated(self, service: str) -> dict | None:
        raw = await self.redis.get(f"sim:remediated:{service}")
        return json.loads(raw) if raw else None

    async def apply(self, tool: str, target: dict, params: dict) -> dict[str, Any]:
        service = target.get("name", "")
        sc = SCENARIOS.get(service)
        if tool == "toggle_feature_flag":
            flag = params.get("flag") or target.get("name")
            sc = next((s for s in SCENARIOS.values() if any(f["flag"] == flag for f in s.flag_changes)), sc)
            service = sc.service if sc else service
        fixes = bool(sc and sc.fix and sc.fix[0] == tool and all(params.get(k) == v for k, v in sc.fix[1].items()))
        if fixes:
            await self.redis.set(f"sim:remediated:{service}", json.dumps({"tool": tool, "params": params,
                                 "at": datetime.now(UTC).isoformat()}))
        return {"applied": True, "service": service, "resolves_simulated_issue": fixes}

    async def reset(self) -> None:
        async for key in self.redis.scan_iter(match="sim:remediated:*"):
            await self.redis.delete(key)

    # ------------------------------------------------------------- read tools
    async def query_metrics(self, service: str, alert_time: datetime, window_minutes: int = 60) -> dict:
        sc = SCENARIOS.get(service)
        fixed = await self.remediated(service)
        if fixed or not sc:
            return {"service": service, "healthy": True, "summary": "all golden signals within baseline",
                    "series": {}, "signals": {"anomalies": []},
                    "citations": [f"grafana://d/golden-signals?var-service={service}"]}
        return {
            "service": service, "healthy": False, "window_minutes": window_minutes,
            "summary": f"{len(sc.anomalies)} anomalous metric(s) for {service}",
            "series": {a["metric"]: {"started_at": _ts(alert_time, a["started_minutes_before_alert"])} for a in sc.anomalies},
            "signals": {"anomalies": sc.anomalies},
            "citations": [f"grafana://d/golden-signals?var-service={service}"],
        }

    async def query_logs(self, service: str, alert_time: datetime, window_minutes: int = 60) -> dict:
        sc = SCENARIOS.get(service)
        if await self.remediated(service) or not sc:
            return {"service": service, "summary": "no error clusters", "signals": {"error_clusters": []}, "citations": []}
        clusters = [c for c in sc.log_clusters if c["first_seen_minutes_before_alert"] <= max(window_minutes, 60)]
        return {
            "service": service, "summary": f"{sum(c['count'] for c in clusters)} error lines in {len(clusters)} cluster(s)",
            "samples": [{"ts": _ts(alert_time, c["first_seen_minutes_before_alert"] - 1), "level": c["level"], "message": c["pattern"]} for c in clusters],
            "signals": {"error_clusters": clusters},
            "citations": [f"loki://explore?query={{service=\"{service}\"}}|=\"error\""],
        }

    async def query_deployment_history(self, service: str, alert_time: datetime) -> dict:
        sc = SCENARIOS.get(service)
        deploys = sc.deploys if sc else []
        return {
            "service": service,
            "deployments": [{**d, "deployed_at": _ts(alert_time, d["minutes_before_alert"])} for d in deploys],
            "signals": {"recent_deploys": [d for d in deploys if d["minutes_before_alert"] <= 10080]},
            "citations": [f"argocd://applications/{service}/history"],
        }

    async def query_feature_flags(self, service: str, alert_time: datetime) -> dict:
        sc = SCENARIOS.get(service)
        changes = sc.flag_changes if sc else []
        fixed = await self.remediated(service)
        current = {c["flag"]: (c["from"] if fixed and fixed.get("tool") == "toggle_feature_flag" else c["to"]) for c in changes}
        return {
            "service": service, "current_values": current,
            "changes": [{**c, "changed_at": _ts(alert_time, c["changed_minutes_before_alert"])} for c in changes],
            "signals": {"recent_changes": changes},
            "citations": [f"flags://audit?service={service}"],
        }

    async def query_code(self, service: str, alert_time: datetime) -> dict:
        sc = SCENARIOS.get(service)
        changes = sc.code_changes if sc else []
        return {
            "service": service, "summary": f"{len(changes)} suspicious change(s) in recent commits",
            "commits": changes,
            "signals": {"suspicious_changes": [{**c, "url": f"https://git.local/{service}/commit/{c['commit']}"} for c in changes]},
            "citations": [f"https://git.local/{service}/commit/{c['commit']}" for c in changes],
        }

    async def get_k8s_resources(self, service: str, alert_time: datetime) -> dict:
        sc = SCENARIOS.get(service)
        pods = dict(sc.pods) if sc else {"desired": 0, "ready": 0}
        if await self.remediated(service):
            pods.update({"ready": pods.get("desired", 0), "restarts_last_hour": 0})
        return {"service": service, "deployment": {"namespace": "prod", "name": service, **pods},
                "signals": {"pods": [pods]}, "citations": [f"k8s://prod/deployments/{service}"]}
