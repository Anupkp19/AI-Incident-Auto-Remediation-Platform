"""Live tool backends (TOOLS_BACKEND=live): Prometheus, Loki and GitHub over HTTP.

They return the same shape as the simulator (`signals` + `citations`) so agents do not
care where data comes from. Anything not configured falls back to the simulator.
The PromQL/LogQL below assume the common `service` label; adapt to your conventions.
"""

from __future__ import annotations

import re
from collections import Counter
from datetime import datetime, timedelta

import httpx

from iar_common.config import Settings

GOLDEN_SIGNALS = {
    "http_5xx_rate": 'sum(rate(http_requests_total{{service="{s}",code=~"5.."}}[5m])) / sum(rate(http_requests_total{{service="{s}"}}[5m]))',
    "p99_latency": 'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{service="{s}"}}[5m])))',
    "container_memory_working_set": 'sum(container_memory_working_set_bytes{{container="{s}"}})',
    "kube_pod_container_restarts": 'sum(increase(kube_pod_container_status_restarts_total{{container="{s}"}}[1h]))',
}


class LiveBackends:
    def __init__(self, settings: Settings):
        self.s = settings
        self.http = httpx.AsyncClient(timeout=15)

    @property
    def has_metrics(self) -> bool:
        return bool(self.s.prometheus_url)

    @property
    def has_logs(self) -> bool:
        return bool(self.s.loki_url)

    def has_code(self, service: str) -> bool:
        return bool(self.s.github_token and service in self.s.repo_map)

    async def query_metrics(self, service: str, alert_time: datetime, window_minutes: int = 60) -> dict:
        start = alert_time - timedelta(minutes=window_minutes * 2)
        anomalies, series = [], {}
        for name, q in GOLDEN_SIGNALS.items():
            resp = await self.http.get(f"{self.s.prometheus_url}/api/v1/query_range", params={
                "query": q.format(s=service), "start": start.timestamp(), "end": alert_time.timestamp(), "step": "60"})
            if resp.status_code != 200:
                continue
            result = resp.json().get("data", {}).get("result", [])
            if not result:
                continue
            values = [float(v[1]) for v in result[0]["values"] if v[1] not in ("NaN", "+Inf")]
            if len(values) < 4:
                continue
            half = len(values) // 2
            base, recent = sum(values[:half]) / half, sum(values[half:]) / (len(values) - half)
            series[name] = {"baseline": base, "recent": recent}
            if base > 0 and recent / base >= 2:
                first = next((i for i, v in enumerate(values) if v >= base * 2), half)
                anomalies.append({"metric": name, "observation": f"rose from {base:.3g} to {recent:.3g}",
                                  "severity": "high" if recent / base >= 5 else "medium",
                                  "started_minutes_before_alert": len(values) - first})
        return {"service": service, "healthy": not anomalies, "series": series, "signals": {"anomalies": anomalies},
                "summary": f"{len(anomalies)} anomalous metric(s)", "citations": [f"{self.s.prometheus_url}/graph"]}

    async def query_logs(self, service: str, alert_time: datetime, window_minutes: int = 60) -> dict:
        start = alert_time - timedelta(minutes=window_minutes)
        resp = await self.http.get(f"{self.s.loki_url}/loki/api/v1/query_range", params={
            "query": f'{{service="{service}"}} |~ "(?i)(error|exception|fatal|oomkilled)"',
            "start": int(start.timestamp() * 1e9), "end": int(alert_time.timestamp() * 1e9), "limit": 2000})
        resp.raise_for_status()
        lines: list[tuple[int, str]] = []
        for stream in resp.json().get("data", {}).get("result", []):
            lines += [(int(ts), msg) for ts, msg in stream.get("values", [])]
        norm = Counter()
        first_seen: dict[str, int] = {}
        for ts, msg in lines:
            key = re.sub(r"\b[0-9a-f-]{8,}\b|\d+", "#", msg)[:160]
            norm[key] += 1
            first_seen[key] = min(first_seen.get(key, ts), ts)
        clusters = [{"pattern": k, "count": c, "level": "ERROR",
                     "first_seen_minutes_before_alert": round((alert_time.timestamp() * 1e9 - first_seen[k]) / 6e10)}
                    for k, c in norm.most_common(5)]
        return {"service": service, "summary": f"{len(lines)} error lines", "signals": {"error_clusters": clusters},
                "citations": [f"{self.s.loki_url}/explore"]}

    async def query_code(self, service: str, alert_time: datetime) -> dict:
        repo = self.s.repo_map[service]
        resp = await self.http.get(f"https://api.github.com/repos/{repo}/commits", params={
            "since": (alert_time - timedelta(days=3)).isoformat(), "per_page": 20},
            headers={"Authorization": f"Bearer {self.s.github_token}", "Accept": "application/vnd.github+json"})
        resp.raise_for_status()
        commits = [{"commit": c["sha"][:7], "file": "", "author": (c.get("author") or {}).get("login", ""),
                    "summary": c["commit"]["message"].splitlines()[0], "url": c["html_url"]} for c in resp.json()]
        risky = [c for c in commits if re.search(r"(?i)cache|pool|timeout|retry|config|flag|refactor|remove", c["summary"])]
        return {"service": service, "commits": commits, "summary": f"{len(risky)} risky commit(s) of {len(commits)}",
                "signals": {"suspicious_changes": risky}, "citations": [c["url"] for c in risky]}
