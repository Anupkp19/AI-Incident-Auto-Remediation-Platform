"""Rich alert payloads: normalizers keep the context, it stays bounded, and it reaches
the incident record, tickets and prompts without blowing the token budget."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from ingestion.normalizers import NORMALIZERS

from iar_common.formatting import context_lines
from iar_common.llm.budget import estimate_tokens
from iar_common.models import CONTEXT_LIST_LIMIT, AlertContext, alert_prompt_view, context_from

SAMPLES = Path(__file__).resolve().parents[1] / "scripts" / "samples"


def sample(source: str):
    return NORMALIZERS[source](json.loads((SAMPLES / f"{source}.json").read_text()))[0]


@pytest.mark.parametrize("source", sorted(NORMALIZERS))
def test_every_sample_carries_rich_context(source):
    ctx = sample(source).context
    assert ctx.region == "eu-west-1"
    assert ctx.team and ctx.runbook_url and ctx.runbook_url.startswith("https://runbooks.")
    assert ctx.metrics, "metrics snapshot kept"
    assert ctx.log_excerpt, "log excerpt kept"
    assert ctx.query and ctx.value


def test_vendor_specific_fields_land_in_the_right_slots():
    pd = sample("pagerduty").context
    assert pd.recent_deploy["version"] == "v2.14.0" and pd.source_url.endswith("/PD-Q1W2E3")
    assert "POST /v1/checkout" in pd.affected_endpoints
    dd = sample("datadog")
    assert dd.context.host.startswith("ip-10-0-7-21") and dd.context.dashboard_url.startswith("https://app.datadoghq.com")
    assert dd.description == "3 restarts in 10m, memory at 100% of limit"  # first paragraph only
    assert dd.context.extra["alert_scope"].startswith("pod_name:")
    cw = sample("cloudwatch").context
    assert cw.threshold == "GreaterThanThreshold 10.0" and cw.value == "13.0"  # newest datapoint
    assert cw.owner == "identity-oncall"  # parsed from "Owner: ..." in the alarm description
    assert cw.extra["aws_account"] == "123456789012"
    am = sample("alertmanager")
    assert am.context.metrics["hikari_pending"] == 64  # JSON string annotation parsed
    assert am.context.recent_deploy["version"] == "v5.8.1"
    assert len(am.context.log_excerpt) == 3  # newline-separated annotation split into lines
    assert am.context.cluster == "prod-eu-1"  # from commonLabels
    assert am.annotations["runbook_url"].endswith("/db-pool")


def test_context_is_bounded():
    huge = context_from({"log_excerpt": [f"line {i} " + "x" * 5000 for i in range(10_000)],
                         "metrics": {f"m{i}": i for i in range(1000)}, "team": "t" * 10_000})
    assert len(huge.log_excerpt) == CONTEXT_LIST_LIMIT
    assert all(len(line) <= 500 for line in huge.log_excerpt)
    assert len(huge.metrics) == 30 and len(huge.team) == 500


def test_prompt_view_keeps_large_payloads_inside_the_token_budget():
    alert = sample("pagerduty").model_dump(mode="json")
    alert["description"] = "x" * 50_000
    alert["context"]["log_excerpt"] = [f"ERROR {i} " + "y" * 400 for i in range(20)]
    view = alert_prompt_view(alert)
    assert len(view["context"]["log_excerpt"]) == 8 and len(view["description"]) <= 1000
    assert "raw" not in view and estimate_tokens(json.dumps(view)) < 3000


def test_odd_vendor_types_do_not_break_normalization():
    ctx = context_from({"metrics": "not-json", "recent_deploy": 42, "team": "payments", "links": [{"href": "https://a"}, "https://b"]})
    assert ctx.team == "payments" and ctx.links == ["https://a", "https://b"] and ctx.recent_deploy is None


def test_incident_context_merges_newer_alerts():
    first = AlertContext(team="checkout", metrics={"error_rate": 0.18}, log_excerpt=["a", "b"])
    newer = AlertContext(metrics={"error_rate": 0.31, "rps": 900}, log_excerpt=["b", "c"], value="0.31")
    merged = first.merged_with(newer)
    assert merged.team == "checkout" and merged.value == "0.31"
    assert merged.metrics == {"error_rate": 0.31, "rps": 900} and merged.log_excerpt == ["a", "b", "c"]


def test_ticket_text_shows_owner_impact_and_links():
    lines = context_lines(sample("pagerduty").context.model_dump(exclude_defaults=True))
    text = "\n".join(lines)
    assert "team checkout" in text and "Impact: About 1 in 5 checkouts fail" in text
    assert "Runbook: https://runbooks.acme.internal/checkout-api/high-5xx" in text
    assert "Last deploy (per alert): v2.14.0" in text


@pytest.fixture
def ingestion_client(monkeypatch):
    from ingestion import main

    monkeypatch.setattr(main.settings, "max_alert_body_bytes", 4096)
    monkeypatch.setattr(main.settings, "max_alerts_per_request", 2)
    return TestClient(main.app)  # no lifespan: the limit is checked before Postgres/Redis are touched


def test_oversized_body_is_rejected_with_413(ingestion_client):
    big = {"service": "x", "title": "t", "description": "z" * 10_000}
    r = ingestion_client.post("/v1/alerts/generic", json=big)
    assert r.status_code == 413 and "limit" in r.json()["detail"]


def test_oversized_chunked_body_is_rejected_with_413(ingestion_client):
    def gen():
        for _ in range(10):
            yield b"x" * 1000

    r = ingestion_client.post("/v1/alerts/generic", content=gen(), headers={"content-type": "application/json"})
    assert r.status_code == 413


def test_too_many_alerts_in_one_request_is_rejected(ingestion_client):
    body = {"alerts": [{"status": "firing", "labels": {"alertname": f"A{i}", "service": "s"}} for i in range(3)]}
    r = ingestion_client.post("/v1/alerts/alertmanager", json=body)
    assert r.status_code == 413 and "3 alerts" in r.json()["detail"]


def test_all_samples_fit_the_default_limit():
    from iar_common.config import Settings

    limit = Settings().max_alert_body_bytes
    for f in SAMPLES.glob("*.json"):
        assert f.stat().st_size < limit
