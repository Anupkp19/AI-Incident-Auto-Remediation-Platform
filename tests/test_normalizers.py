import json
from pathlib import Path

import pytest
from ingestion.normalizers import NORMALIZERS, to_severity

from iar_common.models import NormalizedAlert, Severity

SAMPLES = Path(__file__).resolve().parents[1] / "scripts" / "samples"


@pytest.mark.parametrize("source", sorted(NORMALIZERS))
def test_every_sample_payload_normalizes(source):
    payload = json.loads((SAMPLES / f"{source}.json").read_text())
    alerts = NORMALIZERS[source](payload)
    assert len(alerts) == 1
    a = alerts[0]
    assert isinstance(a, NormalizedAlert)
    assert a.service and a.service != "unknown"
    assert len(a.fingerprint) == 32


def test_expected_services_and_severities():
    expected = {"pagerduty": ("checkout-api", Severity.P1), "datadog": ("payments-service", Severity.P2),
                "alertmanager": ("inventory-service", Severity.P1), "cloudwatch": ("auth-service", Severity.P3)}
    for source, (service, sev) in expected.items():
        a = NORMALIZERS[source](json.loads((SAMPLES / f"{source}.json").read_text()))[0]
        assert (a.service, a.severity) == (service, sev)


def test_recoveries_are_dropped():
    assert NORMALIZERS["pagerduty"]({"event": {"event_type": "incident.resolved", "data": {}}}) == []
    assert NORMALIZERS["datadog"]({"alert_transition": "Recovered", "title": "x"}) == []
    assert NORMALIZERS["cloudwatch"]({"Message": json.dumps({"NewStateValue": "OK"})}) == []
    assert NORMALIZERS["alertmanager"]({"alerts": [{"status": "resolved", "labels": {}}]}) == []


def test_fingerprint_is_stable_across_sources_and_times():
    a = NormalizedAlert(source="datadog", service="api", condition="high-latency", title="t1", severity=Severity.P2)
    b = NormalizedAlert(source="pagerduty", service="api", condition="high-latency", title="other title", severity=Severity.P1)
    c = NormalizedAlert(source="datadog", service="api", condition="error-rate", title="t1", severity=Severity.P2)
    assert a.fingerprint == b.fingerprint != c.fingerprint
    assert a.alert_id != b.alert_id


def test_severity_mapping_defaults():
    assert to_severity("CRITICAL") == Severity.P1
    assert to_severity("warning") == Severity.P3
    assert to_severity(None) == Severity.P3
    assert to_severity("something-else", Severity.P4) == Severity.P4
