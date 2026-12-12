"""Human-approval tokens, memory retention scoring, and static checks on the deploy manifests."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from iar_common.approval import mint_approval_token, verify_approval_token
from iar_common.formatting import command_for
from iar_common.memory import MemoryStore

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ["ingestion", "orchestrator", "executor", "critic", "tools", "ticketing", "iar-chat", "actuator"]


def test_approval_token_round_trip_and_tampering():
    tok = mint_approval_token("s3cret", "act-1", "inc-1", "alice", ttl=60)
    assert verify_approval_token("s3cret", tok, "act-1", "inc-1") == "alice"
    with pytest.raises(ValueError, match="different action"):
        verify_approval_token("s3cret", tok, "act-2", "inc-1")
    with pytest.raises(ValueError, match="signature"):
        verify_approval_token("other-secret", tok, "act-1", "inc-1")
    with pytest.raises(ValueError, match="malformed"):
        verify_approval_token("s3cret", "garbage", "act-1", "inc-1")
    expired = mint_approval_token("s3cret", "act-1", "inc-1", "alice", ttl=-1)
    with pytest.raises(ValueError, match="expired"):
        verify_approval_token("s3cret", expired, "act-1", "inc-1")


def test_retention_score_decays_and_access_boosts():
    now = datetime.now(UTC)
    fresh = MemoryStore.retention_score(0.8, now, 0)
    old = MemoryStore.retention_score(0.8, now - timedelta(days=60), 0)
    used = MemoryStore.retention_score(0.8, now - timedelta(days=60), 10)
    assert fresh > used > old


def test_commands_posted_to_tickets():
    t = {"kind": "deployment", "namespace": "prod", "name": "checkout-api"}
    assert command_for({"tool": "deploy_service", "target": t, "params": {"operation": "rollback"}}) == \
        "kubectl -n prod rollout undo deployment/checkout-api"
    assert "set resources" in command_for({"tool": "modify_infra", "target": t, "params": {"memory_limit": "2Gi"}})
    assert command_for({"tool": "toggle_feature_flag", "target": t, "params": {"flag": "f", "value": False}}) == "iar-flags set f false"


def _docs(path: Path):
    return [d for d in yaml.safe_load_all(path.read_text()) if d]


def test_kustomizations_reference_existing_files():
    for k in (ROOT / "deploy/k8s").rglob("kustomization.yaml"):
        spec = yaml.safe_load(k.read_text())
        for res in spec.get("resources", []):
            assert (k.parent / res).exists(), f"{k}: missing {res}"
        for gen in spec.get("configMapGenerator", []):
            for f in gen.get("files", []):
                assert (k.parent / f.split("=")[-1]).exists()


def test_every_service_has_a_hardened_deployment():
    for svc in SERVICES:
        docs = _docs(ROOT / f"deploy/k8s/base/{svc}.yaml")
        dep = next(d for d in docs if d["kind"] == "Deployment")
        svc_obj = next(d for d in docs if d["kind"] == "Service")
        pod = dep["spec"]["template"]["spec"]
        c = pod["containers"][0]
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert c["securityContext"]["readOnlyRootFilesystem"] is True
        assert c["securityContext"]["allowPrivilegeEscalation"] is False
        assert {"startupProbe", "livenessProbe", "readinessProbe"} <= set(c)
        assert c["resources"]["requests"] and c["resources"]["limits"]["memory"]
        assert c["image"] == f"iar/{svc}:1.0.0"
        port = next(e["value"] for e in c["env"] if e["name"] == "PORT")
        assert svc_obj["spec"]["ports"][0]["port"] == int(port)


def test_demo_overlay_script_matches_scripts_demo():
    assert (ROOT / "deploy/k8s/overlays/demo/demo.py").read_text() == (ROOT / "scripts/demo.py").read_text(), \
        "run `make k8s-sync`"


def test_compose_runs_all_services_on_the_documented_ports():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    ports = {s: compose["services"][s]["environment"]["PORT"] for s in SERVICES}
    assert ports == {"ingestion": "8001", "orchestrator": "8002", "executor": "8003", "critic": "8004", "tools": "8005",
                     "ticketing": "8006", "iar-chat": "8007", "actuator": "8008"}


def test_migration_is_idempotent_sql():
    sql = (ROOT / "db/migrations/001_init.sql").read_text()
    for stmt in ("CREATE TABLE", "CREATE INDEX", "CREATE UNIQUE INDEX", "CREATE SEQUENCE"):
        assert sql.count(stmt) == sql.count(stmt + " IF NOT EXISTS"), stmt
