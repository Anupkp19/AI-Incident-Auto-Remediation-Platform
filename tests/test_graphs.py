"""LangGraph flows end to end with the offline provider: triage fan-out, critic loop,
escalation and the IAR Chat planner."""

from datetime import UTC, datetime

import pytest
from critic.graph import Deps as CriticDeps
from critic.graph import build_critic_graph
from executor.graph import Deps, build_triage_graph
from iar_chat.graph import ChatDeps, build_chat_graph

from iar_common.config import Settings
from iar_common.llm import Budget, LLMRouter

from .fakes import FakeMemory, FakeTools

SETTINGS = Settings(llm_providers="openai,anthropic,mock", llm_simulate_errors="openai:403,anthropic:403")


def alert(service: str, title: str, condition: str, severity: str = "P1") -> dict:
    return {"alert_id": f"a-{service}", "service": service, "title": title, "condition": condition, "severity": severity,
            "environment": "prod", "source": "test", "fired_at": datetime.now(UTC).isoformat()}


ALERTS = {
    "checkout-api": alert("checkout-api", "checkout-api HTTP 5xx error rate above 5%", "http-5xx-error-rate"),
    "payments-service": alert("payments-service", "payments-service pods OOMKilled", "container-memory", "P2"),
    "inventory-service": alert("inventory-service", "inventory-service connection pool exhausted", "hikaripoolexhausted"),
    "auth-service": alert("auth-service", "auth-service-ALB-5xx", "httpcode-target-5xx-count", "P3"),
}


@pytest.fixture
def tools():
    return FakeTools()


async def triage(service: str, tools: FakeTools) -> dict:
    router = LLMRouter(SETTINGS)
    graph = build_triage_graph(Deps(SETTINGS, router, tools, FakeMemory()))
    return await graph.ainvoke({"incident_id": f"inc-{service}", "alert": ALERTS[service]},
                               config={"configurable": {"budget": Budget.from_settings(SETTINGS)}})


async def critic(state: dict, tools: FakeTools) -> dict:
    graph = build_critic_graph(CriticDeps(SETTINGS, LLMRouter(SETTINGS), tools))
    return await graph.ainvoke({"incident_id": "x", "alert": state["alert"], "report": state["report"],
                                "findings": state.get("findings", []), "iteration": 0},
                               config={"configurable": {"budget": Budget.from_settings(SETTINGS)}})


async def test_bad_deploy_is_rolled_back_with_high_confidence(tools):
    s = await triage("checkout-api", tools)
    rep = s["report"]
    assert s["route"] == "approval"
    assert rep["confidence"] >= 0.8
    assert "v2.14.0" in rep["root_cause"]
    assert rep["recommended_actions"][0]["tool"] == "deploy_service"
    assert rep["recommended_actions"][0]["params"]["operation"] == "rollback"
    # specialists ran in parallel, each with its own tool (fan-out via Send)
    assert {"query_metrics", "query_logs", "query_deployment_history"} <= set(tools.calls)
    # the provider chain fell back past the two simulated 403s
    assert set(s["providers"]) == {"mock"}


async def test_low_confidence_goes_to_critic_and_converges(tools):
    s = await triage("payments-service", tools)
    assert s["route"] == "critic"
    assert s["report"]["confidence"] < SETTINGS.confidence_threshold
    c = await critic(s, tools)
    assert c["final_route"] == "approve"
    assert c["report"]["confidence"] >= SETTINGS.confidence_threshold
    assert "query_code" in tools.calls  # the critic asked for more evidence
    assert c["report"]["recommended_actions"][0]["tool"] == "modify_infra"


async def test_flag_change_is_reverted(tools):
    s = await triage("inventory-service", tools)
    final = s["report"] if s["route"] == "approval" else (await critic(s, tools))["report"]
    action = final["recommended_actions"][0]
    assert action["tool"] == "toggle_feature_flag"
    assert action["params"]["flag"] == "inventory.bulk-sync-v2"


async def test_undetermined_incident_is_escalated_after_max_iterations(tools):
    s = await triage("auth-service", tools)
    assert s["route"] == "critic"
    c = await critic(s, tools)
    assert c["final_route"] == "escalate"
    assert c["iteration"] == SETTINGS.critic_max_iterations
    assert any("supervisor -> escalate" in t for t in c["trace"])


async def test_budget_exhaustion_degrades_instead_of_failing(tools):
    tight = Settings(llm_providers="mock", agent_max_llm_calls=1)
    graph = build_triage_graph(Deps(tight, LLMRouter(tight), tools, FakeMemory()))
    s = await graph.ainvoke({"incident_id": "b", "alert": ALERTS["checkout-api"]},
                            config={"configurable": {"budget": Budget.from_settings(tight)}})
    assert s["report"]["root_cause"]
    assert s["route"] in ("approval", "critic", "escalate")


async def test_chat_routes_to_tools_and_proposals(tools):
    graph = build_chat_graph(ChatDeps(LLMRouter(SETTINGS), tools))
    incident = {"id": "i", "service": "checkout-api", "status": "AWAITING_APPROVAL", "created_at": datetime.now(UTC).isoformat(),
                "triage_report": {"root_cause": "bad deploy", "confidence": 0.9, "recommended_actions": []}}
    cfg = {"configurable": {"budget": Budget.from_settings(SETTINGS)}}
    out = await graph.ainvoke({"message": "show me the error logs", "incident": incident}, config=cfg)
    assert out["plan"]["tool"] == "query_logs" and "KeyError" in out["answer"]
    out = await graph.ainvoke({"message": "please roll back", "incident": incident}, config=cfg)
    assert out["proposal"]["tool"] == "deploy_service"
    assert "explicit approval" in out["answer"]


async def test_escalated_auth_incident_is_fixed_by_the_on_call_restart() -> None:
    """auth-service escalates (above); the on-call fix from the demo makes it healthy, other fixes don't."""
    from datetime import timedelta

    from tools.simulator import Simulator

    from .fakes import FakeRedis

    sim = Simulator(FakeRedis())
    target = {"kind": "deployment", "namespace": "prod", "name": "auth-service"}
    now = datetime.now(UTC)
    wrong = await sim.apply("deploy_service", target, {"operation": "rollback"})
    assert not wrong["resolves_simulated_issue"]
    assert not (await sim.query_metrics("auth-service", now))["healthy"]
    right = await sim.apply("modify_infra", target, {"operation": "rolling_restart"})
    assert right["resolves_simulated_issue"]
    assert (await sim.query_metrics("auth-service", now + timedelta(minutes=1)))["healthy"]
