"""Triage agentic loop (LangGraph) - orchestrator + specialists pattern.

  load_memory -> classify -> validate_classification --Send--> specialist x N (parallel)
                                                                    |
                                       finalize <- synthesize <- compact_context

* classify: the orchestrator agent decides which specialists to dispatch
* validate_classification: deterministic guard against misclassification
* specialist: each one owns exactly ONE tool (tool isolation) and returns key claims
* compact_context: working-memory management (evict raw output at 50% of the token
  budget, rolling summarization at 80%)
* synthesize: assemble (synthesis, not concatenation) a root-cause report
* finalize: validate the report and route: approval | critic | escalate
No remediation action is ever executed inside this graph.
"""

from __future__ import annotations

import json
import operator
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

from iar_common import prompts
from iar_common.config import Settings
from iar_common.http import ServiceClient
from iar_common.llm import AllProvidersFailedError, Budget, BudgetExceededError, LLMRouter, estimate_tokens
from iar_common.llm.heuristic import ALL_SPECIALISTS, HeuristicChatModel
from iar_common.logging import get_logger
from iar_common.memory import MemoryStore
from iar_common.models import Classification, RollingSummary, SpecialistFinding, TriageReport, alert_prompt_view

log = get_logger(__name__)

SPECIALIST_TOOLS = {
    "metrics": "query_metrics",
    "logs": "query_logs",
    "deployments": "query_deployment_history",
    "runbooks": "query_runbook_index",
    "feature_flags": "query_feature_flags",
    "similar_incidents": "similar_incidents",
}
MANDATORY_SPECIALISTS = ["metrics", "logs", "deployments"]
ALLOWED_ACTION_TOOLS = {"deploy_service", "modify_infra", "update_database", "toggle_feature_flag"}
_offline = HeuristicChatModel()


class TriageState(TypedDict, total=False):
    incident_id: str
    alert: dict[str, Any]
    memory_context: dict[str, Any]
    classification: dict[str, Any]
    findings: Annotated[list[dict[str, Any]], operator.add]
    working_findings: list[dict[str, Any]]
    report: dict[str, Any]
    route: str
    providers: Annotated[list[str], operator.add]
    llm_attempts: Annotated[list[dict[str, Any]], operator.add]
    trace: Annotated[list[str], operator.add]
    errors: Annotated[list[str], operator.add]


@dataclass
class Deps:
    settings: Settings
    llm: LLMRouter
    tools: ServiceClient
    memory: MemoryStore


def _budget(config: RunnableConfig) -> Budget:
    return config["configurable"]["budget"]


def _compact_signals(signals: dict[str, Any], limit: int = 5) -> dict[str, Any]:
    return {k: (v[:limit] if isinstance(v, list) else v) for k, v in (signals or {}).items()}


def build_triage_graph(deps: Deps):
    s = deps.settings

    async def load_memory(state: TriageState, config: RunnableConfig) -> dict:
        alert = state["alert"]
        svc = alert["service"]
        ctx: dict[str, Any] = {}
        try:
            ctx["facts"] = await deps.memory.facts_for("service", svc)
            ctx["recalled"] = await deps.memory.recall(f"service:{svc}")
            ctx["recent_decisions"] = [
                {k: (str(v) if k == "created_at" else v) for k, v in d.items()}
                for d in await deps.memory.decisions_for_service(svc, since_days=14, limit=5)
            ]
        except Exception as exc:  # noqa: BLE001
            return {"memory_context": {}, "errors": [f"memory: {exc}"], "trace": ["load_memory (degraded)"]}
        return {"memory_context": ctx, "trace": ["load_memory"]}

    async def classify(state: TriageState, config: RunnableConfig) -> dict:
        budget = _budget(config)
        budget.charge_step()
        try:
            res, meta = await deps.llm.structured("classify", prompts.CLASSIFY,
                                                  {"alert": alert_prompt_view(state["alert"]), "memory": state.get("memory_context", {})},
                                                  Classification, budget)
            return {"classification": res.model_dump(), "providers": [meta["provider"]], "llm_attempts": meta["attempts"],
                    "trace": [f"classify ({meta['provider']})"]}
        except (AllProvidersFailedError, BudgetExceededError) as exc:
            return {"classification": {}, "errors": [f"classify: {exc}"], "trace": ["classify (failed)"]}

    async def validate_classification(state: TriageState) -> dict:
        c = dict(state.get("classification") or {})
        alert_svc = state["alert"]["service"]
        fixes = []
        if c.get("affected_service") != alert_svc:
            fixes.append(f"affected_service {c.get('affected_service')!r} -> {alert_svc!r}")
            c["affected_service"] = alert_svc
        chosen = [x for x in c.get("specialists", []) if x in SPECIALIST_TOOLS] or list(ALL_SPECIALISTS)
        for m in MANDATORY_SPECIALISTS:
            if m not in chosen:
                chosen.append(m)
                fixes.append(f"added mandatory specialist {m}")
        c["specialists"] = chosen
        c.setdefault("category", "unknown")
        return {"classification": c, "trace": ["validate_classification" + (f" (fixed: {'; '.join(fixes)})" if fixes else "")]}

    def dispatch(state: TriageState) -> list[Send]:
        return [Send("specialist", {"specialist": name, "alert": state["alert"], "incident_id": state["incident_id"]})
                for name in state["classification"]["specialists"]]

    async def specialist(inp: dict[str, Any], config: RunnableConfig) -> dict:
        budget = _budget(config)
        name, alert = inp["specialist"], inp["alert"]
        tool = SPECIALIST_TOOLS[name]
        args = {"service": alert["service"], "alert_time": alert.get("fired_at"), "incident_id": inp["incident_id"],
                "query": f"{alert['service']} {alert['title']} {alert.get('description', '')}"}
        try:
            budget.charge_tool_call()
            output = await deps.tools.post_json(f"/tools/{tool}", args)
        except Exception as exc:  # noqa: BLE001
            return {"findings": [{"specialist": name, "tool": tool, "key_claims": [f"{tool} unavailable"], "signals": {},
                                  "signal_strength": 0.0, "anomalies_detected": False, "citations": []}],
                    "errors": [f"{tool}: {exc}"], "trace": [f"specialist:{name} (tool failed)"]}
        payload = {"specialist": name, "alert": alert_prompt_view(alert, max_log_lines=4), "tool_output": output}
        provider = "offline-budget"
        try:
            res, meta = await deps.llm.structured("specialist", prompts.SPECIALIST.format(specialist=name), payload,
                                                  SpecialistFinding, budget)
            finding = res.model_dump()
            provider = meta["provider"]
            attempts = meta["attempts"]
        except (AllProvidersFailedError, BudgetExceededError) as exc:
            # degrade gracefully: deterministic extraction instead of an LLM summary
            finding = _offline._task_specialist(payload)
            attempts = [{"provider": "offline", "outcome": f"degraded ({type(exc).__name__})"}]
        finding.update({"specialist": name, "tool": tool, "signals": _compact_signals(output.get("signals", {})),
                        "citations": finding.get("citations") or output.get("citations", [])[:5]})
        return {"findings": [finding], "providers": [provider], "llm_attempts": attempts, "trace": [f"specialist:{name} ({provider})"]}

    async def compact_context(state: TriageState, config: RunnableConfig) -> dict:
        """Working-memory management: the context window is a budget, not a dump."""
        budget = _budget(config)
        findings = [dict(f) for f in state.get("findings", [])]
        size = estimate_tokens(json.dumps(findings, default=str))
        limit = s.agent_context_token_budget
        if size <= limit * 0.5:
            return {"working_findings": findings, "trace": [f"compact_context (ok, ~{size} tokens)"]}
        # 1) eviction: drop raw signals of weak findings, keep their key claims
        for f in findings:
            if f.get("signal_strength", 0) < 0.5:
                f["signals"] = {}
        size2 = estimate_tokens(json.dumps(findings, default=str))
        update: dict[str, Any] = {}
        note = f"compact_context (evicted weak signals {size}->{size2} tokens)"
        # 2) rolling summarization when still above 80% of the budget
        if size2 > limit * 0.8 and budget.can_call_llm():
            try:
                summ, _ = await deps.llm.structured("summarize", prompts.SUMMARIZE,
                                                    {"items": [c for f in findings for c in f["key_claims"]]}, RollingSummary, budget)
                for f in findings:
                    f["key_claims"] = f["key_claims"][:2]
                update["memory_context"] = {**state.get("memory_context", {}), "rolling_summary": summ.model_dump()}
                note += " + rolling summary"
            except Exception as exc:  # noqa: BLE001
                note += f" (summary failed: {exc})"
        return {**update, "working_findings": findings, "trace": [note]}

    async def synthesize(state: TriageState, config: RunnableConfig) -> dict:
        budget = _budget(config)
        budget.charge_step()
        payload = {"alert": alert_prompt_view(state["alert"]), "classification": state.get("classification", {}),
                   "findings": state.get("working_findings") or state.get("findings", []), "memory": state.get("memory_context", {}),
                   "confidence_threshold": s.confidence_threshold}
        try:
            res, meta = await deps.llm.structured("synthesize", prompts.SYNTHESIZE, payload, TriageReport, budget)
            return {"report": res.model_dump(), "providers": [meta["provider"]], "llm_attempts": meta["attempts"],
                    "trace": [f"synthesize ({meta['provider']})"]}
        except (AllProvidersFailedError, BudgetExceededError) as exc:
            return {"report": {"summary": "Automated triage could not complete", "root_cause": "LLM unavailable or budget exhausted",
                               "category": "unknown", "confidence": 0.0, "supporting_evidence": [], "recommended_actions": [],
                               "open_questions": ["Manual triage required"], "actions_taken": []},
                    "errors": [f"synthesize: {exc}"], "trace": ["synthesize (failed)"]}

    async def finalize(state: TriageState) -> dict:
        r = dict(state["report"])
        r["actions_taken"] = []
        r["confidence"] = max(0.0, min(1.0, float(r.get("confidence", 0))))
        svc = state["alert"]["service"]
        clean = []
        for a in r.get("recommended_actions", []):
            if a.get("tool") not in ALLOWED_ACTION_TOOLS:
                continue
            a.setdefault("target", {"kind": "deployment", "namespace": "prod", "name": svc})
            a["target"].setdefault("name", svc)
            clean.append(a)
        r["recommended_actions"] = clean
        if r["confidence"] == 0.0 and not r.get("supporting_evidence"):
            route = "escalate"
        elif r["confidence"] < s.confidence_threshold or any(
            (not a.get("reversible", True)) or a.get("risk") == "high" for a in clean) or not clean:
            route = "critic"
        else:
            route = "approval"
        return {"report": r, "route": route, "trace": [f"finalize -> {route}"]}

    g = StateGraph(TriageState)
    g.add_node("load_memory", load_memory)
    g.add_node("classify", classify)
    g.add_node("validate_classification", validate_classification)
    g.add_node("specialist", specialist)
    g.add_node("compact_context", compact_context)
    g.add_node("synthesize", synthesize)
    g.add_node("finalize", finalize)
    g.add_edge(START, "load_memory")
    g.add_edge("load_memory", "classify")
    g.add_edge("classify", "validate_classification")
    g.add_conditional_edges("validate_classification", dispatch, ["specialist"])
    g.add_edge("specialist", "compact_context")
    g.add_edge("compact_context", "synthesize")
    g.add_edge("synthesize", "finalize")
    g.add_edge("finalize", END)
    return g.compile()
