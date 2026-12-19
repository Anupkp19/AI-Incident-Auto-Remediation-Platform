"""Phase-2 critic loop (LangGraph) - critic/refiner with a supervisor.

  critique --approve/escalate/limit--> supervisor --> END
     |  revise
     v
  gather (requested tools, e.g. query_code) -> refine -> critique ...

Deadlock / runaway-loop protection, as in the design notes:
  1. max iteration count on the loop (CRITIC_MAX_ITERATIONS)
  2. explicit convergence criteria (confidence >= threshold, >= 2 evidence sources)
  3. cycle detection: a refine that reproduces an earlier report stops the loop
  4. a supervisor node is the final authority on the result
"""

from __future__ import annotations

import hashlib
import json
import operator
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph

from iar_common import prompts
from iar_common.config import Settings
from iar_common.http import ServiceClient
from iar_common.llm import AllProvidersFailedError, Budget, BudgetExceededError, LLMRouter
from iar_common.models import Critique, TriageReport, alert_prompt_view

CRITIC_TOOLS = {"query_code", "query_logs", "query_metrics", "query_feature_flags", "query_deployment_history"}


class CriticState(TypedDict, total=False):
    incident_id: str
    alert: dict[str, Any]
    report: dict[str, Any]
    findings: list[dict[str, Any]]
    iteration: int
    last_critique: dict[str, Any]
    critiques: Annotated[list[dict[str, Any]], operator.add]
    new_evidence: Annotated[list[dict[str, Any]], operator.add]
    seen_reports: Annotated[list[str], operator.add]
    no_progress: bool
    final_route: str
    final_reason: str
    providers: Annotated[list[str], operator.add]
    llm_attempts: Annotated[list[dict[str, Any]], operator.add]
    trace: Annotated[list[str], operator.add]


@dataclass
class Deps:
    settings: Settings
    llm: LLMRouter
    tools: ServiceClient


def report_hash(r: dict[str, Any]) -> str:
    key = json.dumps({"rc": r.get("root_cause"), "c": round(float(r.get("confidence", 0)), 2),
                      "n": len(r.get("supporting_evidence", []))}, sort_keys=True)
    return hashlib.sha1(key.encode()).hexdigest()[:12]  # noqa: S324 - fingerprint only


def build_critic_graph(deps: Deps):
    s = deps.settings

    async def critique(state: CriticState, config: RunnableConfig) -> dict:
        budget: Budget = config["configurable"]["budget"]
        it = state.get("iteration", 0) + 1
        payload = {"report": state["report"], "findings": state.get("findings", []), "new_evidence": state.get("new_evidence", []),
                   "iteration": it, "max_iterations": s.critic_max_iterations, "confidence_threshold": s.confidence_threshold,
                   "service": state["alert"]["service"],
                   "alert": alert_prompt_view(state["alert"], max_log_lines=5)}
        try:
            res, meta = await deps.llm.structured("critique", prompts.CRITIQUE, payload, Critique, budget)
            c = res.model_dump()
            upd = {"providers": [meta["provider"]], "llm_attempts": meta["attempts"]}
        except (AllProvidersFailedError, BudgetExceededError) as exc:
            c = {"verdict": "escalate", "confidence_assessment": state["report"].get("confidence", 0),
                 "issues": [{"location": "critic", "problem": str(exc), "suggested_fix": "manual review"}], "requested_tools": []}
            upd = {}
        return {**upd, "iteration": it, "last_critique": c, "critiques": [c],
                "seen_reports": [report_hash(state["report"])],
                "trace": [f"critique#{it} -> {c['verdict']} ({c['confidence_assessment']:.2f})"]}

    def after_critique(state: CriticState) -> str:
        c = state["last_critique"]
        if c["verdict"] != "revise" or state["iteration"] >= s.critic_max_iterations:
            return "supervisor"
        return "gather"

    async def gather(state: CriticState, config: RunnableConfig) -> dict:
        budget: Budget = config["configurable"]["budget"]
        evidence = []
        for req in state["last_critique"].get("requested_tools", [])[:2]:
            if req["tool"] not in CRITIC_TOOLS:
                continue
            args = {"service": state["alert"]["service"], "alert_time": state["alert"].get("fired_at"),
                    "window_minutes": int(req.get("args", {}).get("window_minutes", 60))}
            try:
                budget.charge_tool_call()
                out = await deps.tools.post_json(f"/tools/{req['tool']}", args)
                evidence.append({"tool": req["tool"], "args": args, "output": out, "iteration": state["iteration"]})
            except Exception as exc:  # noqa: BLE001
                evidence.append({"tool": req["tool"], "args": args, "output": {"error": str(exc)}, "iteration": state["iteration"]})
        return {"new_evidence": evidence, "trace": [f"gather: {[e['tool'] for e in evidence]}"]}

    async def refine(state: CriticState, config: RunnableConfig) -> dict:
        budget: Budget = config["configurable"]["budget"]
        latest = [e for e in state.get("new_evidence", []) if e.get("iteration") == state["iteration"]]
        payload = {"report": state["report"], "critique": state["last_critique"], "new_evidence": latest, "iteration": state["iteration"]}
        try:
            res, meta = await deps.llm.structured("refine", prompts.REFINE, payload, TriageReport, budget)
        except (AllProvidersFailedError, BudgetExceededError):
            return {"no_progress": True, "trace": ["refine (failed)"]}
        new = res.model_dump()
        new["actions_taken"] = []
        h = report_hash(new)
        no_progress = h in state.get("seen_reports", [])
        return {"report": new, "no_progress": no_progress, "providers": [meta["provider"]], "llm_attempts": meta["attempts"],
                "trace": [f"refine -> confidence {new['confidence']:.2f}" + (" (no progress: cycle detected)" if no_progress else "")]}

    def after_refine(state: CriticState) -> str:
        return "supervisor" if state.get("no_progress") else "critique"

    async def supervisor(state: CriticState) -> dict:
        r, c = state["report"], state["last_critique"]
        sources = {e.get("source") for e in r.get("supporting_evidence", [])}
        converged = (float(r.get("confidence", 0)) >= s.confidence_threshold and len(sources) >= 2
                     and bool(r.get("recommended_actions")) and c["verdict"] != "escalate")
        if converged:
            route, reason = "approve", f"converged after {state['iteration']} critique round(s)"
        elif state.get("no_progress"):
            route, reason = "escalate", "critic loop made no progress (cycle detected)"
        else:
            route, reason = "escalate", f"confidence {r.get('confidence')} below {s.confidence_threshold} after {state['iteration']} round(s)"
        return {"final_route": route, "final_reason": reason, "trace": [f"supervisor -> {route}: {reason}"]}

    g = StateGraph(CriticState)
    g.add_node("critique", critique)
    g.add_node("gather", gather)
    g.add_node("refine", refine)
    g.add_node("supervisor", supervisor)
    g.add_edge(START, "critique")
    g.add_conditional_edges("critique", after_critique, {"gather": "gather", "supervisor": "supervisor"})
    g.add_edge("gather", "refine")
    g.add_conditional_edges("refine", after_refine, {"critique": "critique", "supervisor": "supervisor"})
    g.add_edge("supervisor", END)
    return g.compile()
