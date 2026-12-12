"""IAR Chat agent (LangGraph): plan -> (tool | propose | answer).

The on-call engineer talks to the incident. The planner decides whether to query a
tool (read-only), propose a remediation (queued for explicit approval - never executed
from chat directly), or answer from the incident context.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph

from iar_common import prompts
from iar_common.http import ServiceClient
from iar_common.llm import AllProvidersFailedError, Budget, BudgetExceededError, LLMRouter
from iar_common.models import ChatAnswer, ChatPlan, ProposedAction

READ_ONLY_TOOLS = {"query_logs", "query_metrics", "query_deployment_history", "query_runbook_index", "query_feature_flags",
                   "query_code", "similar_incidents", "get_k8s_resources"}


class ChatState(TypedDict, total=False):
    message: str
    incident: dict[str, Any]
    summary: str
    history: list[dict[str, Any]]
    plan: dict[str, Any]
    tool_output: dict[str, Any]
    proposal: dict[str, Any] | None
    answer: str
    providers: list[str]


@dataclass
class ChatDeps:
    llm: LLMRouter
    tools: ServiceClient


def build_chat_graph(deps: ChatDeps):
    async def plan(state: ChatState, config: RunnableConfig) -> dict:
        budget: Budget = config["configurable"]["budget"]
        payload = {"message": state["message"], "incident": state["incident"], "conversation_summary": state.get("summary", ""),
                   "recent_messages": state.get("history", [])[-6:], "read_only_tools": sorted(READ_ONLY_TOOLS)}
        try:
            res, meta = await deps.llm.structured("chat_plan", prompts.CHAT_PLAN, payload, ChatPlan, budget)
            return {"plan": res.model_dump(), "providers": [meta["provider"]]}
        except (AllProvidersFailedError, BudgetExceededError) as exc:
            return {"plan": {"action": "answer", "answer": f"I could not reach any language model right now ({exc}). "
                                                            "The incident data is still available on the dashboard."},
                    "providers": []}

    def route(state: ChatState) -> str:
        p = state["plan"]
        if p["action"] == "tool" and p.get("tool") in READ_ONLY_TOOLS:
            return "tool"
        if p["action"] == "propose" and p.get("proposed_action"):
            return "propose"
        return "answer"

    async def tool(state: ChatState, config: RunnableConfig) -> dict:
        budget: Budget = config["configurable"]["budget"]
        p = state["plan"]
        inc = state["incident"]
        args = {"service": inc["service"], "alert_time": inc.get("created_at"), **(p.get("args") or {})}
        args.setdefault("query", state["message"])
        try:
            out = await deps.tools.post_json(f"/tools/{p['tool']}", args)
        except Exception as exc:  # noqa: BLE001
            return {"answer": f"{p['tool']} failed: {exc}", "tool_output": {}}
        try:
            res, meta = await deps.llm.structured("chat_answer", prompts.CHAT_ANSWER,
                                                  {"question": state["message"], "tool": p["tool"], "tool_output": out}, ChatAnswer, budget)
            return {"tool_output": out, "answer": res.answer, "providers": state.get("providers", []) + [meta["provider"]]}
        except (AllProvidersFailedError, BudgetExceededError):
            return {"tool_output": out, "answer": f"Raw result of {p['tool']}: {str(out)[:1500]}"}

    async def propose(state: ChatState) -> dict:
        action = ProposedAction.model_validate(state["plan"]["proposed_action"]).model_dump()
        return {"proposal": action,
                "answer": (state["plan"].get("answer") or "I queued this action.") +
                          f" Proposed: {action['tool']} on {action['target']['name']} {action['params']}. "
                          "It needs your explicit approval before anything changes."}

    async def answer(state: ChatState) -> dict:
        return {"answer": state["plan"].get("answer") or "No answer."}

    g = StateGraph(ChatState)
    for name, fn in (("plan", plan), ("tool", tool), ("propose", propose), ("answer", answer)):
        g.add_node(name, fn)
    g.add_edge(START, "plan")
    g.add_conditional_edges("plan", route, {"tool": "tool", "propose": "propose", "answer": "answer"})
    for n in ("tool", "propose", "answer"):
        g.add_edge(n, END)
    return g.compile()
