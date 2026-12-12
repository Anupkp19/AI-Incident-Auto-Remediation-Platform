"""Per-task budgets: max steps, max tool calls, max LLM calls, token budget.

The design notes say: always provide max-steps, max tool calls and a max budget, and
treat the context window as limited working memory.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from ..config import Settings


class BudgetExceededError(Exception):
    pass


@dataclass
class Budget:
    max_steps: int
    max_tool_calls: int
    max_llm_calls: int
    token_budget: int
    steps: int = 0
    tool_calls: int = 0
    llm_calls: int = 0
    tokens: int = 0

    @classmethod
    def from_settings(cls, s: Settings) -> Budget:
        return cls(s.agent_max_steps, s.agent_max_tool_calls, s.agent_max_llm_calls, s.agent_context_token_budget)

    def charge_step(self) -> None:
        self.steps += 1
        if self.steps > self.max_steps:
            raise BudgetExceededError(f"max steps ({self.max_steps}) exceeded")

    def charge_tool_call(self) -> None:
        self.tool_calls += 1
        if self.tool_calls > self.max_tool_calls:
            raise BudgetExceededError(f"max tool calls ({self.max_tool_calls}) exceeded")

    def charge_llm_call(self) -> None:
        if self.llm_calls + 1 > self.max_llm_calls:
            raise BudgetExceededError(f"max LLM calls ({self.max_llm_calls}) exceeded")
        self.llm_calls += 1

    def charge_tokens(self, n: int) -> None:
        self.tokens += max(0, n)

    def can_call_llm(self) -> bool:
        return self.llm_calls < self.max_llm_calls

    def as_dict(self) -> dict:
        return asdict(self)


def estimate_tokens(text: str) -> int:
    return max(1, len(text) // 4)
