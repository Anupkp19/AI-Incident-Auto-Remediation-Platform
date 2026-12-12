"""Multi-provider LLM router built on LangChain `Runnable.with_fallbacks`.

Each provider is wrapped in a *guard* runnable that:
  * skips the provider while its circuit is open (shared through Redis, so every replica
    of every service switches at once);
  * maps vendor exceptions to ProviderForbiddenError (HTTP 403) or ProviderUnavailableError;
  * on 403, opens the circuit for `llm_forbidden_cooldown_seconds` (default 5 min): the key
    is not allowed, so retrying the same vendor is pointless and the router moves on;
  * on 429/5xx/timeouts, opens a short circuit.

The guarded providers are chained with `primary.with_fallbacks([...])`, each followed by a
Pydantic output parser, so a provider that returns unparseable output also falls through.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any, TypeVar

from langchain_core.exceptions import OutputParserException
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage
from langchain_core.output_parsers import PydanticOutputParser
from langchain_core.runnables import Runnable, RunnableLambda
from prometheus_client import Counter, Histogram
from pydantic import BaseModel, ValidationError
from redis.asyncio import Redis

from ..config import Settings
from ..logging import get_logger
from .budget import Budget, BudgetExceededError
from .errors import (
    AllProvidersFailedError,
    ProviderError,
    ProviderForbiddenError,
    ProviderOutputError,
    ProviderUnavailableError,
    extract_status,
)
from .providers import ProviderSpec, build_providers

log = get_logger(__name__)
T = TypeVar("T", bound=BaseModel)

LLM_CALLS = Counter("iar_llm_calls_total", "LLM calls by provider and outcome", ["provider", "outcome"])
LLM_FALLBACKS = Counter("iar_llm_fallbacks_total", "Provider switches", ["from_provider", "reason"])
LLM_LATENCY = Histogram("iar_llm_latency_seconds", "LLM latency", ["provider"])


class CircuitBreaker:
    def __init__(self, redis: Redis | None = None):
        self.redis = redis
        self._local: dict[str, tuple[float, str]] = {}

    @staticmethod
    def _key(provider: str) -> str:
        return f"llm:circuit:{provider}"

    async def state(self, provider: str) -> str | None:
        until, reason = self._local.get(provider, (0.0, ""))
        if until > time.time():
            return reason
        if self.redis is not None:
            try:
                raw = await self.redis.get(self._key(provider))
                if raw:
                    return raw.decode() if isinstance(raw, bytes) else raw
            except Exception:  # noqa: BLE001 - redis down must not block LLM calls
                pass
        return None

    async def trip(self, provider: str, seconds: int, reason: str) -> None:
        self._local[provider] = (time.time() + seconds, reason)
        if self.redis is not None:
            try:
                await self.redis.set(self._key(provider), reason, ex=seconds)
            except Exception:  # noqa: BLE001
                pass
        log.warning("llm.circuit_open", provider=provider, seconds=seconds, reason=reason)

    async def reset(self, provider: str) -> None:
        self._local.pop(provider, None)
        if self.redis is not None:
            try:
                await self.redis.delete(self._key(provider))
            except Exception:  # noqa: BLE001
                pass

    async def snapshot(self, providers: list[str]) -> dict[str, str | None]:
        return {p: await self.state(p) for p in providers}


def message_text(msg: AIMessage) -> str:
    content = msg.content
    if isinstance(content, str):
        return content
    parts = []
    for block in content:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict) and block.get("type") == "text":
            parts.append(block.get("text", ""))
    return "".join(parts)


class LLMRouter:
    def __init__(self, settings: Settings, redis: Redis | None = None, providers: list[ProviderSpec] | None = None):
        self.settings = settings
        self.breaker = CircuitBreaker(redis)
        self.providers = providers if providers is not None else build_providers(settings)
        self._sem = asyncio.Semaphore(settings.llm_max_concurrency)
        self._chains: dict[type, Runnable] = {}

    @property
    def provider_names(self) -> list[str]:
        return [p.name for p in self.providers]

    # ------------------------------------------------------------------ guard
    def _guard(self, spec: ProviderSpec) -> Runnable:
        settings = self.settings

        async def call(inp: dict[str, Any]) -> dict[str, Any]:
            attempts: list[dict] = inp["attempts"]
            open_reason = await self.breaker.state(spec.name)
            if open_reason:
                attempts.append({"provider": spec.name, "outcome": f"skipped (circuit open: {open_reason})"})
                LLM_CALLS.labels(spec.name, "skipped").inc()
                raise ProviderUnavailableError(spec.name, f"circuit open: {open_reason}")
            started = time.perf_counter()
            try:
                if spec.simulated_status:
                    raise _SimulatedVendorError(spec.simulated_status)
                async with self._sem:
                    msg = await asyncio.wait_for(spec.model.ainvoke(inp["messages"]), timeout=settings.llm_timeout_seconds)
            except Exception as exc:  # noqa: BLE001
                status = extract_status(exc)
                LLM_LATENCY.labels(spec.name).observe(time.perf_counter() - started)
                if status == 403:
                    attempts.append({"provider": spec.name, "outcome": "403 Forbidden -> switching provider"})
                    LLM_CALLS.labels(spec.name, "forbidden").inc()
                    LLM_FALLBACKS.labels(spec.name, "403").inc()
                    await self.breaker.trip(spec.name, settings.llm_forbidden_cooldown_seconds, "403 Forbidden")
                    raise ProviderForbiddenError(spec.name, "vendor returned 403 Forbidden", 403) from exc
                reason = str(status) if status else type(exc).__name__
                attempts.append({"provider": spec.name, "outcome": f"failed ({reason})"})
                LLM_CALLS.labels(spec.name, "error").inc()
                LLM_FALLBACKS.labels(spec.name, reason).inc()
                if status in (408, 429) or (status and status >= 500) or status is None:
                    await self.breaker.trip(spec.name, settings.llm_transient_cooldown_seconds, f"transient {reason}")
                raise ProviderUnavailableError(spec.name, f"call failed: {reason}", status) from exc
            LLM_LATENCY.labels(spec.name).observe(time.perf_counter() - started)
            usage = getattr(msg, "usage_metadata", None) or {}
            return {"provider": spec.name, "model": spec.model_id, "message": msg, "attempts": attempts,
                    "tokens": int(usage.get("total_tokens") or 0)}

        return RunnableLambda(call, name=f"guard:{spec.name}")

    @staticmethod
    def _parser_step(schema: type[T]) -> Runnable:
        parser = PydanticOutputParser(pydantic_object=schema)

        async def parse(out: dict[str, Any]) -> dict[str, Any]:
            text = message_text(out["message"])
            try:
                result = parser.parse(text)
            except (OutputParserException, ValidationError, json.JSONDecodeError) as exc:
                out["attempts"].append({"provider": out["provider"], "outcome": "unparseable output"})
                LLM_CALLS.labels(out["provider"], "bad_output").inc()
                raise ProviderOutputError(out["provider"], f"output did not match {schema.__name__}") from exc
            out["attempts"].append({"provider": out["provider"], "outcome": "ok"})
            LLM_CALLS.labels(out["provider"], "ok").inc()
            return {**out, "result": result}

        return RunnableLambda(parse, name=f"parse:{schema.__name__}")

    def chain_for(self, schema: type[T]) -> Runnable:
        """LangChain runnable: guard(p1)|parse  .with_fallbacks([guard(p2)|parse, ...])."""
        if schema not in self._chains:
            per_provider = [self._guard(p) | self._parser_step(schema) for p in self.providers]
            chain = per_provider[0]
            if len(per_provider) > 1:
                chain = chain.with_fallbacks(per_provider[1:], exceptions_to_handle=(ProviderError,))
            self._chains[schema] = chain
        return self._chains[schema]

    # ------------------------------------------------------------------ public
    async def structured(
        self,
        task: str,
        instructions: str,
        payload: dict[str, Any],
        schema: type[T],
        budget: Budget | None = None,
    ) -> tuple[T, dict[str, Any]]:
        """Run one structured LLM task through the provider chain.

        Returns (parsed result, meta) where meta has provider, model, attempts, tokens.
        """
        if budget is not None:
            budget.charge_llm_call()
        parser = PydanticOutputParser(pydantic_object=schema)
        system = f"[[task:{task}]]\n{instructions.strip()}\n\n{parser.get_format_instructions()}"
        messages: list[BaseMessage] = [
            SystemMessage(content=system),
            HumanMessage(content="<payload>\n" + json.dumps(payload, default=str, indent=1) + "\n</payload>"),
        ]
        attempts: list[dict] = []
        try:
            out = await self.chain_for(schema).ainvoke({"messages": messages, "attempts": attempts})
        except ProviderError as exc:
            log.error("llm.all_providers_failed", task=task, attempts=attempts)
            raise AllProvidersFailedError(attempts) from exc
        if budget is not None:
            budget.charge_tokens(out["tokens"] or (len(system) + len(messages[1].content)) // 4)
        meta = {"provider": out["provider"], "model": out["model"], "attempts": attempts, "tokens": out["tokens"]}
        if len(attempts) > 1:
            log.info("llm.served_after_fallback", task=task, provider=out["provider"], attempts=attempts)
        return out["result"], meta

    async def status(self) -> dict[str, Any]:
        return {
            "chain": [{"provider": p.name, "model": p.model_id, "simulated_status": p.simulated_status} for p in self.providers],
            "circuits": await self.breaker.snapshot(self.provider_names),
        }


class _SimulatedVendorError(Exception):
    def __init__(self, status: int):
        super().__init__(f"Error code: {status} - simulated vendor response (LLM_SIMULATE_ERRORS)")
        self.status_code = status


__all__ = ["LLMRouter", "CircuitBreaker", "AllProvidersFailedError", "BudgetExceededError", "message_text"]
