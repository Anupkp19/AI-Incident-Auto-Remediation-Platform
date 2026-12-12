"""LangChain chat-model construction for each supported vendor.

Vendor SDK retries are disabled (max_retries=0) so a 403 surfaces immediately and the
router can switch providers instead of retrying a request that will never succeed.
"""

from __future__ import annotations

from dataclasses import dataclass

from langchain_core.language_models.chat_models import BaseChatModel

from ..config import Settings
from ..logging import get_logger
from .heuristic import HeuristicChatModel

log = get_logger(__name__)


@dataclass
class ProviderSpec:
    name: str
    model: BaseChatModel
    model_id: str
    simulated_status: int | None = None


def build_providers(settings: Settings) -> list[ProviderSpec]:
    specs: list[ProviderSpec] = []
    simulated = settings.simulated_errors
    for name in settings.provider_list:
        sim = simulated.get(name)
        try:
            spec = _build(name, settings, allow_without_key=sim is not None)
        except Exception as exc:  # noqa: BLE001 - a missing optional package must not take the service down
            log.warning("llm.provider_build_failed", provider=name, error=str(exc))
            continue
        if spec is None:
            log.info("llm.provider_skipped_no_credentials", provider=name)
            continue
        spec.simulated_status = sim
        specs.append(spec)
    if not specs:
        log.warning("llm.no_providers_configured_using_heuristic")
        specs.append(ProviderSpec("mock", HeuristicChatModel(), "iar-heuristic-v1"))
    log.info("llm.provider_chain", chain=[f"{s.name}:{s.model_id}" + (f"(simulated {s.simulated_status})" if s.simulated_status else "") for s in specs])
    return specs


def _build(name: str, s: Settings, allow_without_key: bool) -> ProviderSpec | None:
    t = s.llm_timeout_seconds
    if name == "openai":
        if not (s.openai_api_key or allow_without_key):
            return None
        from langchain_openai import ChatOpenAI

        m = ChatOpenAI(model=s.openai_model, api_key=s.openai_api_key or "sk-not-set", temperature=s.llm_temperature,
                       timeout=t, max_retries=0)
        return ProviderSpec(name, m, s.openai_model)
    if name == "anthropic":
        if not (s.anthropic_api_key or allow_without_key):
            return None
        from langchain_anthropic import ChatAnthropic

        m = ChatAnthropic(model=s.anthropic_model, api_key=s.anthropic_api_key or "not-set", temperature=s.llm_temperature,
                          timeout=t, max_retries=0, max_tokens=2048)
        return ProviderSpec(name, m, s.anthropic_model)
    if name == "google":
        if not (s.google_api_key or allow_without_key):
            return None
        from langchain_google_genai import ChatGoogleGenerativeAI

        m = ChatGoogleGenerativeAI(model=s.google_model, google_api_key=s.google_api_key or "not-set",
                                   temperature=s.llm_temperature, timeout=t, max_retries=0)
        return ProviderSpec(name, m, s.google_model)
    if name == "openai_compatible":
        if not s.openai_compatible_base_url:
            return None
        from langchain_openai import ChatOpenAI

        m = ChatOpenAI(model=s.openai_compatible_model, base_url=s.openai_compatible_base_url,
                       api_key=s.openai_compatible_api_key or "not-set", temperature=s.llm_temperature,
                       timeout=t, max_retries=0)
        return ProviderSpec(name, m, s.openai_compatible_model)
    if name == "mock":
        return ProviderSpec(name, HeuristicChatModel(), "iar-heuristic-v1")
    raise ValueError(f"unknown LLM provider '{name}'")
