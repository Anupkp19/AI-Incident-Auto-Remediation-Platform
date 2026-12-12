"""The vendor-403 fallback: LangChain `with_fallbacks` over guarded providers."""

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeListChatModel
from langchain_core.messages import AIMessage
from langchain_openai import ChatOpenAI

from iar_common.config import Settings
from iar_common.llm import AllProvidersFailedError, Budget, LLMRouter
from iar_common.llm.errors import extract_status
from iar_common.llm.heuristic import HeuristicChatModel
from iar_common.llm.providers import ProviderSpec, build_providers
from iar_common.models import ChatAnswer, Classification


def settings(**kw) -> Settings:
    return Settings(llm_providers="openai,anthropic,mock", llm_simulate_errors="", **kw)


def openai_returning(status: int) -> ChatOpenAI:
    """A real LangChain ChatOpenAI whose HTTP transport answers with `status`."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": {"message": "Your organization is not allowed", "type": "permission_denied",
                                                      "code": "unsupported_country_region_territory"}})

    return ChatOpenAI(model="gpt-4o-mini", api_key="sk-test", max_retries=0, base_url="https://api.openai.test/v1",
                      http_async_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))


PAYLOAD = {"alert": {"service": "checkout-api", "title": "5xx spike", "condition": "error-rate"}}


async def test_real_sdk_403_switches_to_next_provider():
    providers = [ProviderSpec("openai", openai_returning(403), "gpt-4o-mini"),
                 ProviderSpec("mock", HeuristicChatModel(), "iar-heuristic-v1")]
    router = LLMRouter(settings(), providers=providers)
    result, meta = await router.structured("classify", "classify", PAYLOAD, Classification, Budget.from_settings(settings()))
    assert meta["provider"] == "mock"
    assert meta["attempts"][0] == {"provider": "openai", "outcome": "403 Forbidden -> switching provider"}
    assert result.affected_service == "checkout-api"
    # the 403 opened the circuit: the next call skips openai without hitting the vendor
    _, meta2 = await router.structured("classify", "classify", PAYLOAD, Classification)
    assert meta2["attempts"][0]["outcome"].startswith("skipped (circuit open: 403")
    assert (await router.status())["circuits"]["openai"] == "403 Forbidden"


async def test_simulated_403_chain_reaches_the_mock():
    s = Settings(llm_providers="openai,anthropic,mock", llm_simulate_errors="openai:403,anthropic:403")
    router = LLMRouter(s)  # built from settings: no keys needed when simulated
    assert router.provider_names == ["openai", "anthropic", "mock"]
    _, meta = await router.structured("classify", "classify", PAYLOAD, Classification)
    assert [a["provider"] for a in meta["attempts"]] == ["openai", "anthropic", "mock"]
    assert meta["provider"] == "mock"


async def test_transient_error_also_falls_back_with_short_circuit():
    providers = [ProviderSpec("openai", openai_returning(503), "gpt-4o-mini"),
                 ProviderSpec("mock", HeuristicChatModel(), "iar-heuristic-v1")]
    router = LLMRouter(settings(), providers=providers)
    _, meta = await router.structured("classify", "classify", PAYLOAD, Classification)
    assert meta["provider"] == "mock"
    assert meta["attempts"][0]["outcome"] == "failed (503)"


async def test_unparseable_output_falls_back():
    bad = FakeListChatModel(responses=["this is not json"])
    providers = [ProviderSpec("anthropic", bad, "fake"), ProviderSpec("mock", HeuristicChatModel(), "iar-heuristic-v1")]
    router = LLMRouter(settings(), providers=providers)
    _, meta = await router.structured("classify", "classify", PAYLOAD, Classification)
    assert meta["attempts"][0]["outcome"] == "unparseable output"
    assert meta["provider"] == "mock"


async def test_all_providers_failing_raises():
    providers = [ProviderSpec("openai", openai_returning(403), "gpt-4o-mini")]
    router = LLMRouter(settings(), providers=providers)
    with pytest.raises(AllProvidersFailedError):
        await router.structured("chat_answer", "answer", {"q": "x"}, ChatAnswer)


async def test_first_healthy_provider_wins():
    good = FakeListChatModel(responses=['{"answer": "from the primary"}'])
    providers = [ProviderSpec("openai", good, "fake"), ProviderSpec("mock", HeuristicChatModel(), "iar-heuristic-v1")]
    res, meta = await LLMRouter(settings(), providers=providers).structured("chat_answer", "answer", {}, ChatAnswer)
    assert (res.answer, meta["provider"]) == ("from the primary", "openai")


def test_extract_status_walks_exception_chain():
    class Resp:
        status_code = 403

    class VendorError(Exception):
        response = Resp()

    try:
        try:
            raise VendorError("denied")
        except VendorError as inner:
            raise RuntimeError("wrapped") from inner
    except RuntimeError as outer:
        assert extract_status(outer) == 403
    assert extract_status(Exception("403 PERMISSION_DENIED: API key not valid for this project")) == 403
    assert extract_status(TimeoutError()) == 408


def test_providers_without_keys_are_skipped():
    names = [p.name for p in build_providers(Settings(llm_providers="openai,anthropic,google,mock"))]
    assert names == ["mock"]


def test_message_text_handles_content_blocks():
    from iar_common.llm.router import message_text
    assert message_text(AIMessage(content=[{"type": "text", "text": "a"}, {"type": "text", "text": "b"}])) == "ab"
