"""Central configuration. Every service reads the same environment variables.

Values come from the environment (Docker Compose `.env`, Kubernetes ConfigMap/Secret).
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# Time-to-first-action SLA per priority, in seconds (from the design: P1 90s, P2 5m, P3 15m).
SLA_SECONDS = {"P1": 90, "P2": 300, "P3": 900, "P4": 3600}


def _csv(value: str) -> list[str]:
    return [v.strip() for v in value.split(",") if v.strip()]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore", case_sensitive=False)

    # --- identity ---------------------------------------------------------
    service_name: str = "iar"
    environment: str = Field("demo", description="demo | dev | prod")
    log_level: str = "INFO"
    log_format: str = Field("json", description="json | console")

    # --- infrastructure ---------------------------------------------------
    database_url: str = "postgresql://iar:iar@localhost:5432/iar"
    db_pool_min: int = 1
    db_pool_max: int = 10
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_consumer_concurrency: int = 4

    # --- service discovery --------------------------------------------------
    ingestion_url: str = "http://localhost:8001"
    orchestrator_url: str = "http://localhost:8002"
    tools_url: str = "http://localhost:8005"
    ticketing_url: str = "http://localhost:8006"
    iar_chat_url: str = "http://localhost:8007"
    actuator_url: str = "http://localhost:8008"
    http_timeout_seconds: float = 20.0

    # --- ingestion / dedup / correlation ----------------------------------
    # an alert storm on one (env, service, condition) stays one incident: each repeat slides the
    # dedup window by DEDUP_TTL_SECONDS, up to DEDUP_MAX_WINDOW_SECONDS after the first alert
    dedup_ttl_seconds: int = 900
    dedup_max_window_seconds: int = 3600
    correlation_window_seconds: int = 600
    webhook_secret: str = ""  # optional HMAC secret for inbound webhooks
    # largest webhook body accepted (rich alerts with logs and metrics are a few KB; a grouped
    # Alertmanager notification can carry hundreds of alerts). Bigger bodies get HTTP 413.
    max_alert_body_bytes: int = 1_048_576
    max_alerts_per_request: int = 500

    # --- LLM routing ------------------------------------------------------
    # Ordered provider chain. The first healthy provider wins; on 403 (and other
    # provider failures) the router switches to the next one via LangChain fallbacks.
    llm_providers: str = "openai,anthropic,google,mock"
    llm_timeout_seconds: float = 30.0
    llm_max_concurrency: int = 16
    llm_temperature: float = 0.0
    # 403 trips a long circuit (the key is not allowed: do not keep hammering the vendor)
    llm_forbidden_cooldown_seconds: int = 300
    # 429 / 5xx / timeouts trip a short circuit
    llm_transient_cooldown_seconds: int = 30
    # Demo aid: "openai:403,anthropic:403" makes those providers behave as if the vendor
    # returned that HTTP status, so the fallback path can be shown without real keys.
    llm_simulate_errors: str = ""

    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    anthropic_api_key: str = ""
    anthropic_model: str = "claude-sonnet-5-5"
    google_api_key: str = ""
    google_model: str = "gemini-2.0-flash"
    # Any OpenAI-compatible endpoint (Groq, Together, vLLM, Ollama, Azure-compatible gateways)
    openai_compatible_base_url: str = ""
    openai_compatible_api_key: str = ""
    openai_compatible_model: str = "llama-3.3-70b-versatile"

    embedding_provider: str = Field("hash", description="hash | openai")
    embedding_dim: int = 384
    openai_embedding_model: str = "text-embedding-3-small"

    # --- agent budgets (working-memory management + budgeting) -------------
    agent_max_steps: int = 12
    agent_max_tool_calls: int = 12
    agent_max_llm_calls: int = 15  # ceiling of LLM calls per triage (5 sequential x 3)
    agent_context_token_budget: int = 6000
    confidence_threshold: float = 0.8
    critic_max_iterations: int = 3
    executor_concurrency: int = 4
    executor_topics: str = "incidents.p1,incidents.p2,incidents.p3"

    # --- remediation ------------------------------------------------------
    approval_secret: str = "change-me-in-production"
    approval_ttl_seconds: int = 900
    auto_remediate_low_risk: bool = False
    chat_summarize_every: int = 6  # rolling summarization of the IAR Chat history every N messages
    verify_after_seconds: float = 2.0
    actuator_backend: str = Field("simulator", description="simulator | kubernetes")
    actuator_lock_ttl_seconds: int = 120

    # --- tools backends ---------------------------------------------------
    tools_backend: str = Field("simulator", description="simulator | live")
    prometheus_url: str = ""
    loki_url: str = ""
    github_token: str = ""
    github_repo_map: str = ""  # "checkout-api=org/checkout,payments-service=org/payments"

    # --- notifications / ticketing -----------------------------------------
    slack_webhook_url: str = ""
    jira_base_url: str = ""
    jira_email: str = ""
    jira_api_token: str = ""
    jira_project_key: str = "IAR"

    @property
    def provider_list(self) -> list[str]:
        return _csv(self.llm_providers)

    @property
    def simulated_errors(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for item in _csv(self.llm_simulate_errors):
            name, _, code = item.partition(":")
            if name and code.isdigit():
                out[name.strip()] = int(code)
        return out

    @property
    def executor_topic_list(self) -> list[str]:
        return _csv(self.executor_topics)

    @property
    def repo_map(self) -> dict[str, str]:
        out = {}
        for item in _csv(self.github_repo_map):
            k, _, v = item.partition("=")
            if k and v:
                out[k.strip()] = v.strip()
        return out


@lru_cache
def get_settings() -> Settings:
    return Settings()
