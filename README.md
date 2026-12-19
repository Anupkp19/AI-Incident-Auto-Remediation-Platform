# AI Incident Auto-Remediation Platform

A multi-agent platform that takes a production alert from any monitoring tool, works out
the root cause with a team of AI agents, proposes a fix with evidence, gets a human's
approval, applies the fix, verifies it and writes the postmortem.

It is built as **eight Python microservices** around **Kafka**, **Redis** and
**PostgreSQL + pgvector**, with the agent workflows written in **LangGraph** and every LLM
call routed through **LangChain** with automatic **provider fallback when a vendor returns
403** (or any other failure). Alerts keep the full context their monitoring tool sends
(owner, runbook, metrics, last deploy, log lines), and an alert storm from a cascading
failure is deduplicated in Redis into one incident.

```
alert ─▶ ingestion ─▶ Kafka ─▶ orchestrator ─▶ executor (LangGraph triage, parallel agents)
                                    │                      │ low confidence / risky
                                    ▼                      ▼
                                ticketing ◀──────── critic (LangGraph critic ⇄ refiner loop)
                                    ▲                      │ approved
                                    │                      ▼
                                 iar-chat  ── human approval token ──▶ actuator ─▶ verify ─▶ resolved
```

> **The demo needs no API keys.** The LLM chain ends with a deterministic offline
> provider (`mock`). By default the demo also simulates OpenAI and Anthropic answering
> **403 Forbidden**, so you can watch the router switch providers. Add real keys in `.env`
> to use real models (see [LLM providers](#llm-providers-and-the-403-fallback)).

---

## Contents

1. [Quick start](#quick-start)
   - [Run on GitHub Codespaces](#run-on-github-codespaces)
2. [What the demo shows](#what-the-demo-shows)
3. [Architecture](#architecture)
4. [How it maps to the system diagram](#how-it-maps-to-the-system-diagram)
5. [Services and APIs](#services-and-apis)
   - [Rich alert context](#rich-alert-context)
   - [Alert dedup in Redis: one incident per alert storm](#alert-dedup-in-redis-one-incident-per-alert-storm)
   - [Incident IDs: time-ordered UUIDs (UUIDv7)](#incident-ids-time-ordered-uuids-uuidv7)
6. [LLM providers and the 403 fallback](#llm-providers-and-the-403-fallback)
7. [Configuration](#configuration)
8. [Running it](#running-it)
   - [Docker Compose (demo)](#docker-compose-demo)
   - [Docker Compose (production profile)](#docker-compose-production-profile)
   - [Kubernetes](#kubernetes)
   - [Local development and tests](#local-development-and-tests)
   - [Python packaging: uv and Poetry](#python-packaging-uv-and-poetry)
9. [Makefile reference](#makefile-reference)
10. [Sending your own alerts](#sending-your-own-alerts)
11. [Connecting real systems](#connecting-real-systems)
12. [Observability](#observability)
13. [Security model](#security-model)
14. [Repository layout](#repository-layout)
15. [Troubleshooting](#troubleshooting)

---

## Quick start

Requirements: Docker 24+ with the Compose plugin (v2.20+), GNU make, ~4 GB free RAM.
For local development and tests you also need [uv](https://docs.astral.sh/uv/) 0.8 or newer
(Poetry 2 is optional: `make poetry-check` uses it if it is installed and otherwise runs it through uv).
Nothing in this repository uses pip.

```bash
git clone https://github.com/Anupkp19/AI-Incident-Auto-Remediation-Platform.git
cd AI-Incident-Auto-Remediation-Platform
make demo
```

`make demo` builds the eight images, starts Postgres (pgvector), Redis, Kafka (KRaft) and
the services, waits until every container is healthy, then runs `scripts/demo.py`
inside the Compose network. The first build takes a few minutes; later runs take seconds.

Then open:

| URL | What |
|---|---|
| http://localhost:8002/ | Live incident dashboard (orchestrator) |
| http://localhost:8001/docs | Alert ingestion API (Swagger) |
| http://localhost:8007/docs | IAR Chat and approval API |
| http://localhost:800X/docs | Every service has OpenAPI docs on its port |

Re-run only the scripted demo with `make demo-run`. Stop with `make down`, wipe
everything with `make clean`.

### Run on GitHub Codespaces

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/Anupkp19/AI-Incident-Auto-Remediation-Platform)

No local setup needed: the repository has a dev container (`.devcontainer/`) with Python 3.12,
Docker with Compose (docker-in-docker), uv and Poetry.

1. On the repository page choose **Code → Codespaces → New codespace**, or use the badge above.
   The config asks for at least **4 cores and 8 GB of memory**, because the demo runs Kafka,
   Postgres, Redis and eight services at once; smaller machines are not offered.
2. Wait for the setup to finish. The image already has uv, and the setup script installs Poetry and
   creates `.venv` from `uv.lock`. It ends with a "Ready" message in the creation log.
3. In the terminal run:

   ```bash
   make demo
   ```

   The first build takes a few minutes. When the stack is up, the dashboard opens from port
   **8002**. All service ports (8001–8008) are listed with names in the **Ports** tab, so you can open
   any service's `/docs` page from there.
4. `make test` runs the test suite without Docker. `make down` stops the stack.

Free GitHub accounts get a monthly allowance of Codespaces core-hours, and a 4-core machine uses
it four times as fast as one with 1 core. Stop the codespace when you are done (**Codespaces → Stop**)
so that it does not use up the allowance; it also stops by itself after a period of inactivity.

The same config works locally with VS Code's **Dev Containers: Reopen in Container**.

If a codespace opens in a **recovery container** (the terminal says `docker: command not found`), the
dev container failed to build. Delete that codespace and create a new one from the latest `main`, or
pull the latest code in it and run **Codespaces: Full Rebuild Container** from the Command Palette.
The build log is in `/workspaces/.codespaces/.persistedshare/creation.log`.

## What the demo shows

The script fires four realistic production alerts, each from a different vendor format,
plus a duplicate:

| Alert | Source format | What is really wrong (simulated estate) | Expected outcome |
|---|---|---|---|
| checkout-api 5xx spike | PagerDuty | Deploy v2.14.0 18 min earlier introduced `KeyError: 'currency'` | High confidence → **rollback** proposed, approved, verified, resolved |
| payments-service OOMKilled | Datadog | Unbounded cache from commit `7be21d0` | Medium confidence → **critic** asks for `query_code` → confidence rises → **restart + raise memory limit** → resolved |
| inventory-service pool exhausted | Alertmanager | Feature flag `inventory.bulk-sync-v2` switched on 32 min earlier | **Flag reverted** → resolved |
| auth-service intermittent 502 | CloudWatch | One pod sits on a node whose conntrack table is full; nothing the AI can see correlates | Critic runs 3 rounds, confidence stays low → **escalated to on-call** → on-call finds the node problem, proposes a **rolling restart**, approves it → verified, resolved |
| checkout-api page re-fired 5 times | PagerDuty | Alert storm from the same failure | **Deduplicated** in Redis on hash(env, service, condition): one incident, alert count 6 |

Each alert is a full vendor payload of about 2 KB: labels, owner team, region and cluster,
runbook and dashboard links, the query and value that fired, a metrics snapshot, the last
deploy and a few log lines (see [Rich alert context](#rich-alert-context)).

For each incident it prints the owner and context, root cause, evidence, recommended action, critic trace
and the **LLM provider path**, for example:

```
IAR-100  checkout-api  [P1]  status=AWAITING_APPROVAL  alerts=2  confidence=0.95
  root cause : Regression introduced by deployment v2.14.0 of checkout-api (...)
  action     : deploy_service {'operation': 'rollback', 'to_version': 'v2.13.4'} risk=medium
  LLM path   : mock
  fallback   : openai:403 Forbidden -> switching provider
  fallback   : anthropic:403 Forbidden -> switching provider
  fallback   : openai:skipped (circuit open: 403 Forbidden)
```

It then chats with the checkout incident in IAR Chat ("what changed in deployments
recently?", "show me the error logs"), approves every proposed action as an on-call
engineer and shows the actuator applying and verifying each fix.

The escalation is kept on purpose: when the evidence does not support a confident root
cause, the platform pages a human instead of guessing. The demo then plays the paged
on-call engineer for the escalated auth-service incident. They ask IAR Chat what is known
and what was ruled out, find the cause outside the AI's tools (a node with a full
conntrack table), and propose a rolling restart with `POST /incidents/{id}/actions`. That
fix goes through the same gate as the AI's proposals: approval, the signed approval token
and safety checks in the actuator, a per-target lock, and verification before the incident
is resolved. The resolution is saved to memory, so a similar alert later can be matched to it.

The run ends with **4 of 4 incidents resolved**, one of them after escalation, then a
postmortem and the ticket correspondence (triage, critic review, escalation, commands to
run, approval, execution, resolution).

## Architecture

Full walkthrough with diagrams: **[docs/architecture.md](docs/architecture.md)**.

| Service | Port | Responsibility | Talks to |
|---|---|---|---|
| **ingestion** | 8001 | Webhooks from PagerDuty, Datadog, CloudWatch, Alertmanager, Zenduty or a generic schema. Normalizes, deduplicates (Redis), persists, publishes with an outbox for zero data loss. | Postgres, Redis, Kafka |
| **orchestrator** | 8002 | Correlates alerts into incidents, opens tickets, sets SLA deadlines, routes to priority topics, SLA watchdog, resolution, dashboard, stats. | Postgres, Redis, Kafka, ticketing, tools |
| **executor** | 8003 | **LangGraph phase 1**: memory → classify → validate → parallel specialist agents (fan-out) → context compaction → synthesis → routing. | Kafka, tools, ticketing, LLM router |
| **critic** | 8004 | **LangGraph phase 2**: critic ⇄ refiner loop with evidence gathering, cycle detection and a supervisor; approves or escalates. | Kafka, tools, ticketing, LLM router |
| **tools** | 8005 | The agents' read-only tools (metrics, logs, deployments, flags, code, k8s) and the RAG knowledge base (runbooks + past incidents in pgvector). Serves the simulated estate in demo mode, Prometheus/Loki/GitHub in live mode. | Postgres, Redis |
| **ticketing** | 8006 | Tickets and correspondence, on-call paging, Slack notifications, optional Jira mirror. | Postgres, Slack, Jira |
| **iar-chat** | 8007 | IAR Chat agent (LangGraph), **human approval gate**, postmortems. | Postgres, actuator, orchestrator, tools |
| **actuator** | 8008 | The only service that changes infrastructure. Verifies approval tokens, per-target locks, idempotency, audit, post-change verification. Simulator or Kubernetes backend. | tools / Kubernetes API |

Shared code lives in `libs/common/iar_common` (config, models, Kafka bus, DB, memory,
locks, approval tokens, LLM router, prompts).

**Infrastructure**

* **Kafka** (KRaft, no ZooKeeper): `alerts.normalized`, `incidents.p1|p2|p3`,
  `incidents.critic`, each with a `.dlq` dead-letter topic. Consumers commit after
  processing (at-least-once) and park poison messages in the DLQ after 3 attempts.
* **Redis**: alert dedup windows (one incident per alert storm), correlation windows, distributed locks, LLM circuit breakers
  (shared by all replicas), short-term agent memory.
* **PostgreSQL 16 + pgvector**: alerts, incidents, timeline, decision log, long-term
  memory, proposed actions, audit, tickets, chat, postmortems, and the vector stores.

## How it maps to the system diagram

| Diagram / notes | Where it lives |
|---|---|
| Monitoring sources (PagerDuty, Datadog, CloudWatch, Zenduty …) | `services/ingestion/ingestion/normalizers.py` |
| Alert standardization + dedup on hash(env, service, condition) | `NormalizedAlert.fingerprint`, `iar_common/dedup.py` (sliding, capped Redis window), `ingestion/main.py` |
| Queue / priority lanes, P1 isolated | Kafka `incidents.p1/p2/p3`, `executor-p1` Deployment in the prod overlay |
| Orchestrator agent + specialist workers in parallel | `executor/graph.py` (`Send` fan-out) |
| Tools per specialist, tool isolation | `SPECIALIST_TOOLS` in `executor/graph.py`, `services/tools` |
| RAG over runbooks, similar past incidents | `tools/knowledge.py` (pgvector, HNSW) |
| Phase 2 critic in the background, keeps pushing commands to the ticket | `critic/main.py`, `command_for()` in `iar_common/formatting.py` |
| Loop limits, convergence criteria, cycle detection, supervisor | `critic/graph.py` |
| Working memory compaction, rolling summarization | `compact_context` in `executor/graph.py`, `_summarize_if_needed` in `iar_chat/main.py` |
| Short-term / long-term / episodic memory, decision log, importance + decay | `iar_common/memory.py`, `db/migrations/001_init.sql` |
| Unique, time-ordered incident IDs | UUIDv7 from `iar_common/ids.py`, `db/migrations/002_uuidv7_ids.sql` |
| Budgets (steps, tool calls, LLM calls, tokens) | `iar_common/llm/budget.py` |
| JIRA ticket and correspondence | `services/ticketing` (+ optional Jira mirror) |
| IAR Chat for the on-call engineer | `services/iar-chat` |
| MCP-style action tools: `deploy_service`, `modify_infra`, `update_database` | `services/actuator` (+ `toggle_feature_flag`) |
| Human approval before any change | HMAC tokens in `iar_common/approval.py`, enforced by the actuator |
| SLA: P1 90 s, P2 5 min, P3 15 min time-to-first-action | `SLA_SECONDS`, orchestrator SLA watchdog, `iar_ttfa_seconds` histogram |
| Escalation to on-call | critic supervisor, SLA watchdog → `POST /oncall/page` |

## Services and APIs

Every service exposes `GET /healthz` (liveness), `GET /readyz` (dependencies),
`GET /metrics` (Prometheus) and `GET /docs` (OpenAPI).

**ingestion :8001**
* `POST /v1/alerts/{source}` – source is `pagerduty`, `datadog`, `cloudwatch`, `alertmanager`, `zenduty` or `generic`. Optional header `X-IAR-Signature: sha256=<hmac>` when `WEBHOOK_SECRET` is set. Bodies up to `MAX_ALERT_BODY_BYTES` (1 MiB) and `MAX_ALERTS_PER_REQUEST` (500); above that HTTP 413.
* `GET /v1/alerts/{alert_id}`, `GET /v1/sources`
* `GET /v1/dedup/{fingerprint}` – the open Redis dedup window: first alert, count, first and last seen, seconds until it closes

**orchestrator :8002**
* `GET /` dashboard · `GET /incidents?status=` · `GET /incidents/{id}` (with timeline, actions, decisions)
* `POST /incidents/{id}/resolve` `{"resolution": "...", "resolved_by": "..."}` · `POST /incidents/{id}/escalate`
* `GET /stats` (incidents by status, dedup counts, time-to-first-action p99 per severity) · `GET /scaling` (backlog and lag)

**executor :8003 / critic :8004**
* `GET /llm/status` – provider chain and circuit state · executor `GET /lag`

**tools :8005**
* `GET /tools` · `POST /tools/{name}` `{"service": "...", "window_minutes": 60, "query": "..."}`
* `POST /knowledge/incidents` · `POST /knowledge/runbooks/reindex`
* `GET /simulator/scenarios` · `POST /simulator/apply` · `POST /simulator/reset`

**ticketing :8006**
* `POST /tickets` · `GET /tickets` · `GET /tickets/{key}` · `POST /tickets/{key}/comments` · `PATCH /tickets/{key}`
* `POST /notify` · `POST /oncall/page` · `GET /notifications`

**iar-chat :8007**
* `POST /sessions` `{"incident_id": "...", "user": "..."}` · `POST /sessions/{sid}/messages` `{"message": "..."}` · `GET /sessions/{sid}`
* `GET /incidents/{id}/actions` · `POST /incidents/{id}/actions` – on-call proposes a fix, e.g. for an escalated incident: `{"tool": "modify_infra", "target": {"name": "auth-service"}, "params": {"operation": "rolling_restart"}, "rationale": "...", "proposed_by": "..."}`; it then waits for approval like any AI proposal
* `POST /incidents/{id}/actions/{action_id}/approve` `{"approved_by": "..."}` · `.../reject` `{"rejected_by": "...", "reason": "..."}`
* `POST /incidents/{id}/postmortem`

**actuator :8008**
* `POST /actions/execute` `{"action_id": "...", "approval_token": "..."}` (called by iar-chat) · `GET /tools` · `GET /audit`

### Rich alert context

Monitoring tools send much more than a title, and the platform keeps it. Each normalizer
maps its vendor's fields onto one `AlertContext` (`iar_common/models.py`):

| Field | Examples of where it comes from |
|---|---|
| `region`, `cluster`, `namespace`, `host` | Datadog tags, Alertmanager labels, the CloudWatch alarm ARN, PagerDuty custom details |
| `team`, `owner`, `tier` | tags and labels, PagerDuty teams, `Team:` / `Owner:` lines in a CloudWatch alarm description |
| `runbook_url`, `dashboard_url`, `source_url`, `links` | annotations, Datadog `snapshot` / `link`, PagerDuty `html_url`, links written in the description |
| `query`, `threshold`, `value` | Datadog `alert_query` / `alert_status`, Prometheus `generatorURL` and annotations, the CloudWatch trigger and its recent datapoints |
| `metrics` | a snapshot of related numbers (JSON objects, or JSON strings in Alertmanager annotations) |
| `recent_deploy` | the last deploy the monitoring tool knows of |
| `log_excerpt`, `affected_endpoints`, `customer_impact` | a few log lines, the routes hit, what users see |
| `extra` | vendor fields with no slot above (AWS account, Datadog scope ...) |

Where it is used:

* **Stored:** `alerts.context` and `alerts.annotations` keep what each alert sent;
  `incidents.context` keeps the merged context of every alert grouped into the incident
  (newer values and metrics win, log lines are appended). `GET /incidents` adds `team`,
  `region` and `runbook_url`; `GET /incidents/{id}` and `GET /v1/alerts/{id}` return it all.
* **Tickets and pages:** the ticket description lists where it runs, the owner, the
  customer impact, the value that fired, metrics, the last deploy, log lines and the
  runbook and dashboard links. Pages go to the owner team's channel (`#oncall-<team>`)
  with the runbook link.
* **AI prompts:** triage (classify, specialists, synthesis), the critic and IAR Chat see a
  compact `context` block. The prompts treat it as a hint to corroborate with live tool
  evidence, never as proof on its own.
* **Dashboard:** a Team / region column and the context in the incident detail.

Everything is bounded so a big payload cannot blow the agents' token budget: 20 log lines
and links, 30 metrics and 500 characters per value are kept, and prompts get the newest 8
log lines. Webhook bodies above `MAX_ALERT_BODY_BYTES` (1 MiB) or with more than
`MAX_ALERTS_PER_REQUEST` (500) alerts get HTTP 413, chunked uploads included. The
Kubernetes ingress allows 2 MiB, above that limit. Accepted body sizes are in the
`iar_alert_payload_bytes` histogram. The samples in `scripts/samples/` are full examples
of each vendor's format (about 1 to 3 KB each).

### Alert dedup in Redis: one incident per alert storm

A cascading failure rarely sends one alert. The broken dependency makes the same monitor
fire again every evaluation interval, often from several tools at once. Without dedup each
page would open its own incident, start its own triage and page on-call again.

The ingestion service deduplicates in Redis on a **fingerprint = sha256(environment +
service + condition)** (`NormalizedAlert.fingerprint`). Vendor, title and severity are not
part of it, and the environment is, so a staging storm never swallows a production alert.

| Redis key | Holds |
|---|---|
| `dedup:<fingerprint>` | id of the first alert of the storm, set with `SET NX EX`, so replicas agree on one first alert |
| `dedup:<fingerprint>:meta` | hash with `first_seen`, `last_seen`, `count` |

How the window behaves:

* **First alert** wins `SET NX` and opens the incident as usual.
* **Every repeat** is still stored in Postgres and published, marked `duplicate=true` with
  `dedup_of=<first alert>` and a running `dedup_count`. The orchestrator adds it to the open
  incident (alert count, timeline entry, severity upgrade if higher). Nothing is dropped.
* **The window slides:** each repeat pushes the expiry out by `DEDUP_TTL_SECONDS` (900), so
  the storm stays one incident for as long as it keeps firing.
* **The window is capped** at `DEDUP_MAX_WINDOW_SECONDS` (3600) after the first alert, so a
  condition that never clears still surfaces a fresh alert from time to time.
* **Resolving the incident closes the window:** the orchestrator deletes the fingerprints of
  that incident's alerts, so the same failure returning after a fix opens a new incident.
* Different services hurt by the same cascade keep their own windows and incidents; the
  orchestrator's correlation then groups alerts per service, and triage looks across them.

Redis runs with `--maxmemory-policy noeviction` (Compose and the Kubernetes demo
infrastructure), so it never silently drops an open window. Try it on a running stack:

```bash
make alert-storm SOURCE=pagerduty COUNT=50   # 1 accepted, 49 deduplicated, then the window
make dedup-keys                              # open windows with their count and time left
curl localhost:8001/v1/dedup/<fingerprint>   # first alert, count, first/last seen, closes in
```

Metrics: `iar_alerts_deduplicated_total{source}` and `iar_alert_storm_size` (alerts per
window when a repeat arrives).

### Incident IDs: time-ordered UUIDs (UUIDv7)

Every incident ID (and every alert, proposed action and chat session ID) is a
**UUID version 7** ([RFC 9562](https://www.rfc-editor.org/rfc/rfc9562)), for example
`01a26fcb-e544-7124-b108-4111ee96ff27`:

| Bits | Meaning |
|---|---|
| 48 | Unix time in milliseconds when the ID was made |
| 4 | version `7` (the 13th hex digit) |
| 12 | counter: IDs made in the same millisecond by one process still go up |
| 2 | RFC 9562 variant |
| 62 | random, so IDs from different pods never collide in practice |

So IDs are unique, sort in creation order (as text and as Postgres `uuid`), keep new rows
at the end of each primary-key index, and carry their own creation time:

```python
from iar_common.ids import new_id, uuid7_time
iid = new_id()            # '01a26fcb-e544-7124-...'
uuid7_time(iid)           # datetime(2026, 12, 13, 14, 26, 3, 204000, tzinfo=UTC)
```

```sql
SELECT id, iar_uuid_v7_time(id) AS created FROM incidents ORDER BY id;   -- newest last
SELECT iar_uuid_v7();                                                    -- mint one in SQL
```

The generator lives in `libs/common/iar_common/ids.py` (the standard library only adds
`uuid.uuid7()` in Python 3.14). Migration `db/migrations/002_uuidv7_ids.sql` adds the two
SQL helpers, makes `iar_uuid_v7()` the default for `proposed_actions.id`, and adds a
`CHECK` that new incident IDs are version 7. The check is `NOT VALID`, so a database that
already holds older version 4 IDs still migrates; only new rows are checked. Human-facing
ticket keys such as `IAR-100` are separate and unchanged.

## LLM providers and the 403 fallback

The chain is set by `LLM_PROVIDERS` (default `openai,anthropic,google,mock`). It is built
with LangChain as

```python
(guard(openai) | parse).with_fallbacks([guard(anthropic) | parse, guard(google) | parse, guard(mock) | parse],
                                       exceptions_to_handle=(ProviderError,))
```

| Vendor response | What the router does |
|---|---|
| **403 Forbidden** (key not allowed, region blocked, model not enabled …) | Records it, opens that provider's circuit for 300 s **in Redis** (all replicas stop calling it), switches to the next provider immediately |
| 429 / 5xx / timeout | Opens a 30 s circuit, switches provider |
| Output that does not match the schema | Switches provider |
| Every provider failed | Graph nodes degrade to deterministic extraction or escalate to a human |

Providers without an API key are skipped. Vendor SDK retries are disabled so a 403 is
never retried against the same vendor. Each incident stores the providers that served it
(`llm_providers`) and every fallback hop (`triage_completed` timeline event).

**Use real models**

```bash
cp .env.example .env
# set OPENAI_API_KEY / ANTHROPIC_API_KEY / GOOGLE_API_KEY (any subset)
# set LLM_SIMULATE_ERRORS=        (empty) so the real vendors are called
make up && make demo-run
```

**Watch a real 403 fallback**: put an invalid or restricted OpenAI key first and a valid
Anthropic key second; triage will show `openai:403 Forbidden -> switching provider`.

**Simulate errors** without keys: `LLM_SIMULATE_ERRORS=openai:403,anthropic:429`.

Any OpenAI-compatible endpoint (Groq, Together, vLLM, Ollama …) can be added with
`OPENAI_COMPATIBLE_BASE_URL` / `_API_KEY` / `_MODEL` and `openai_compatible` in
`LLM_PROVIDERS`.

## Configuration

All services read the same environment variables (`libs/common/iar_common/config.py`).
`.env.example` lists the common ones.

| Variable | Default | Meaning |
|---|---|---|
| `LLM_PROVIDERS` | `openai,anthropic,google,mock` | Fallback order |
| `LLM_SIMULATE_ERRORS` | demo: `openai:403,anthropic:403` | Make providers act as if the vendor returned that status |
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GOOGLE_API_KEY` | empty | Provider keys (missing key → provider skipped) |
| `OPENAI_MODEL`, `ANTHROPIC_MODEL`, `GOOGLE_MODEL` | `gpt-4o-mini`, `claude-sonnet-5-5`, `gemini-2.0-flash` | Model names |
| `LLM_FORBIDDEN_COOLDOWN_SECONDS` / `LLM_TRANSIENT_COOLDOWN_SECONDS` | 300 / 30 | Circuit-breaker windows |
| `EMBEDDING_PROVIDER` | `hash` | `hash` (offline) or `openai` |
| `CONFIDENCE_THRESHOLD` | 0.8 | Below this the critic reviews the triage |
| `CRITIC_MAX_ITERATIONS` | 3 | Critic loop limit before escalation |
| `AGENT_MAX_STEPS`, `AGENT_MAX_TOOL_CALLS`, `AGENT_MAX_LLM_CALLS`, `AGENT_CONTEXT_TOKEN_BUDGET` | 12, 12, 15, 6000 | Per-incident budgets |
| `EXECUTOR_TOPICS` | `incidents.p1,incidents.p2,incidents.p3` | Which priority lanes an executor consumes |
| `MAX_ALERT_BODY_BYTES` / `MAX_ALERTS_PER_REQUEST` | 1048576 / 500 | Largest webhook body and most alerts per request (HTTP 413 above) |
| `DEDUP_TTL_SECONDS` | 900 | Quiet time that closes a dedup window; each repeat of the alert slides it |
| `DEDUP_MAX_WINDOW_SECONDS` | 3600 | Longest a dedup window can stay open after the first alert |
| `CORRELATION_WINDOW_SECONDS` | 600 | One open incident per (env, service) within this window |
| `APPROVAL_SECRET` / `APPROVAL_TTL_SECONDS` | – / 900 | HMAC key and lifetime of approval tokens (**set a long random secret in prod**) |
| `AUTO_REMEDIATE_LOW_RISK` | false | Let the platform approve its own low-risk reversible actions at ≥ 0.9 confidence |
| `ACTUATOR_BACKEND` | `simulator` | `simulator` or `kubernetes` |
| `TOOLS_BACKEND` | `simulator` | `simulator` or `live` (Prometheus, Loki, GitHub) |
| `PROMETHEUS_URL`, `LOKI_URL`, `GITHUB_TOKEN`, `GITHUB_REPO_MAP` | empty | Live tool backends |
| `SLACK_WEBHOOK_URL`, `JIRA_BASE_URL`, `JIRA_EMAIL`, `JIRA_API_TOKEN`, `JIRA_PROJECT_KEY` | empty | Notifications and Jira mirroring |
| `WEBHOOK_SECRET` | empty | HMAC verification of inbound alert webhooks |
| `DATABASE_URL`, `REDIS_URL`, `KAFKA_BOOTSTRAP_SERVERS` | local defaults | Infrastructure |
| `LOG_FORMAT` | `json` (`console` in the demo) | Structured logs |

## Running it

### Docker Compose (demo)

```bash
make demo          # build + up + scripted demo
make up            # just the stack
make ps            # status
make logs S=critic # follow one service
make demo-run      # run the demo again (it resets the simulated estate first)
make down          # stop, keep data
make clean         # stop and delete volumes and images
```

Ports on the host: services 8001–8008, Postgres 5432, Redis 6379, Kafka 29092. Change
them in `.env` (`POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_EXTERNAL_PORT`) if they clash.

Behind a TLS-intercepting corporate proxy, pass its CA to the build:
`make demo EXTRA_CA_CERT=/path/to/ca.pem` (used as a BuildKit secret, never stored in an image layer).

### Docker Compose (production profile)

```bash
cp .env.example .env    # set real keys, APPROVAL_SECRET, POSTGRES_PASSWORD; LLM_SIMULATE_ERRORS is forced empty
make build-prod         # multi-arch images with SBOM and provenance (PUSH=1 IAR_REGISTRY=ghcr.io/you to push)
make prod-up
```

`docker-compose.prod.yml` turns off simulated errors, switches to JSON logs, adds
resource limits and log rotation, runs 3 executor and 2 critic replicas (Kafka consumer
groups share the work), and stops publishing database ports.

### Kubernetes

Manifests are plain Kustomize under `deploy/k8s`:

```
deploy/k8s/base              8 Deployments + Services, ConfigMap, ServiceAccounts/RBAC,
                             NetworkPolicies (default deny), PDBs, HPAs, Ingress, migration Job
deploy/k8s/overlays/demo     single replicas + in-cluster Postgres(pgvector)/Redis/Kafka
                             StatefulSets, topic Job, demo CronJob, simulated 403s
deploy/k8s/overlays/prod     managed Postgres/Redis/Kafka, ExternalSecret, dedicated P1
                             executor pool + PriorityClass, KEDA lag autoscaling, TLS ingress,
                             Kubernetes actuator backend + target-namespace RBAC
```

Every pod runs as non-root with a read-only root filesystem, no Linux capabilities,
`RuntimeDefault` seccomp, startup/liveness/readiness probes, resource requests and
limits, and an init container that waits until the schema migration has run. The
namespace enforces the `restricted` Pod Security Standard.

**Local cluster with kind**

```bash
make kind-demo      # kind cluster + load images + apply overlays/demo + run the demo Job
kubectl -n iar get pods
kubectl -n iar port-forward svc/orchestrator 8002:8002   # dashboard
make kind-delete
```

**Any cluster**

```bash
make k8s-render K8S_OVERLAY=prod     # inspect
make k8s-validate                    # kubeconform both overlays
make build-prod PUSH=1 IAR_REGISTRY=registry.example.com/iar
make k8s-deploy K8S_OVERLAY=prod
```

Before using the prod overlay, edit `overlays/prod/kustomization.yaml` (registry, hosts,
Redis/Kafka endpoints), point `external-secret.yaml` at your secret store, install
KEDA and the External Secrets Operator, and add a RoleBinding in
`actuator-targets.yaml` for every namespace the platform may remediate.

### Local development and tests

```bash
make dev     # uv sync: .venv with every workspace package + pytest + ruff, from uv.lock
make test    # 64 tests: normalizers and rich alert context, body size limits, Redis
             # dedup windows (storm, slide, cap, release),
             # 403 fallback with a real ChatOpenAI client, LangGraph triage/critic/chat
             # flows, UUIDv7 IDs, approval tokens, manifest checks. No Docker needed.
make lint
```

Run one service against the Compose infrastructure:

```bash
make up && docker compose stop executor
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 TOOLS_URL=http://localhost:8005 \
  TICKETING_URL=http://localhost:8006 LLM_SIMULATE_ERRORS=openai:403,anthropic:403 \
  uv run --package iar-executor uvicorn executor.main:app --port 8003 --reload
```

### Python packaging: uv and Poetry

The repository is a **uv workspace** of nine **Poetry projects**:

| Package | Folder | Python module |
|---|---|---|
| `iar-common` (extra `llm` adds the LangChain provider SDKs) | `libs/common` | `iar_common` |
| `iar-ingestion`, `iar-orchestrator`, `iar-executor`, `iar-critic`, `iar-tools`, `iar-ticketing`, `iar-actuator` | `services/<name>` | `<name>` |
| `iar-chat` | `services/iar-chat` | `iar_chat` |

* Every package has its own `pyproject.toml` with its dependencies in the standard `[project]`
  table and **poetry-core** as the build backend, so a wheel can be built from any of them with
  `uv build` or `poetry build`.
* **uv** is the package manager: the root `pyproject.toml` declares the workspace and the dev tools,
  and one `uv.lock` pins every third-party version for all services. Services depend on
  `iar-common`, which uv resolves from the workspace and Poetry from its path.
* The Docker build installs uv from Astral's official image and runs `uv sync --frozen --no-dev
  --package iar-<service> --no-editable`. uv builds the wheels for `iar-common` and the service and
  installs them into `/opt/venv` with the locked versions. The runtime image gets only that
  virtualenv plus `data/` and `db/`, without the source tree.

Everyday commands:

```bash
make dev            # uv sync --all-packages --frozen
make lock           # after you add or change a dependency in any pyproject.toml
make lock-check     # CI: fails if uv.lock is stale
make wheels         # dist/*.whl for all nine packages (poetry-core)
make poetry-check   # poetry check on every package
uv add --package iar-tools rapidfuzz   # add a dependency to one service and relock
```

The Dockerfile pulls uv from `astral/uv:<version>` on Docker Hub. To use GitHub's registry
instead, pass `--build-arg UV_IMAGE=ghcr.io/astral-sh/uv:0.11.32`.

## Makefile reference

| Target | What it does |
|---|---|
| `make demo` | Build, start, run the end-to-end demo |
| `make demo-run` / `make demo-local` | Run the demo again in Compose / from the host |
| `make up`, `down`, `clean`, `ps`, `logs S=…`, `restart S=…` | Stack control |
| `make build` | Build all eight images (`$(IAR_REGISTRY)/<service>:$(IAR_VERSION)`) |
| `make build-prod [PUSH=1] [PLATFORMS=…]` | Multi-arch production build with SBOM and provenance |
| `make push` | Push the local images |
| `make prod-up`, `prod-down` | Production Compose profile |
| `make dev`, `test`, `lint` | uv environment, tests, lint |
| `make lock`, `lock-check` | Update or verify `uv.lock` |
| `make wheels`, `poetry-check` | Build every package's wheel (poetry-core), validate the Poetry metadata |
| `make k8s-render`, `k8s-validate`, `k8s-deploy`, `k8s-delete` | Kustomize |
| `make kind-demo`, `kind-delete` | Local Kubernetes demo |
| `make fire-alert SOURCE=datadog` | Send a sample alert from `scripts/samples/` |
| `make alert-storm SOURCE=… COUNT=…` | Re-fire one alert N times and show its Redis dedup window |
| `make dedup-keys` | List open Redis dedup windows with count and time left |
| `make help` | List everything |

## Sending your own alerts

```bash
make fire-alert SOURCE=generic
curl -X POST localhost:8001/v1/alerts/generic -H 'content-type: application/json' -d '{
  "service": "checkout-api", "title": "checkout-api p99 latency above 2s", "severity": "critical", "environment": "prod"}'
```

Full sample payloads for every vendor, with labels, owner, runbook, metrics, last deploy and
log lines, are in `scripts/samples/`. Point real webhooks at
`https://<ingress-host>/v1/alerts/<source>`.

The simulated estate knows `checkout-api`, `payments-service`, `inventory-service` and
`auth-service` (`GET :8005/simulator/scenarios`). Any other service is treated as healthy
with no signals, so it ends up escalated, which is the safe outcome.

## Connecting real systems

| To | Set |
|---|---|
| Real LLMs | provider keys, `LLM_SIMULATE_ERRORS=` |
| Prometheus / Loki / GitHub as tool backends | `TOOLS_BACKEND=live`, `PROMETHEUS_URL`, `LOKI_URL`, `GITHUB_TOKEN`, `GITHUB_REPO_MAP=svc=org/repo,...` |
| Kubernetes remediation | `ACTUATOR_BACKEND=kubernetes` (in-cluster service account, RBAC in `deploy/k8s/base/rbac.yaml`) |
| Slack | `SLACK_WEBHOOK_URL` |
| Jira | `JIRA_BASE_URL`, `JIRA_EMAIL`, `JIRA_API_TOKEN`, `JIRA_PROJECT_KEY` (tickets and comments are mirrored) |
| Your runbooks | Markdown files with front matter in `data/runbooks/`, then `POST :8005/knowledge/runbooks/reindex` |

In live mode, deployment history, feature flags and Kubernetes resources still come from
the simulator until you wire your own systems into `services/tools/tools/live.py`.

## Observability

* Prometheus metrics on `/metrics` of every service, including
  `iar_alerts_received_total`, `iar_alert_payload_bytes`, `iar_alerts_deduplicated_total`, `iar_alert_storm_size`, `iar_ttfa_seconds`
  (time to first action per severity), `iar_sla_breaches_total`, `iar_llm_calls_total`,
  `iar_llm_fallbacks_total{provider,reason}`, `iar_llm_latency_seconds`,
  `iar_critic_runs_total`, `iar_approvals_total`, `iar_actions_total`.
* JSON logs (structlog) with `service` and `incident_id` on every line; the incident id
  is propagated between services in the `x-incident-id` header.
* Full per-incident timeline (`GET :8002/incidents/{id}`): every agent step, LLM
  fallback hop, budget usage, decision and action.

## Security model

* Agents only read; the actuator alone can change anything, and only with a valid,
  short-lived human approval token bound to that action.
* Per-target locks, idempotent execution, audit trail, database operations limited to an
  allow-list, post-change verification.
* Optional HMAC verification of inbound webhooks.
* Kubernetes: least-privilege RBAC for the actuator only, no service-account tokens
  elsewhere, default-deny NetworkPolicies, restricted Pod Security, non-root read-only
  containers. Secrets come from a Secret / ExternalSecret, never from the ConfigMap.
* LLM prompts carry incident data inside a `<payload>` block and the system prompt tells
  the model to treat it as data; outputs are schema-validated before use and any action
  outside the allowed tool list is dropped.

## Repository layout

```
libs/common/iar_common/   shared library (config, models, bus, db, memory, LLM router, prompts, migrations)
services/<name>/<module>/ one folder per microservice (FastAPI app in main.py, LangGraph in graph.py)
services/<name>/pyproject.toml  each service is a Poetry project (poetry-core wheel)
pyproject.toml, uv.lock   uv workspace root, dev tools, one lock for every package
db/migrations/            SQL schema (applied by `python -m iar_common.migrate`)
data/runbooks/            runbooks indexed for RAG
data/incidents/           seed incident history for similar-incident search
deploy/k8s/               Kustomize base + demo/prod overlays
deploy/kind/              kind cluster config
scripts/demo.py           end-to-end demo;  scripts/samples/  vendor payloads
tests/                    pytest suite
docs/architecture.md      detailed architecture
.devcontainer/            GitHub Codespaces / dev container (Docker, uv, Poetry, forwarded ports)
Dockerfile                one multi-stage Dockerfile for all services (ARG SERVICE / MODULE)
docker-compose.yml        demo stack;  docker-compose.prod.yml  production overrides
Makefile                  demo, build, production build, k8s, tests
```

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make demo` times out waiting for health | `make logs S=<service>`; Kafka can take ~30 s on first start. Give Docker at least 4 GB RAM. |
| Port already in use | Set `POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_EXTERNAL_PORT` in `.env`, or stop the other process. |
| TLS errors while uv downloads packages during the build | Build behind a proxy: `make build EXTRA_CA_CERT=/path/ca.pem` (passed to uv as `SSL_CERT_FILE`). |
| Codespace opens in a recovery container, `docker: command not found` | The dev container build failed; see [Run on GitHub Codespaces](#run-on-github-codespaces) to rebuild it. |
| `uv sync --frozen` says the lock is out of date | Run `make lock` after editing a `pyproject.toml` and commit `uv.lock`. |
| Every incident shows `LLM path: mock` | Expected in the demo. Add keys and set `LLM_SIMULATE_ERRORS=` to use real models. |
| Real provider still skipped | Check `GET :8003/llm/status`; a 403 keeps its circuit open for 300 s (Redis key `llm:circuit:<provider>`). |
| Demo re-run reuses old incidents | `make demo-run` resets the simulator and the dedup/correlation windows first (demo environment only). |
