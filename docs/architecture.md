# Architecture

This document walks through the platform the way an alert travels through it, then covers
the cross-cutting parts: LLM routing with provider fallback, memory, safety and scaling.
The design follows the system diagram and notes in *Multi-Agent Systems and Memory*
(the PDF this project was built from) and the components listed on the project page.

## 1. System diagram

```mermaid
flowchart LR
  subgraph Sources["Monitoring sources"]
    PD[PagerDuty] & DD[Datadog] & CW[CloudWatch] & AM[Prometheus Alertmanager] & ZD[Zenduty]
  end

  subgraph Ingest["ingestion :8001"]
    N[Normalize to one schema] --> D{Dedup<br/>Redis SET NX, sliding window<br/>hash env+service+condition}
    D --> PG1[(alerts table<br/>outbox)]
  end

  Sources -->|webhooks| N
  PG1 -->|publish / outbox relay| K1[[Kafka alerts.normalized]]

  subgraph Orch["orchestrator :8002"]
    C[Correlate<br/>Redis window per env+service] --> I[Incident + ticket<br/>SLA deadline]
    W[SLA watchdog]
  end
  K1 --> C
  I -->|priority topic| KP1[[incidents.p1]] & KP2[[incidents.p2]] & KP3[[incidents.p3]]

  subgraph Exec["executor :8003  (LangGraph phase 1)"]
    direction TB
    LM[load memory] --> CL[classify] --> V[validate] --> F{{fan-out Send}}
    F --> S1[metrics agent] & S2[logs agent] & S3[deployments agent] & S4[runbooks RAG agent] & S5[flags agent] & S6[similar incidents agent]
    S1 & S2 & S3 & S4 & S5 & S6 --> CC[compact context] --> SY[synthesize] --> FI{route}
  end
  KP1 & KP2 & KP3 --> LM

  FI -->|confidence >= 0.8, low risk| AP[AWAITING_APPROVAL]
  FI -->|low confidence / risky| KC[[incidents.critic]]
  FI -->|budget/LLM failure| ESC[ESCALATED + page on-call]

  subgraph Crit["critic :8004  (LangGraph phase 2)"]
    CR[critique] -->|revise| GA[gather evidence<br/>query_code / logs / metrics] --> RF[refine] --> CR
    CR -->|approve / max iterations| SU[supervisor]
    RF -->|cycle detected| SU
  end
  KC --> CR
  SU -->|approve| AP
  SU -->|escalate| ESC

  subgraph Tools["tools :8005"]
    T1[query_metrics] & T2[query_logs] & T3[query_deployment_history] & T4[query_runbook_index] & T5[query_feature_flags] & T6[similar_incidents] & T7[query_code] & T8[get_k8s_resources]
    VEC[(pgvector<br/>runbook_chunks<br/>incident_memory)]
  end
  S1 & S2 & S3 & S4 & S5 & S6 & GA -.->|HTTP| Tools

  subgraph Tix["ticketing :8006"]
    TK[tickets + correspondence] --> SL[Slack / Jira mirror]
    PG[on-call paging]
  end
  I -.-> TK
  SY -.->|triage comment + commands| TK
  SU -.->|critic findings + commands| TK
  ESC -.-> PG

  subgraph Chat["iar-chat :8007"]
    CH[IAR Chat agent<br/>plan -> tool / propose / answer] --> GATE{human approval}
    PM[postmortem]
  end
  AP --> GATE
  GATE -->|HMAC approval token| ACT

  subgraph Actu["actuator :8008"]
    ACT[verify token -> target lock -> idempotency] --> BK[deploy_service / modify_infra /<br/>update_database / toggle_feature_flag]
    BK --> VF[verify golden signals] --> AUD[(action_audit)]
  end
  VF -->|healthy| RES[orchestrator resolve<br/>-> index incident into vector memory]
```

## 2. The path of one alert

| Step | Service | What happens | Where it is stored |
|---|---|---|---|
| 1 | ingestion | Bodies above `MAX_ALERT_BODY_BYTES` (1 MiB) or `MAX_ALERTS_PER_REQUEST` get HTTP 413. Vendor payload is normalized (`normalizers.py`), including its context: region, cluster, owner team, runbook and dashboard links, the query and value that fired, a metrics snapshot, the last deploy, log lines and customer impact (`AlertContext`, bounded). Recovery/OK events are dropped. Optional HMAC signature check (`WEBHOOK_SECRET`). | `alerts` incl. `context`, `annotations` (Postgres) |
| 2 | ingestion | Dedup (`iar_common/dedup.py`): `SET dedup:<fingerprint> NX EX 900` where fingerprint = sha256(env, service, condition); a `:meta` hash keeps first/last seen and the count. Each repeat slides the window by `DEDUP_TTL_SECONDS` (capped at `DEDUP_MAX_WINDOW_SECONDS` after the first alert), so an alert storm from a cascading failure stays one incident. Duplicates are kept and published with `duplicate=true`, `dedup_of` and `dedup_count`, so they count towards the incident. | Redis `dedup:*` |
| 3 | ingestion | The alert row is written first, then published to Kafka (idempotent producer, `acks=all`). If Kafka is down the **outbox relay** republishes `pending_publish` rows: no alert is lost. | `alerts.status` |
| 4 | orchestrator | Correlation: one open incident per `(env, service)` within `CORRELATION_WINDOW_SECONDS`. A related alert raises the incident severity if higher. A new incident gets a ticket (its description lists owner, impact, metrics, last deploy, log lines, runbook and dashboard) and an SLA deadline (P1 90 s, P2 5 min, P3 15 min). The incident keeps the merged context of all its alerts. | `incidents` incl. `context`, `incident_events`, Redis `corr:*` |
| 5 | orchestrator | The incident is published to `incidents.p1` / `p2` / `p3`, so P1 work never queues behind P3 work. In production a dedicated `executor-p1` pool consumes only P1. | Kafka |
| 6 | executor | The LangGraph triage graph runs (section 3). A distributed lock (`lock:triage:<id>`) makes Kafka redelivery safe. | `incidents.triage_report`, `decisions` |
| 7 | critic | If confidence is below 0.8, an action is risky, or nothing actionable was found, the critic loop challenges the report and gathers more evidence. | `incidents.critic_report` |
| 8 | ticketing | Triage, critic findings and **each command to run as a separate comment** are posted to the ticket (and mirrored to Jira/Slack when configured). Pages go to the owner team's channel `#oncall-<team>` with the runbook link. | `tickets`, `ticket_comments` |
| 9 | iar-chat | The on-call engineer can ask questions in IAR Chat, then approves or rejects each proposed action. Approval mints a short-lived HMAC token bound to that action. | `chat_*`, `proposed_actions` |
| 10 | actuator | Verifies the token, takes a per-target lock, refuses duplicates, applies the change, waits, then verifies the service's golden signals. | `action_audit` |
| 11 | orchestrator | When verification is healthy the incident is resolved, the correlation window and the dedup windows of its alerts are closed (a recurrence opens a new incident) and the incident is indexed into vector memory so future triage finds it as a similar case. | `incident_memory`, `memory_entries` |
| 12 | iar-chat | A postmortem is generated from the timeline, report and actions. | `postmortems` |

The SLA watchdog pages on-call when an incident has no first action before its deadline.

## 3. Phase 1: triage graph (executor)

`services/executor/executor/graph.py` — orchestrator-workers pattern.

1. **load_memory** – recent decisions for this service, short-term facts (Redis) and
   importance-weighted long-term memories (Postgres).
2. **classify** – category + which specialists to run (metrics, logs and deployments are
   mandatory).
3. **validate_classification** – guards against hallucinated specialists/services.
4. **dispatch** – LangGraph `Send` fan-out: specialists run **in parallel**.
5. **specialist** – each agent may call **only its own tool** (tool isolation), then
   summarizes the signals into evidence. If the LLM budget is exhausted the specialist
   degrades to deterministic extraction instead of failing.
6. **compact_context** – working-memory management: when findings exceed 50 % of the
   token budget the weakest are evicted, at 80 % older items are folded into a rolling
   summary.
7. **synthesize** – root cause, confidence, evidence with citations, remediation plan.
8. **finalize** – routes to approval, to the critic, or to escalation.

Budgets per incident: 12 steps, 12 tool calls, 15 LLM calls, 6000 context tokens. The
whole triage is bounded by 85 % of the incident's SLA.

## 4. Phase 2: critic loop (critic)

`services/critic/critic/graph.py` — critic–refiner with a supervisor.

* **critique** checks the report against explicit criteria: confidence ≥ threshold,
  at least two independent evidence sources, at least one actionable step.
* **gather** runs the tools the critic asked for (typically `query_code`).
* **refine** rewrites the report with the new evidence.
* Loop protection, as in the design notes: maximum iterations (`CRITIC_MAX_ITERATIONS`),
  convergence criteria, **cycle detection** (a refine that reproduces an earlier report
  ends the loop) and a **supervisor** node that has the final word.
* Long-term memory is written only after the critic signs off (write strategy).

## 5. LLM routing and the 403 fallback

`libs/common/iar_common/llm/router.py`

```
guard(openai) | parse  ──403──▶  guard(anthropic) | parse  ──403──▶  guard(google) | parse  ──▶ … ──▶  guard(mock) | parse
           └─────────────── LangChain Runnable.with_fallbacks(exceptions_to_handle=(ProviderError,)) ───────────────┘
```

* Every provider is a LangChain chat model (`ChatOpenAI`, `ChatAnthropic`,
  `ChatGoogleGenerativeAI`, any OpenAI-compatible endpoint, and the offline `mock`).
* The **guard** step calls the model with vendor retries disabled, so a 403 surfaces at
  once. `extract_status` finds the HTTP status anywhere in the exception chain
  (`status_code`, `response.status_code`, gRPC `PERMISSION_DENIED`, …).
* **403** → `ProviderForbiddenError`, the circuit for that provider opens for
  `LLM_FORBIDDEN_COOLDOWN_SECONDS` (300 s) **in Redis**, so every replica of every service
  stops calling that vendor. LangChain moves to the next provider.
* **429 / 5xx / timeouts** → short circuit (30 s), next provider.
* **Unparseable output** → next provider (each link has its own Pydantic parser).
* Every attempt is recorded and stored with the incident (`llm_providers`, the
  `triage_completed` event) and exported as Prometheus counters
  (`iar_llm_calls_total`, `iar_llm_fallbacks_total`).
* `mock` is a deterministic heuristic model (`heuristic.py`). It keeps the demo free of
  API keys and is the degradation policy of last resort.

`LLM_SIMULATE_ERRORS=openai:403,anthropic:403` makes those providers behave exactly as
if the vendor answered 403. The demo uses it so the switch is visible without keys. The
unit tests also drive a real `ChatOpenAI` client against an HTTP transport that answers
403.

## 6. Memory

| Kind (from the design) | Implementation |
|---|---|
| Working memory | LangGraph state + `compact_context` (eviction and rolling summary) |
| Short-term / KV facts | Redis `memory:{scope}.{id}.{name}` with TTL |
| Episodic | `incident_events` timeline per incident |
| Decision log | `decisions` (who decided what, with confidence) — read back during `load_memory` |
| Long-term semantic | `memory_entries` with importance and retention score (30-day half-life, access boost) |
| Vector memory / RAG | pgvector `runbook_chunks` (runbooks split by section) and `incident_memory` (resolved incidents), HNSW cosine indexes |
| Conversation memory | `chat_messages` with rolling summarization every `CHAT_SUMMARIZE_EVERY` messages |

Embeddings default to an offline feature-hashing embedder (384 dims) so the demo runs
anywhere; set `EMBEDDING_PROVIDER=openai` for `text-embedding-3-small`.

## 7. Safety model

* Agents can only **read**. The actuator is the only component that changes anything.
* Every change needs a **human approval token** (HMAC-SHA256, 15 min TTL, bound to the
  action and incident). The actuator rejects anything else with 403.
* `AUTO_REMEDIATE_LOW_RISK=true` lets the platform approve its own low-risk, reversible
  actions above 0.9 confidence. It is **off** by default.
* One change per target at a time (Redis lock → 409), idempotent execution (unique
  audit row per action), `update_database` restricted to an allow-list.
* Kubernetes: the actuator's service account can only get/list/patch Deployments,
  scale them and read ReplicaSets, and only in namespaces you bind it to. All other pods
  run without a service-account token, non-root, read-only root filesystem, no
  capabilities, behind default-deny NetworkPolicies.

## 8. Scaling

* Stateless HTTP services scale on CPU (HPA).
* Kafka consumers (executor, critic) scale on **consumer lag** with KEDA (prod overlay);
  the P1 pool keeps warm capacity and reacts in 5 s.
* Kafka partitions are keyed by service, so one noisy service cannot reorder another's
  incidents; the per-incident lock keeps redelivery safe.
* `GET /scaling` on the orchestrator reports backlog per priority and consumer lag.

## Alert context in the prompts

Every LLM task that looks at the alert gets `alert_prompt_view(alert)`: the core fields plus
a compact `context` block (empty fields dropped, the newest 8 log lines, at most 1,000
characters of description). The classify, synthesize and critic prompts say how to use it:
it frames the hypothesis and points at what to check, it is cited as `alert_context`, and it
never counts as independent evidence on its own, because the monitoring tool's snapshot is
not a live reading.

