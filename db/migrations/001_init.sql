-- AI Incident Auto-Remediation Platform: initial schema
-- PostgreSQL 16 + pgvector. Idempotent: safe to run on every deploy.

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ---------------------------------------------------------------- alerts
-- Every inbound alert is persisted before it is enqueued (zero data loss / outbox).
CREATE TABLE IF NOT EXISTS alerts (
    id              uuid PRIMARY KEY,
    source          text        NOT NULL,
    source_alert_id text,
    service         text        NOT NULL,
    condition       text        NOT NULL,
    fingerprint     text        NOT NULL,
    severity        text        NOT NULL,
    environment     text        NOT NULL DEFAULT 'prod',
    title           text        NOT NULL,
    description     text        NOT NULL DEFAULT '',
    labels          jsonb       NOT NULL DEFAULT '{}',
    raw             jsonb       NOT NULL DEFAULT '{}',
    fired_at        timestamptz NOT NULL,
    received_at     timestamptz NOT NULL DEFAULT now(),
    status          text        NOT NULL DEFAULT 'pending_publish', -- pending_publish | published | deduplicated
    dedup_of        text,
    incident_id     uuid
);
CREATE INDEX IF NOT EXISTS alerts_fingerprint_idx ON alerts (fingerprint, received_at DESC);
CREATE INDEX IF NOT EXISTS alerts_outbox_idx ON alerts (status) WHERE status = 'pending_publish';

-- ---------------------------------------------------------------- incidents (state)
CREATE TABLE IF NOT EXISTS incidents (
    id              uuid PRIMARY KEY,
    ticket_key      text,
    service         text        NOT NULL,
    fingerprint     text        NOT NULL,
    title           text        NOT NULL,
    description     text        NOT NULL DEFAULT '',
    severity        text        NOT NULL,
    status          text        NOT NULL,
    category        text,
    environment     text        NOT NULL DEFAULT 'prod',
    labels          jsonb       NOT NULL DEFAULT '{}',
    sla_deadline    timestamptz NOT NULL,
    first_action_at timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    resolved_at     timestamptz,
    escalated       boolean     NOT NULL DEFAULT false,
    alert_count     integer     NOT NULL DEFAULT 1,
    triage_report   jsonb,
    critic_report   jsonb,
    llm_providers   jsonb       NOT NULL DEFAULT '[]',
    confidence      real
);
CREATE INDEX IF NOT EXISTS incidents_status_idx ON incidents (status, created_at DESC);
CREATE INDEX IF NOT EXISTS incidents_service_idx ON incidents (service, created_at DESC);

-- ---------------------------------------------------------------- episodic memory
CREATE TABLE IF NOT EXISTS incident_events (
    id          bigserial PRIMARY KEY,
    incident_id uuid        NOT NULL,
    ts          timestamptz NOT NULL DEFAULT now(),
    actor       text        NOT NULL,
    kind        text        NOT NULL,
    data        jsonb       NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS incident_events_incident_idx ON incident_events (incident_id, ts);

-- ---------------------------------------------------------------- decision log
CREATE TABLE IF NOT EXISTS decisions (
    id          bigserial PRIMARY KEY,
    incident_id uuid        NOT NULL,
    agent_id    text        NOT NULL,
    task_id     text        NOT NULL DEFAULT '',
    key         text        NOT NULL,
    decision    text        NOT NULL,
    rationale   text        NOT NULL DEFAULT '',
    confidence  real,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS decisions_incident_idx ON decisions (incident_id, created_at);

-- ---------------------------------------------------------------- long-term memory
CREATE TABLE IF NOT EXISTS memory_entries (
    id               bigserial PRIMARY KEY,
    key              text UNIQUE NOT NULL,
    scope            text        NOT NULL,
    content          jsonb       NOT NULL,
    importance       real        NOT NULL DEFAULT 0.5,
    access_count     integer     NOT NULL DEFAULT 0,
    agent_id         text        NOT NULL DEFAULT '',
    task_id          text        NOT NULL DEFAULT '',
    tags             text[]      NOT NULL DEFAULT '{}',
    created_at       timestamptz NOT NULL DEFAULT now(),
    last_accessed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS memory_entries_scope_idx ON memory_entries (scope);

-- ---------------------------------------------------------------- remediation
CREATE TABLE IF NOT EXISTS proposed_actions (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id  uuid        NOT NULL,
    tool         text        NOT NULL,
    target       jsonb       NOT NULL,
    params       jsonb       NOT NULL DEFAULT '{}',
    rationale    text        NOT NULL DEFAULT '',
    risk         text        NOT NULL DEFAULT 'medium',
    reversible   boolean     NOT NULL DEFAULT true,
    status       text        NOT NULL DEFAULT 'pending', -- pending | approved | rejected | executed | failed
    proposed_by  text        NOT NULL,
    approved_by  text,
    result       jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS proposed_actions_incident_idx ON proposed_actions (incident_id);

CREATE TABLE IF NOT EXISTS action_audit (
    id           bigserial PRIMARY KEY,
    action_id    uuid        NOT NULL,
    incident_id  uuid        NOT NULL,
    tool         text        NOT NULL,
    target       jsonb       NOT NULL,
    params       jsonb       NOT NULL DEFAULT '{}',
    approved_by  text        NOT NULL,
    backend      text        NOT NULL,
    outcome      text        NOT NULL,
    detail       jsonb       NOT NULL DEFAULT '{}',
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS action_audit_once_idx ON action_audit (action_id) WHERE outcome IN ('succeeded', 'failed');

-- ---------------------------------------------------------------- ticketing
CREATE SEQUENCE IF NOT EXISTS ticket_seq START 100;
CREATE TABLE IF NOT EXISTS tickets (
    key          text PRIMARY KEY,
    incident_id  uuid,
    title        text        NOT NULL,
    severity     text        NOT NULL,
    status       text        NOT NULL DEFAULT 'Open',
    description  text        NOT NULL DEFAULT '',
    external_key text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ticket_comments (
    id          bigserial PRIMARY KEY,
    ticket_key  text        NOT NULL REFERENCES tickets(key),
    author      text        NOT NULL,
    kind        text        NOT NULL DEFAULT 'note', -- triage | critic | command | human | system | escalation
    body        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS notifications (
    id          bigserial PRIMARY KEY,
    channel     text        NOT NULL,
    text        text        NOT NULL,
    delivered   boolean     NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- IAR chat
CREATE TABLE IF NOT EXISTS chat_sessions (
    id          uuid PRIMARY KEY,
    incident_id uuid        NOT NULL,
    user_name   text        NOT NULL,
    summary     text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS chat_messages (
    id          bigserial PRIMARY KEY,
    session_id  uuid        NOT NULL REFERENCES chat_sessions(id),
    role        text        NOT NULL, -- user | assistant | tool
    content     text        NOT NULL,
    data        jsonb       NOT NULL DEFAULT '{}',
    summarized  boolean     NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS postmortems (
    incident_id uuid PRIMARY KEY,
    markdown    text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- vector memory (RAG)
CREATE TABLE IF NOT EXISTS runbook_chunks (
    id          bigserial PRIMARY KEY,
    runbook_id  text        NOT NULL,
    title       text        NOT NULL,
    services    text[]      NOT NULL DEFAULT '{}',
    section     text        NOT NULL DEFAULT '',
    chunk       text        NOT NULL,
    recommended_action text NOT NULL DEFAULT '',
    embedding   vector(384) NOT NULL,
    UNIQUE (runbook_id, section)
);
CREATE INDEX IF NOT EXISTS runbook_chunks_embedding_idx ON runbook_chunks USING hnsw (embedding vector_cosine_ops);

CREATE TABLE IF NOT EXISTS incident_memory (
    incident_id uuid PRIMARY KEY,
    service     text        NOT NULL,
    category    text        NOT NULL DEFAULT '',
    summary     text        NOT NULL,
    root_cause  text        NOT NULL,
    resolution  text        NOT NULL,
    embedding   vector(384) NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS incident_memory_embedding_idx ON incident_memory USING hnsw (embedding vector_cosine_ops);
