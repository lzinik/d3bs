"""Hosted schema v1 — every Phase 5 table, created together.

Timestamps are TIMESTAMPTZ; document/trigger payloads stay TEXT so the
JSON round-trips byte-identically with the SQLite backend. Statements
are idempotent (IF NOT EXISTS) and applied under an advisory lock.
"""

from __future__ import annotations

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS schema_version (version INT NOT NULL);

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL,
    webhook_token TEXT NOT NULL UNIQUE,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tenant_api_keys (
    key_id     TEXT PRIMARY KEY,
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key_hash   TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_api_keys_tenant ON tenant_api_keys (tenant_id);

CREATE SEQUENCE IF NOT EXISTS node_exec_seq;

CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id           TEXT PRIMARY KEY,
    tenant_id        TEXT NOT NULL REFERENCES tenants(tenant_id),
    workflow_name    TEXT NOT NULL,
    doc_json         TEXT NOT NULL,
    trigger_json     TEXT NOT NULL DEFAULT '{}',
    status           TEXT NOT NULL DEFAULT 'running',
    status_reason    TEXT,
    edge_fires_json  TEXT NOT NULL DEFAULT '{}',
    wake_at          TIMESTAMPTZ,
    owner_id         TEXT,
    lease_expires_at TIMESTAMPTZ,
    claimed_at       TIMESTAMPTZ,
    resume_requested_at TIMESTAMPTZ,
    resume_force     BOOLEAN NOT NULL DEFAULT false,
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_runs_status ON workflow_runs (status);
CREATE INDEX IF NOT EXISTS idx_runs_tenant ON workflow_runs (tenant_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_wake ON workflow_runs (wake_at) WHERE wake_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_runs_lease
    ON workflow_runs (lease_expires_at) WHERE lease_expires_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS node_executions (
    run_id           TEXT NOT NULL,
    seq              BIGINT NOT NULL,
    tenant_id        TEXT NOT NULL,
    node_id          TEXT NOT NULL,
    node_kind        TEXT NOT NULL,
    attempt          INT NOT NULL DEFAULT 1,
    status           TEXT NOT NULL,
    wake_at          TIMESTAMPTZ,
    started_at       TIMESTAMPTZ NOT NULL,
    finished_at      TIMESTAMPTZ,
    outputs_json     TEXT,
    error            TEXT,
    token_usage_json TEXT,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_exec_run_node ON node_executions (run_id, node_id);

CREATE TABLE IF NOT EXISTS action_journal (
    run_id      TEXT NOT NULL,
    idem_key    TEXT NOT NULL,
    exec_seq    BIGINT NOT NULL,
    action      TEXT NOT NULL,
    status      TEXT NOT NULL,
    result_json TEXT,
    created_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    PRIMARY KEY (run_id, idem_key)
);

CREATE TABLE IF NOT EXISTS workflows (
    tenant_id   TEXT NOT NULL REFERENCES tenants(tenant_id),
    name        TEXT NOT NULL,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS queue_events (
    event_seq        BIGSERIAL PRIMARY KEY,
    tenant_id        TEXT NOT NULL REFERENCES tenants(tenant_id),
    event_id         TEXT NOT NULL,
    kind             TEXT NOT NULL,
    payload_json     TEXT NOT NULL,
    attempts         INT NOT NULL DEFAULT 0,
    max_attempts     INT NOT NULL DEFAULT 5,
    status           TEXT NOT NULL DEFAULT 'ready',
    visible_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_by       TEXT,
    claim_expires_at TIMESTAMPTZ,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_queue_ready
    ON queue_events (visible_at) WHERE status IN ('ready', 'claimed');

CREATE TABLE IF NOT EXISTS tenant_credentials (
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key        TEXT NOT NULL,
    ciphertext BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key)
);

CREATE TABLE IF NOT EXISTS credential_access_audit (
    audit_id  BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    key       TEXT NOT NULL,
    accessor  TEXT NOT NULL,
    run_id    TEXT,
    event     TEXT NOT NULL,
    found     BOOLEAN NOT NULL DEFAULT true,
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_audit_tenant_at ON credential_access_audit (tenant_id, at);
CREATE INDEX IF NOT EXISTS idx_audit_run
    ON credential_access_audit (run_id) WHERE run_id IS NOT NULL;

-- Managed-inference metering (idempotent appends; no version bump —
-- init_pg re-applies this script under an advisory lock and the record
-- mappers are explicit-key).
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS llm_managed BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS idx_exec_tenant_started
    ON node_executions (tenant_id, started_at);

-- Managed-inference billing v1 (idempotent appends): a monthly managed
-- token quota per tenant (NULL = unlimited) and the usage-event ledger
-- for builder/copilot + embedding calls, which have no run execution.
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS managed_token_quota BIGINT;
CREATE TABLE IF NOT EXISTS usage_events (
    tenant_id     TEXT NOT NULL REFERENCES tenants(tenant_id),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    source        TEXT NOT NULL,
    purpose       TEXT NOT NULL,
    llm_managed   BOOLEAN NOT NULL,
    input_tokens  BIGINT NOT NULL DEFAULT 0,
    output_tokens BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_usage_events_tenant
    ON usage_events (tenant_id, created_at);

-- Per-tenant context store (Postgres full-text base; the pgvector
-- columns are applied conditionally by init_pg — see VECTOR_SCHEMA).
CREATE TABLE IF NOT EXISTS context_documents (
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    doc_id     TEXT NOT NULL,
    title      TEXT NOT NULL,
    body       TEXT NOT NULL,
    tsv        tsvector GENERATED ALWAYS AS
                   (to_tsvector('english', title || ' ' || body)) STORED,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_context_tsv ON context_documents USING GIN (tsv);

-- Stored agent definitions (idempotent append; no version bump — see
-- the llm_managed note above). Complete specs, not sparse overlays; a
-- row whose name matches a builtin shadows it per tenant. parameters
-- are derived from the Jinja template at load time, never stored.
CREATE TABLE IF NOT EXISTS agents (
    tenant_id       TEXT NOT NULL REFERENCES tenants(tenant_id),
    name            TEXT NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    prompt_template TEXT NOT NULL,
    model           TEXT,
    tools_json      TEXT NOT NULL DEFAULT '[]',
    max_iterations  INTEGER,
    timeout_seconds DOUBLE PRECISION,
    hooks_json      TEXT NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS webhook_bindings (
    tenant_id     TEXT NOT NULL REFERENCES tenants(tenant_id),
    provider      TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    events_json   TEXT NOT NULL DEFAULT '[]',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, provider, workflow_name)
);

-- Dispatch/lease hardening (idempotent append; no version bump — see
-- the llm_managed note above). ``run_id`` lets a redelivered event
-- adopt the run it already created instead of creating a duplicate
-- (C3); it is stamped in the SAME statement that acks the event.
ALTER TABLE queue_events ADD COLUMN IF NOT EXISTS run_id TEXT;

-- Quota/metering hardening (idempotent append; no version bump — see
-- the llm_managed note above). Distinguishes a usage_events row billed
-- from a driver's accumulated-so-far counters after the caller
-- disconnected mid-turn (M5) from an ordinary completed call.
ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS partial BOOLEAN NOT NULL DEFAULT false;

-- Run cancel/stop (PR 2.3, idempotent append; no version bump — see the
-- llm_managed note above). Durable flag checked cooperatively by the
-- engine and, in hosted mode, polled in batch by the worker's
-- heartbeat loop for every run it currently drives.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT false;

-- Owner-epoch fencing + fires-as-rows (Phase 2.1/2.2; idempotent
-- append — see the llm_managed note above). owner_epoch is bumped by
-- `acquire_run` every time some driver starts/resumes a run; every
-- run-keyed write from that point is fenced against it (0 rows
-- affected -> StaleOwnerError -- see core.workflow.store_protocol's
-- module docstring for the full invariant). edge_fires replaces the
-- denormalized edge_fires_json column (kept for one release, no
-- longer written — PR 2.6 drops it in a migration) with one row per
-- fired edge; max_fires and "did this execution's edges already fire"
-- are both derived by querying it, never a heuristic.
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS owner_epoch BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq BIGINT NOT NULL,
    edge_index         INT NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TIMESTAMPTZ NOT NULL,
    epoch              BIGINT NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);
"""

#: M7: the seeded ``default`` tenant used to ship active with a fixed,
#: public ``webhook_token='default-local'`` — a valid webhook URL any
#: reader of this file (or the docs) already knows, live in every fresh
#: hosted DB. It now seeds ``suspended`` with a random token generated
#: at init time ($1, from ``secrets.token_urlsafe`` in ``pg.py``) so a
#: fresh install exposes no usable endpoint until an operator opts in
#: with ``d3bs tenant activate default`` (or ``create``s a real tenant).
DEFAULT_TENANT_SEED = """
INSERT INTO tenants (tenant_id, display_name, webhook_token, status)
VALUES ('default', 'Default', $1, 'suspended')
ON CONFLICT (tenant_id) DO NOTHING;
"""

#: Idempotent remediation for a DB seeded before the M7 fix: any
#: ``default`` tenant still holding the literal ``'default-local'``
#: token — which only ever got there from the old insecure seed, never
#: from a real operator action — is rotated to a fresh random token
#: ($1) and suspended. A no-op once applied (the WHERE clause stops
#: matching), safe to re-run on every ``init_pg``.
ROTATE_INSECURE_DEFAULT_TOKEN = """
UPDATE tenants SET webhook_token = $1, status = 'suspended'
WHERE tenant_id = 'default' AND webhook_token = 'default-local';
"""

#: Applied by init_pg ONLY when `CREATE EXTENSION vector` succeeded —
#: the main SCHEMA stays extension-free so hosted databases without
#: pgvector keep working (lexical search). Dimensionless `vector` +
#: per-row model: any embedding model fits; semantic search filters to
#: rows embedded under the CURRENT model (dimension safety).
VECTOR_SCHEMA = """
ALTER TABLE context_documents ADD COLUMN IF NOT EXISTS embedding vector;
ALTER TABLE context_documents ADD COLUMN IF NOT EXISTS embedding_model TEXT;
"""
