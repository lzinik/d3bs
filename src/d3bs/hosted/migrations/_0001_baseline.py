"""Migration 0001 — baseline schema.

Creates every table the hosted Postgres backend needs for a FRESH
database, as of the point this migrations framework replaced the old
"one idempotent script, re-applied every boot" model (`hosted/pg.py`
before this PR). This is a frozen snapshot: once any real database has
recorded version 1 in `schema_migrations`, this module's SQL must
never be edited again — every later schema change (new column, new
table, a rename, a data migration) gets its own NEW numbered module.

A database that already has this schema from the OLD model (any
hosted install that predates this migrations framework) has no
`schema_migrations` rows yet but DOES have the tables below already —
``init_pg`` (see `hosted/pg.py`) tells the two cases apart by probing
a known table and, for an existing database, records version 1
WITHOUT re-running this DDL.

Statements are still `IF NOT EXISTS`/idempotent as a defensive second
layer (a fresh database should only ever run this once, but replaying
it must stay harmless), not as the primary versioning mechanism.
"""

from __future__ import annotations

import asyncpg

NAME = "baseline"

SCHEMA = """
CREATE TABLE IF NOT EXISTS tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL,
    webhook_token TEXT NOT NULL UNIQUE,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    managed_token_quota BIGINT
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
    llm_managed      BOOLEAN NOT NULL DEFAULT false,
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
CREATE INDEX IF NOT EXISTS idx_exec_tenant_started ON node_executions (tenant_id, started_at);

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
    run_id           TEXT,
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

CREATE TABLE IF NOT EXISTS usage_events (
    tenant_id     TEXT NOT NULL REFERENCES tenants(tenant_id),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    source        TEXT NOT NULL,
    purpose       TEXT NOT NULL,
    llm_managed   BOOLEAN NOT NULL,
    input_tokens  BIGINT NOT NULL DEFAULT 0,
    output_tokens BIGINT NOT NULL DEFAULT 0,
    partial       BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS idx_usage_events_tenant
    ON usage_events (tenant_id, created_at);

-- Per-tenant context store (Postgres full-text base; the pgvector
-- columns are applied conditionally by init_pg — see hosted/schema.py
-- VECTOR_SCHEMA).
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

-- Stored agent definitions. Complete specs, not sparse overlays; a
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
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
