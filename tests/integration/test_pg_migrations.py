"""Postgres schema migrations: fresh install, bootstrap-an-existing-db,
concurrent-startup locking, status/apply — the L12/new-#3 fix."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from d3bs.hosted.migrations import MIGRATIONS
from d3bs.hosted.pg import create_pool, init_pg, migrate, migration_status

pytestmark = pytest.mark.requires_postgres

#: A faithful copy of `hosted/schema.py`'s `SCHEMA` constant AS IT WAS
#: on `3c91b27` (the commit this migrations framework replaced) —
#: every table a real pre-framework hosted database has,
#: `context_documents` included. Deliberately NOT reconstructed from
#: memory or trimmed to "what this test needs": an earlier version of
#: this fixture DID trim it (dropping `context_documents` among
#: others) and passed locally, where pgvector isn't installed and the
#: pgvector ALTER never even attempted to run — then failed on CI's
#: `pgvector/pgvector:pg17` image with `UndefinedTableError`, because
#: `context_documents` genuinely didn't exist on the bootstrapped
#: database and nothing guarded the ALTER against that. See
#: `test_pgvector_columns_skipped_when_table_missing` below for the
#: guard that fix added (in `hosted/pg.py`) and its own dedicated,
#: deliberately-INCOMPLETE fixture reproducing exactly that condition.
#: The one difference from the real historical file: `IF NOT EXISTS`
#: is stripped from every `CREATE TABLE`/`CREATE INDEX` (kept on the
#: `ALTER TABLE ... ADD COLUMN` lines, same as the original) so that a
#: DDL re-run — which `init_pg` must NOT do for an already-bootstrapped
#: database — fails loudly here instead of silently succeeding.
_PRE_FRAMEWORK_DDL = """
CREATE TABLE schema_version (version INT NOT NULL);

CREATE TABLE tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL,
    webhook_token TEXT NOT NULL UNIQUE,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tenant_api_keys (
    key_id     TEXT PRIMARY KEY,
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key_hash   TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);
CREATE INDEX idx_api_keys_tenant ON tenant_api_keys (tenant_id);

CREATE SEQUENCE node_exec_seq;

CREATE TABLE workflow_runs (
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
CREATE INDEX idx_runs_status ON workflow_runs (status);
CREATE INDEX idx_runs_tenant ON workflow_runs (tenant_id, updated_at DESC);
CREATE INDEX idx_runs_wake ON workflow_runs (wake_at) WHERE wake_at IS NOT NULL;
CREATE INDEX idx_runs_lease
    ON workflow_runs (lease_expires_at) WHERE lease_expires_at IS NOT NULL;

CREATE TABLE node_executions (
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
CREATE INDEX idx_exec_run_node ON node_executions (run_id, node_id);

CREATE TABLE action_journal (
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

CREATE TABLE workflows (
    tenant_id   TEXT NOT NULL REFERENCES tenants(tenant_id),
    name        TEXT NOT NULL,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, name)
);

CREATE TABLE queue_events (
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
CREATE INDEX idx_queue_ready
    ON queue_events (visible_at) WHERE status IN ('ready', 'claimed');

CREATE TABLE tenant_credentials (
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key        TEXT NOT NULL,
    ciphertext BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key)
);

CREATE TABLE credential_access_audit (
    audit_id  BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    key       TEXT NOT NULL,
    accessor  TEXT NOT NULL,
    run_id    TEXT,
    event     TEXT NOT NULL,
    found     BOOLEAN NOT NULL DEFAULT true,
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_audit_tenant_at ON credential_access_audit (tenant_id, at);
CREATE INDEX idx_audit_run
    ON credential_access_audit (run_id) WHERE run_id IS NOT NULL;

ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS llm_managed BOOLEAN NOT NULL DEFAULT false;
CREATE INDEX idx_exec_tenant_started
    ON node_executions (tenant_id, started_at);

ALTER TABLE tenants ADD COLUMN IF NOT EXISTS managed_token_quota BIGINT;
CREATE TABLE usage_events (
    tenant_id     TEXT NOT NULL REFERENCES tenants(tenant_id),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    source        TEXT NOT NULL,
    purpose       TEXT NOT NULL,
    llm_managed   BOOLEAN NOT NULL,
    input_tokens  BIGINT NOT NULL DEFAULT 0,
    output_tokens BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX idx_usage_events_tenant
    ON usage_events (tenant_id, created_at);

CREATE TABLE context_documents (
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
CREATE INDEX idx_context_tsv ON context_documents USING GIN (tsv);

CREATE TABLE agents (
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

CREATE TABLE webhook_bindings (
    tenant_id     TEXT NOT NULL REFERENCES tenants(tenant_id),
    provider      TEXT NOT NULL,
    workflow_name TEXT NOT NULL,
    events_json   TEXT NOT NULL DEFAULT '[]',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, provider, workflow_name)
);

ALTER TABLE queue_events ADD COLUMN IF NOT EXISTS run_id TEXT;

ALTER TABLE usage_events ADD COLUMN IF NOT EXISTS partial BOOLEAN NOT NULL DEFAULT false;
"""


async def test_fresh_db_gets_baseline_and_latest_version(pg_dsn: str) -> None:
    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)
        rows = await pool.fetch("SELECT version, name FROM schema_migrations ORDER BY version")
        assert [(r["version"], r["name"]) for r in rows] == [
            (m.version, m.name) for m in MIGRATIONS
        ]
        # 0001's tables actually got created.
        assert await pool.fetchval("SELECT to_regclass('public.tenants')") == "tenants"
        assert await pool.fetchval("SELECT to_regclass('public.workflow_runs')") is not None
        # 0002's column actually got added.
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'tenant_credentials' AND column_name = 'key_version'"
        )
        assert col == "key_version"
        # 0004's column + table (owner-epoch fencing / fires-as-rows,
        # PR 2.1+2.2) actually got added.
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'workflow_runs' AND column_name = 'owner_epoch'"
        )
        assert col == "owner_epoch"
        assert await pool.fetchval("SELECT to_regclass('public.edge_fires')") == "edge_fires"
        # 0005's DROP COLUMN actually ran — a fresh DB never even has
        # the legacy edge_fires_json column to begin with.
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'workflow_runs' AND column_name = 'edge_fires_json'"
        )
        assert col is None
        # 0008's table (the `schedule` trigger binding, PR 5.2) exists.
        assert (
            await pool.fetchval("SELECT to_regclass('public.workflow_schedules')")
            == "workflow_schedules"
        )
    finally:
        await pool.close()


async def test_0008_backfills_existing_workflow_revisions(pg_dsn: str) -> None:
    """PR 5.5: a workflow document saved BEFORE this PR (the
    pre-framework `workflows` table shape — no `rev` column, no
    `workflow_revisions` table at all yet) backfills a synthetic rev-1
    history row when migration 0008 runs — `workflows.rev` and
    `workflow_revisions` both end up populated for data that predates
    the migration, not just newly-saved documents (see that migration's
    own module docstring)."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(_PRE_FRAMEWORK_DDL)
        await conn.execute(
            "INSERT INTO tenants (tenant_id, display_name, webhook_token)"
            " VALUES ('acme', 'Acme', 'wt-1')"
        )
        await conn.execute(
            "INSERT INTO workflows (tenant_id, name, yaml, created_at, updated_at)"
            " VALUES ('acme', 'wf', $1, now(), now())",
            "workflow: wf\n",
        )
    finally:
        await conn.close()

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)  # bootstraps to v1, then migrates 2..latest (incl. 0008)
        rev = await pool.fetchval(
            "SELECT rev FROM workflows WHERE tenant_id = 'acme' AND name = 'wf'"
        )
        assert rev == 1
        row = await pool.fetchrow(
            "SELECT * FROM workflow_revisions"
            " WHERE tenant_id = 'acme' AND name = 'wf' AND rev = 1"
        )
        assert row is not None
        assert row["created_by"] == "migration"
        assert row["yaml"] == "workflow: wf\n"
        assert row["message"] is None
    finally:
        await pool.close()


async def test_pre_framework_db_bootstraps_to_v1_then_migrates_forward(pg_dsn: str) -> None:
    """A database shaped like the OLD idempotent-apply model — no
    `schema_migrations`, but `tenants` (and friends) already exist —
    gets version 1 recorded WITHOUT 0001's DDL re-running (it would
    fail loudly here anyway: no `IF NOT EXISTS` in the snapshot above,
    so a re-run would raise `DuplicateTableError`), then migrates
    forward through everything after 1."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(_PRE_FRAMEWORK_DDL)
        await conn.execute(
            "INSERT INTO tenants (tenant_id, display_name, webhook_token)"
            " VALUES ('acme', 'Acme', 'wt-1')"
        )
    finally:
        await conn.close()

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)  # must not raise DuplicateTableError
        rows = await pool.fetch("SELECT version, name FROM schema_migrations ORDER BY version")
        assert [(r["version"], r["name"]) for r in rows] == [
            (m.version, m.name) for m in MIGRATIONS
        ]
        # pre-existing data survived (0001 was NOT re-run over it).
        assert await pool.fetchval(
            "SELECT display_name FROM tenants WHERE tenant_id = 'acme'"
        ) == "Acme"
        # 0002 (a genuinely new migration relative to the snapshot)
        # DID apply — the column exists on the pre-existing table.
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'tenant_credentials' AND column_name = 'key_version'"
        )
        assert col == "key_version"
    finally:
        await pool.close()


#: The OLD idempotent-apply model's `schema.py` `SCHEMA`, as it stood
#: right before this migrations framework replaced it (commit
#: `170f0c8`) — i.e. AFTER PRs 2.3 (cancel_requested) and 2.1+2.2
#: (owner_epoch, edge_fires) had each appended their
#: `ADD COLUMN IF NOT EXISTS` lines, the actual shape any real
#: pre-framework database could have been in right up until this PR
#: merged. Bootstrapping THIS (as opposed to `_PRE_FRAMEWORK_DDL`
#: above, which predates all of that) is the other half of "the
#: bootstrap rule must be correct regardless of which point-in-time
#: schema.py a pre-framework database actually last ran" — migrations
#: 0002-0004 must all be safe no-ops here since every column/table they
#: add already exists.
_PRE_FRAMEWORK_DDL_FULLY_CURRENT = """
CREATE TABLE schema_version (version INT NOT NULL);

CREATE TABLE tenants (
    tenant_id     TEXT PRIMARY KEY,
    display_name  TEXT NOT NULL,
    webhook_token TEXT NOT NULL UNIQUE,
    status        TEXT NOT NULL DEFAULT 'active',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    managed_token_quota BIGINT
);

CREATE TABLE tenant_api_keys (
    key_id     TEXT PRIMARY KEY,
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key_hash   TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ
);

CREATE SEQUENCE node_exec_seq_2;

CREATE TABLE workflow_runs (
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
    cancel_requested BOOLEAN NOT NULL DEFAULT false,
    owner_epoch      BIGINT NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL
);

CREATE TABLE node_executions (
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

CREATE TABLE action_journal (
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

CREATE TABLE tenant_credentials (
    tenant_id  TEXT NOT NULL REFERENCES tenants(tenant_id),
    key        TEXT NOT NULL,
    ciphertext BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key)
);

CREATE TABLE credential_access_audit (
    audit_id  BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    key       TEXT NOT NULL,
    accessor  TEXT NOT NULL,
    run_id    TEXT,
    event     TEXT NOT NULL,
    found     BOOLEAN NOT NULL DEFAULT true,
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq BIGINT NOT NULL,
    edge_index         INT NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TIMESTAMPTZ NOT NULL,
    epoch              BIGINT NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);
"""


async def test_pre_framework_db_with_all_additive_columns_bootstraps_cleanly(
    pg_dsn: str,
) -> None:
    """The other half of the bootstrap rule: a pre-framework database
    that already ran PR 2.3's and PR 2.1+2.2's `ADD COLUMN IF NOT
    EXISTS` appends (the actual shape of any real database between
    those merging and this migrations framework replacing them) must
    ALSO bootstrap cleanly — migrations 0002 (key_version), 0003
    (cancel_requested — already present) and 0004 (owner_epoch,
    edge_fires — already present) must all be safe no-ops. This
    fixture's `workflow_runs` still carries `edge_fires_json` (the
    shape every real v4 database is in), so this is also the "a
    v4-shaped DB migrates cleanly" case for 0005's DROP COLUMN — the
    other half of that migration's own coverage (see
    `test_fresh_db_gets_baseline_and_latest_version` above for "a fresh
    DB never has the column to begin with")."""
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(_PRE_FRAMEWORK_DDL_FULLY_CURRENT)
    finally:
        await conn.close()

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)  # must not raise (every ALTER/CREATE is IF NOT EXISTS)
        rows = await pool.fetch("SELECT version, name FROM schema_migrations ORDER BY version")
        assert [(r["version"], r["name"]) for r in rows] == [
            (m.version, m.name) for m in MIGRATIONS
        ]
        # 0005 actually dropped the column this fixture started with.
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'workflow_runs' AND column_name = 'edge_fires_json'"
        )
        assert col is None
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'tenant_credentials' AND column_name = 'key_version'"
        )
        assert col == "key_version"
    finally:
        await pool.close()


async def test_pgvector_columns_skipped_when_table_missing(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The CI regression, reproduced locally. pgvector isn't installed
    on this machine at all (`CREATE EXTENSION vector` always fails
    here), so `hosted.pg._try_create_vector_extension` is monkeypatched
    to report success — exactly what happens for real on CI's
    `pgvector/pgvector:pg17` image — against a database that is
    otherwise a normal 0001-migrated database MINUS `context_documents`
    (dropped afterward, standing in for "a migration state where that
    table doesn't exist yet"). `init_pg` must not raise
    `UndefinedTableError`; the pgvector columns are simply deferred."""
    import d3bs.hosted.pg as pg_module

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)  # normal migrate, creates context_documents
        await pool.execute("DROP TABLE context_documents")

        async def _fake_success(conn: asyncpg.Connection) -> bool:
            return True

        monkeypatch.setattr(pg_module, "_try_create_vector_extension", _fake_success)

        await init_pg(pool)  # must NOT raise UndefinedTableError

        assert await pool.fetchval("SELECT to_regclass('public.context_documents')") is None
    finally:
        await pool.close()


async def test_pgvector_columns_applied_when_table_present(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The positive case for the same guard: once `context_documents`
    exists (the normal post-0001 state), a successful extension
    creation DOES apply the vector columns. `VECTOR_SCHEMA` itself is
    substituted with a plain-TEXT lookalike so this runs against real
    Postgres without needing the actual `vector` type installed —
    ``_try_create_vector_extension`` is the only thing being faked;
    the guard-and-apply logic around it runs for real."""
    import d3bs.hosted.pg as pg_module

    async def _fake_success(conn: asyncpg.Connection) -> bool:
        return True

    monkeypatch.setattr(pg_module, "_try_create_vector_extension", _fake_success)
    monkeypatch.setattr(
        pg_module,
        "VECTOR_SCHEMA",
        "ALTER TABLE context_documents ADD COLUMN IF NOT EXISTS embedding_probe TEXT;",
    )

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)  # context_documents exists after 0001 — the ALTER runs
        col = await pool.fetchval(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = 'context_documents' AND column_name = 'embedding_probe'"
        )
        assert col == "embedding_probe"
    finally:
        await pool.close()


async def test_newer_schema_version_refused(pg_dsn: str) -> None:
    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)
        conn = await asyncpg.connect(pg_dsn)
        try:
            await conn.execute(
                "INSERT INTO schema_migrations (version, name) VALUES (99, 'future')"
            )
        finally:
            await conn.close()
        with pytest.raises(RuntimeError, match="newer than supported"):
            await init_pg(pool)
    finally:
        await pool.close()


async def test_auto_migrate_disabled_refuses_pending(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("D3BS_AUTO_MIGRATE", "0")
    pool = await create_pool(pg_dsn)
    try:
        with pytest.raises(RuntimeError, match="D3BS_AUTO_MIGRATE=0"):
            await init_pg(pool)
        # explicit `d3bs db migrate` still works with auto-migrate off.
        ran = await migrate(pool)
        assert [m.name for m in ran] == [m.name for m in MIGRATIONS]
        await init_pg(pool)  # now nothing pending — succeeds
    finally:
        await pool.close()


async def test_db_status_reports_applied_and_pending(pg_dsn: str) -> None:
    pool = await create_pool(pg_dsn)
    try:
        applied, pending = await migration_status(pool)
        assert applied == [] and pending == MIGRATIONS

        await init_pg(pool)
        applied, pending = await migration_status(pool)
        assert applied == MIGRATIONS and pending == []
    finally:
        await pool.close()


async def test_concurrent_init_pg_on_fresh_db_both_succeed(pg_dsn: str) -> None:
    """The concurrent-startup regression: two processes/tasks racing
    `init_pg` against the SAME fresh database must both succeed, with
    every migration recorded exactly once — not raise
    `DeadlockDetectedError` or `DuplicateTableError`. See hosted/pg.py's
    module docstring for the root-cause analysis and fix (non-blocking
    `pg_try_advisory_lock` + one transaction per migration)."""

    async def _one() -> None:
        pool = await create_pool(pg_dsn, min_size=1, max_size=5)
        try:
            await init_pg(pool)
        finally:
            await pool.close()

    results = await asyncio.gather(*(_one() for _ in range(5)), return_exceptions=True)
    failures = [r for r in results if isinstance(r, BaseException)]
    assert not failures, failures

    conn = await asyncpg.connect(pg_dsn)
    try:
        rows = await conn.fetch("SELECT version FROM schema_migrations")
        assert sorted(r["version"] for r in rows) == [m.version for m in MIGRATIONS]
        # exactly one `default` tenant row, not duplicated by a race.
        count = await conn.fetchval("SELECT count(*) FROM tenants WHERE tenant_id = 'default'")
        assert count == 1
    finally:
        await conn.close()
