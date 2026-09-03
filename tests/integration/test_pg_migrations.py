"""Postgres schema migrations: fresh install, bootstrap-an-existing-db,
concurrent-startup locking, status/apply — the L12/new-#3 fix."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from d3bs.hosted.migrations import MIGRATIONS
from d3bs.hosted.pg import create_pool, init_pg, migrate, migration_status

pytestmark = pytest.mark.requires_postgres

#: A literal snapshot of the schema this migrations framework replaced
#: (today's pre-framework `hosted/schema.py`, minus the vestigial
#: single-row `schema_version` table) — independent of whatever
#: `migrations/_0001_baseline.py` currently says, so this test proves
#: the BOOTSTRAP path, not just "0001 happens to match itself".
_PRE_FRAMEWORK_DDL = """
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
