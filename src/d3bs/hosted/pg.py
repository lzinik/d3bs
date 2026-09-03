"""Pool + schema lifecycle for the hosted Postgres backend.

Schema is versioned via numbered migrations in ``hosted/migrations/``
(see that package's docstring), tracked in a ``schema_migrations``
table. Two non-obvious pieces:

**Bootstrap rule.** A database that already has the schema from
BEFORE this migrations framework existed (the old "one idempotent
script, re-applied every boot" model) has no ``schema_migrations``
rows yet but DOES have ``tenants`` (0001's content). ``init_pg`` tells
this apart from a genuinely fresh database by probing ``tenants``: if
it exists, version 1 is recorded WITHOUT re-running 0001's DDL (which
would be redundant for a fresh DB and actively wrong for a future
migration that isn't purely additive); if it doesn't exist, 0001
actually runs.

**Concurrent-startup locking.** Two processes racing ``init_pg``
against the SAME fresh database have previously been observed to hit
a genuine Postgres ``DeadlockDetectedError`` (see
``tests/integration/test_worker_two_process.py``). The prior code took
a BLOCKING ``pg_advisory_lock`` and then ran the entire schema as one
multi-statement script, which Postgres wraps in a single implicit
transaction — a losing session's blocking lock *request* enters
Postgres's lock-wait graph the moment it's issued, and a request that
sits in that graph while the winning session is mid-DDL (taking
locks on tables in statement order, some pre-existing and shared, as
part of one long-running transaction) is exactly the shape of
Postgres's own "concurrent CREATE TABLE IF NOT EXISTS can deadlock"
class of bug. This module instead:

1. Acquires the lock with non-blocking ``pg_try_advisory_lock``,
   polled with backoff. A losing attempt holds ZERO locks while it
   waits (it never enters the wait-for graph at all), so it cannot
   ever be part of a deadlock cycle — this eliminates the failure
   mode by construction, independent of the exact historical
   interleaving.
2. Runs each migration in its OWN transaction rather than one giant
   multi-statement blob, which shrinks the window during which the
   winning session holds any lock at all.

(100+ concurrent ``init_pg`` runs against fresh scratch databases in
this branch's own testing did not reproduce a live deadlock even
under the OLD code — the trigger is timing-sensitive — but both
changes above are correct regardless of whether that exact
reproduction is in hand, and
``tests/integration/test_pg_migrations.py`` now asserts two
concurrent ``init_pg`` calls against one fresh database both succeed,
as a permanent regression guard.)
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
import time

import asyncpg

from .migrations import BOOTSTRAP_PROBE_TABLE, MIGRATIONS, Migration
from .schema import DEFAULT_TENANT_SEED, ROTATE_INSECURE_DEFAULT_TOKEN, VECTOR_SCHEMA

_log = logging.getLogger(__name__)

#: Advisory-lock key for schema application (arbitrary stable constant).
_SCHEMA_LOCK = 0xD3B5

#: Auto-apply pending migrations at `d3bs serve`/`d3bs worker` boot.
#: Set to "0"/"false" to require an explicit `d3bs db migrate` first —
#: init_pg then refuses to start (rather than run against a schema it
#: knows is behind) instead of silently applying DDL.
_AUTO_MIGRATE_ENV = "D3BS_AUTO_MIGRATE"


def _auto_migrate_enabled() -> bool:
    return os.environ.get(_AUTO_MIGRATE_ENV, "1").strip().lower() not in ("0", "false", "")


async def create_pool(dsn: str, *, min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size)


async def _acquire_schema_lock(conn: asyncpg.Connection, *, timeout: float = 30.0) -> None:
    """Non-blocking, polled acquisition — see module docstring."""
    deadline = time.monotonic() + timeout
    delay = 0.05
    while True:
        got = await conn.fetchval("SELECT pg_try_advisory_lock($1)", _SCHEMA_LOCK)
        if got:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                "timed out waiting for the hosted schema migration lock "
                f"(key={_SCHEMA_LOCK:#x}) — another process may be stuck "
                "applying migrations"
            )
        await asyncio.sleep(delay)
        delay = min(delay * 1.5, 1.0)


async def _release_schema_lock(conn: asyncpg.Connection) -> None:
    await conn.execute("SELECT pg_advisory_unlock($1)", _SCHEMA_LOCK)


async def _ensure_migrations_table(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        " version INT PRIMARY KEY,"
        " name TEXT NOT NULL,"
        " applied_at TIMESTAMPTZ NOT NULL DEFAULT now()"
        ")"
    )


async def _applied_versions(conn: asyncpg.Connection) -> set[int]:
    rows = await conn.fetch("SELECT version FROM schema_migrations")
    return {r["version"] for r in rows}


async def _record_applied(conn: asyncpg.Connection, m: Migration) -> None:
    await conn.execute(
        "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)"
        " ON CONFLICT (version) DO NOTHING",
        m.version,
        m.name,
    )


async def _bootstrap_if_existing(conn: asyncpg.Connection, applied: set[int]) -> set[int]:
    """See the module docstring's "Bootstrap rule"."""
    if applied:
        return applied
    exists = await conn.fetchval(
        f"SELECT to_regclass('public.{BOOTSTRAP_PROBE_TABLE}') IS NOT NULL"
    )
    if exists:
        baseline = MIGRATIONS[0]
        assert baseline.version == 1, "MIGRATIONS[0] must be the baseline (version 1)"
        await _record_applied(conn, baseline)
        return {1}
    return applied


async def _resolve_applied(conn: asyncpg.Connection) -> set[int]:
    await _ensure_migrations_table(conn)
    return await _bootstrap_if_existing(conn, await _applied_versions(conn))


def _pending_for(applied: set[int]) -> list[Migration]:
    latest = MIGRATIONS[-1].version
    applied_max = max(applied) if applied else 0
    if applied_max > latest:
        raise RuntimeError(
            f"hosted db schema version {applied_max} is newer than supported {latest}"
        )
    return [m for m in MIGRATIONS if m.version not in applied]


async def _apply(conn: asyncpg.Connection, pending: list[Migration]) -> None:
    for m in pending:
        async with conn.transaction():
            await m.up(conn)
            await _record_applied(conn, m)


async def init_pg(pool: asyncpg.Pool) -> None:
    """Apply pending migrations under the schema lock, then seed/rotate
    the default tenant and (best-effort) the pgvector extension. Safe
    to call on every boot.

    Refuses to start if ``D3BS_AUTO_MIGRATE=0`` and migrations are
    pending — see that env var's note above.
    """
    async with pool.acquire() as conn:
        await _acquire_schema_lock(conn)
        try:
            applied = await _resolve_applied(conn)
            pending = _pending_for(applied)
            if pending:
                if not _auto_migrate_enabled():
                    names = ", ".join(m.label for m in pending)
                    raise RuntimeError(
                        f"{_AUTO_MIGRATE_ENV}=0 and migrations are pending ({names}); "
                        "run `d3bs db migrate` first"
                    )
                await _apply(conn, pending)

            # M7: a fresh DB gets a suspended `default` tenant with a
            # random token (never active/predictable); a DB seeded
            # before this fix, still holding the old public literal,
            # gets rotated + suspended the same way. Both are no-ops
            # once applied.
            await conn.execute(DEFAULT_TENANT_SEED, secrets.token_urlsafe(24))
            await conn.execute(ROTATE_INSECURE_DEFAULT_TOKEN, secrets.token_urlsafe(24))

            await _apply_vector_extension(conn)
        finally:
            await _release_schema_lock(conn)


async def _try_create_vector_extension(conn: asyncpg.Connection) -> bool:
    """Attempt ``CREATE EXTENSION IF NOT EXISTS vector``; True on
    success, False (logged) if pgvector isn't installed on this
    Postgres. Split out from :func:`_apply_vector_extension` so a test
    can monkeypatch just this probe to exercise the guarded-ALTER path
    below without a real pgvector install — see
    ``tests/integration/test_pg_migrations.py``'s
    ``test_pgvector_columns_skipped_when_table_missing`` and
    ``test_pgvector_columns_applied_when_table_present``."""
    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    except asyncpg.PostgresError as e:
        _log.info("pgvector unavailable — context search stays lexical (%s)", e)
        return False
    return True


async def _apply_vector_extension(conn: asyncpg.Connection) -> None:
    """pgvector is optional: without it the context store stays lexical
    (retrieval degrades transparently). Retried every boot until it
    succeeds.

    Guarded on ``context_documents`` actually existing before touching
    it: this statement is non-versioned operational maintenance (see
    ``hosted/schema.py``'s module docstring), run unconditionally after
    migrations — it must be safe against ANY database state, not just
    the ones this branch's own migrations produce. A database that
    predates ``context_documents`` (a database frozen between the
    default-tenant seed and its own next boot, or a test fixture
    standing in for one) must not fail here just because pgvector
    happens to be installed — it gets the columns on ITS next boot,
    once whatever migration creates that table has run.

    (This guard is the actual fix for a real CI failure: this
    machine's Postgres doesn't have pgvector installed at all, so the
    ALTER TABLE branch below never ran in local testing here — CI's
    ``pgvector/pgvector:pg17`` image DOES have it, so `CREATE
    EXTENSION` succeeded there against a bootstrapped test database
    whose fixture was — at the time — missing `context_documents`,
    and the unguarded ALTER raised `UndefinedTableError`.)
    """
    if not await _try_create_vector_extension(conn):
        return
    exists = await conn.fetchval(
        "SELECT to_regclass('public.context_documents') IS NOT NULL"
    )
    if exists:
        await conn.execute(VECTOR_SCHEMA)
    else:
        _log.info("context_documents not present yet — pgvector columns deferred")


async def migrate(pool: asyncpg.Pool) -> list[Migration]:
    """Apply pending migrations only (no seed/pgvector steps) — for
    ``d3bs db migrate`` run standalone, e.g. ahead of a
    ``D3BS_AUTO_MIGRATE=0`` deploy. Returns the migrations actually
    applied, in order (empty if already up to date)."""
    async with pool.acquire() as conn:
        await _acquire_schema_lock(conn)
        try:
            applied = await _resolve_applied(conn)
            pending = _pending_for(applied)
            await _apply(conn, pending)
            return pending
        finally:
            await _release_schema_lock(conn)


async def migration_status(pool: asyncpg.Pool) -> tuple[list[Migration], list[Migration]]:
    """``(applied, pending)`` for ``d3bs db status``. Read-only — does
    not take the schema lock or write anything (including the
    bootstrap record; a not-yet-bootstrapped existing database reports
    version 1 as applied without persisting that)."""
    async with pool.acquire() as conn:
        exists = await conn.fetchval(
            "SELECT to_regclass('public.schema_migrations') IS NOT NULL"
        )
        applied_versions: set[int] = await _applied_versions(conn) if exists else set()
        if not applied_versions:
            probe = await conn.fetchval(
                f"SELECT to_regclass('public.{BOOTSTRAP_PROBE_TABLE}') IS NOT NULL"
            )
            if probe:
                applied_versions = {1}
    applied = [m for m in MIGRATIONS if m.version in applied_versions]
    pending = [m for m in MIGRATIONS if m.version not in applied_versions]
    return applied, pending
