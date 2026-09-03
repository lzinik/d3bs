"""Regression tests for the `init_pg` advisory-lock/DDL contention the
Phase 2.8 exit-harness agent observed when a `d3bs worker` starts into
an already-migrated, already-busy database (serve + another worker
mid-drive) — worked around at the time with a spawn retry in
`scripts/phase5_exit.py` instead of a real fix.

Root cause (reproduced by hand — see the PR description for the
`pg_locks` snapshot): the advisory lock in `hosted/pg.py` only ever
protected against two FRESH-database migrations racing each other. It
did nothing to stop every boot — including one against an
already-fully-migrated database — from re-running
`_apply_vector_extension`'s `ALTER TABLE context_documents ADD COLUMN
IF NOT EXISTS ...` unconditionally. That statement needs
`context_documents`'s `AccessExclusiveLock` even when it changes
nothing, and requesting it queues behind (or, combined with the
advisory lock, can form a genuine wait cycle with) any other session
merely holding an ordinary lock on that table — exactly the shape of a
worker joining a database while others are already driving runs
against it.

The fix (`hosted/pg.py`): a lock-free fast path skips
`_acquire_schema_lock` entirely once `schema_migrations` shows the
schema is fully current, and `_apply_vector_extension` itself
short-circuits on a plain read once its columns already exist — so a
boot against an already-migrated database never asks Postgres for a
table-level exclusive lock at all, whether or not it takes the fast
path.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
import time
import uuid
from pathlib import Path

import asyncpg
import pytest

from d3bs.hosted.pg import _acquire_schema_lock, create_pool, init_pg

pytestmark = pytest.mark.requires_postgres


async def _traffic(pool: asyncpg.Pool, stop: asyncio.Event) -> int:
    """Simulates ordinary worker chatter against `workflow_runs` — the
    kind of steady RowExclusiveLock traffic a live worker generates —
    concurrently with the `init_pg` calls under test. Returns the
    number of writes performed, purely so the caller can assert the
    background load was actually running (not a no-op)."""
    n = 0
    while not stop.is_set():
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO workflow_runs (run_id, tenant_id, workflow_name,"
                " doc_json, trigger_json, status, created_at, updated_at)"
                " VALUES ($1, 'default', 'noise', '{}', '{}', 'done', now(), now())",
                f"noise-{uuid.uuid4().hex}",
            )
        n += 1
        await asyncio.sleep(0.02)
    return n


async def test_concurrent_init_pg_against_already_migrated_db_skips_the_lock(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The in-process shape of the harness's scenario: N concurrent
    `init_pg` calls (each its own pool, standing in for N worker
    processes) against a database that is ALREADY fully migrated, while
    a separate pool continuously writes to `workflow_runs` in the
    background (standing in for the OTHER already-running workers this
    boot is joining). Every call must both (a) complete fast — well
    under the OLD 30s advisory-lock poll timeout — and (b) never touch
    `_acquire_schema_lock` at all, which is the structural proof the
    fast path fired rather than merely getting lucky on timing."""
    setup_pool = await create_pool(pg_dsn)
    await init_pg(setup_pool)  # fully migrate first, as an earlier boot would have

    calls = 0

    async def _tripwire(conn: asyncpg.Connection, *, timeout: float = 30.0) -> None:
        nonlocal calls
        calls += 1
        await _acquire_schema_lock(conn, timeout=timeout)

    import d3bs.hosted.pg as pg_module

    monkeypatch.setattr(pg_module, "_acquire_schema_lock", _tripwire)

    stop = asyncio.Event()
    load_task = asyncio.create_task(_traffic(setup_pool, stop))
    await asyncio.sleep(0.2)  # let the background load actually start writing

    try:
        start = time.monotonic()

        async def _one_boot() -> None:
            pool = await create_pool(pg_dsn, min_size=1, max_size=3)
            try:
                await asyncio.wait_for(pg_module.init_pg(pool), timeout=10)
            finally:
                await pool.close()

        results = await asyncio.gather(
            *(_one_boot() for _ in range(8)), return_exceptions=True
        )
        elapsed = time.monotonic() - start
    finally:
        stop.set()
        writes = await load_task
        await setup_pool.close()

    failures = [r for r in results if isinstance(r, BaseException)]
    assert not failures, failures
    assert writes > 0, "background worker-traffic simulation never actually wrote"
    # Generous relative to the OLD 30s-per-call lock-poll timeout — 8
    # concurrent fast-path boots against a live-traffic database should
    # take a small fraction of one boot's old worst case, not 8x it.
    assert elapsed < 10, f"8 concurrent boots took {elapsed:.1f}s — fast path not taken?"
    assert calls == 0, (
        f"_acquire_schema_lock was called {calls} time(s) — the fast path did not fire"
    )


async def test_concurrent_worker_subprocesses_join_already_migrated_busy_db(
    pg_dsn: str,
) -> None:
    """The real-process shape of the same scenario, closest to what the
    harness actually does: after the schema is fully migrated (as if by
    an earlier `d3bs worker`/`serve`), THREE more `init_pg` calls start
    concurrently as separate PYTHON SUBPROCESSES (not just asyncio
    tasks in one process — a real second interpreter, real separate
    connections) while a live asyncpg connection in THIS process keeps
    writing to `workflow_runs`, standing in for the other
    already-running workers. All three must exit 0 well within the OLD
    30s advisory-lock timeout — proving a worker can join an
    already-busy, already-migrated database without the spawn-retry
    workaround `scripts/phase5_exit.py` used before this fix."""
    setup_pool = await create_pool(pg_dsn)
    await init_pg(setup_pool)  # fully migrate first

    stop = asyncio.Event()
    load_task = asyncio.create_task(_traffic(setup_pool, stop))
    await asyncio.sleep(0.2)

    src_root = str(Path(__file__).resolve().parents[2] / "src")
    script = (
        "import asyncio, sys;"
        "sys.path.insert(0, sys.argv[1]);"
        "from d3bs.hosted.pg import create_pool, init_pg\n"
        "async def main():\n"
        "    pool = await create_pool(sys.argv[2], min_size=1, max_size=2)\n"
        "    try:\n"
        "        await asyncio.wait_for(init_pg(pool), timeout=10)\n"
        "    finally:\n"
        "        await pool.close()\n"
        "asyncio.run(main())\n"
    )

    try:
        start = time.monotonic()
        procs = [
            subprocess.Popen(
                [sys.executable, "-c", script, src_root, pg_dsn],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            for _ in range(3)
        ]
        outputs = []
        for p in procs:
            out, _ = p.communicate(timeout=20)
            outputs.append((p.returncode, out.decode(errors="replace")))
        elapsed = time.monotonic() - start
    finally:
        stop.set()
        await load_task
        await setup_pool.close()

    failed = [(rc, out) for rc, out in outputs if rc != 0]
    assert not failed, failed
    assert elapsed < 15, f"3 subprocess boots took {elapsed:.1f}s against a busy DB"
