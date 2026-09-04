"""``PostgresWorkflowStore.close()`` must never hang forever (H9).

asyncpg 0.31's ``PoolConnectionHolder.release()`` early-returns when
``Connection.is_closed()`` is true, trusting a later ``connection_lost``
cleanup to free the holder — but when the protocol was put into
``closing`` via ``Protocol.abort()`` (asyncpg's own ``_coreproto_error()``
path, taken when a network op fails on a socket a ``pg_terminate_backend``
-killed backend has already reset), ``connection_lost`` takes the
``closing`` branch that skips ``Connection._cleanup()``, so
``PoolConnectionHolder._release_on_close()`` never runs. The holder stays
"in use" forever and ``Pool.close()`` waits on it forever
(``wait_until_released``).

In the Phase 2 exit harness this showed up as a fail-stopped ``d3bs worker`` (H9) that
logged "Pool.close() is taking over 60 seconds to complete" and never
exited (phase5_exit H9 returncode=None, 2 of 10 runs) — ``run_forever``'s
finally block awaited ``store.close()`` which hung indefinitely.
``_PoolHolder.close()`` now bounds the graceful close with
``POOL_CLOSE_TIMEOUT_SECONDS`` and falls back to ``Pool.terminate()``.
"""

from __future__ import annotations

import asyncio
import logging
import time

import pytest

from d3bs.hosted.store import PostgresWorkflowStore

pytestmark = pytest.mark.requires_postgres


async def test_close_returns_even_when_a_pool_holder_is_leaked(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    store = PostgresWorkflowStore(pg_dsn)
    await store.init()
    pool = await store._pool()

    async with pool.acquire() as con:
        # Mirrors asyncpg's own `_coreproto_error()` path: the protocol is
        # marked "closing" and the socket is aborted, so `connection_lost`
        # will NOT run `Connection._cleanup()` and the holder's `_in_use`
        # future is never resolved.
        con._con._protocol.abort()

    # Give the event loop a beat to run any connection_lost callback, then
    # pin the asyncpg behaviour this whole fix exists for: the holder
    # really is leaked (still "in use", nothing has released it). If a
    # future asyncpg version fixes this, this assertion fails and tells us
    # the timeout in `_PoolHolder.close()` became belt-and-braces rather
    # than load-bearing.
    await asyncio.sleep(0.2)
    assert any(
        h._in_use is not None and not h._in_use.done()
        for h in pool._holders
    )

    with caplog.at_level(logging.WARNING, logger="d3bs.hosted.store"):
        start = time.monotonic()
        # Outer `wait_for`: if `store.close()` regresses back to hanging,
        # this makes the TEST fail fast instead of hanging the whole suite.
        await asyncio.wait_for(store.close(timeout=1.0), 5.0)
        elapsed = time.monotonic() - start

    assert elapsed >= 0.9, f"close() returned suspiciously early: {elapsed}s"
    assert elapsed < 5.0
    assert store._holder._pool is None
    assert any(
        r.name == "d3bs.hosted.store" and "terminating the pool" in r.getMessage()
        for r in caplog.records
    )


async def test_close_is_prompt_when_nothing_is_leaked(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    store = PostgresWorkflowStore(pg_dsn)
    await store.init()
    pool = await store._pool()
    assert await pool.fetchval("SELECT 1") == 1

    with caplog.at_level(logging.WARNING, logger="d3bs.hosted.store"):
        start = time.monotonic()
        await store.close()
        elapsed = time.monotonic() - start

    assert elapsed < 2.0
    assert not any(
        r.name == "d3bs.hosted.store" and r.levelno >= logging.WARNING for r in caplog.records
    )
