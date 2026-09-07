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

import asyncpg
import pytest

import d3bs.hosted.store as store_module
from d3bs.hosted.pg import close_connection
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

    with caplog.at_level(logging.WARNING, logger="d3bs.hosted"):
        start = time.monotonic()
        # Outer `wait_for`: if `store.close()` regresses back to hanging,
        # this makes the TEST fail fast instead of hanging the whole suite.
        await asyncio.wait_for(store.close(timeout=1.0), 5.0)
        elapsed = time.monotonic() - start

    assert elapsed >= 0.9, f"close() returned suspiciously early: {elapsed}s"
    assert elapsed < 5.0
    assert store._holder._pool is None
    assert any(
        r.name == "d3bs.hosted.pg" and "terminating the pool" in r.getMessage()
        for r in caplog.records
    )


async def test_close_is_prompt_when_nothing_is_leaked(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    store = PostgresWorkflowStore(pg_dsn)
    await store.init()
    pool = await store._pool()
    assert await pool.fetchval("SELECT 1") == 1

    with caplog.at_level(logging.WARNING, logger="d3bs.hosted"):
        start = time.monotonic()
        await store.close()
        elapsed = time.monotonic() - start

    assert elapsed < 2.0
    assert not any(
        r.name.startswith("d3bs.hosted") and r.levelno >= logging.WARNING
        for r in caplog.records
    )


async def test_close_gives_up_on_a_lock_a_wedged_creation_holds(
    pg_dsn: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The bound must cover the holder lock, not only ``Pool.close()``.

    ``_PoolHolder.get()`` holds the lock across ``create_pool`` and
    ``init_pg``; the latter's statements can wait on Postgres locks with
    no deadline. Waiting for that lock unbounded would defeat the close
    timeout against exactly the degraded database it exists to survive.
    """
    store = PostgresWorkflowStore(pg_dsn)
    await store.init()
    pool = await store._pool()
    holder = store._holder
    started = asyncio.Event()

    async def squatter() -> None:
        # Stands in for a `get()` wedged inside `init_pg`: holds the lock
        # and never gives it back.
        async with holder._lock:
            started.set()
            await asyncio.sleep(60)

    squat = asyncio.create_task(squatter())
    await started.wait()
    try:
        with caplog.at_level(logging.WARNING, logger="d3bs.hosted"):
            start = time.monotonic()
            # Outer wait_for: a regression fails the test instead of
            # hanging the suite.
            await asyncio.wait_for(store.close(timeout=1.0), 5.0)
            elapsed = time.monotonic() - start
    finally:
        squat.cancel()
        await asyncio.gather(squat, return_exceptions=True)

    assert elapsed >= 0.9, f"close() gave up suspiciously early: {elapsed}s"
    assert elapsed < 5.0
    assert holder._pool is None
    # The pool was terminated rather than left running for nobody.
    assert pool._closed
    assert any(
        r.name == "d3bs.hosted.store" and "holder lock" in r.getMessage()
        for r in caplog.records
    )


async def test_creation_finishing_after_a_close_does_not_publish_its_pool(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `get()` that outlives the close that gave up on it must not
    publish a live pool onto a holder nothing will close again."""
    release = asyncio.Event()
    entered = asyncio.Event()
    real_init_pg = store_module.init_pg

    async def slow_init_pg(pool: object) -> None:
        await real_init_pg(pool)  # type: ignore[arg-type]
        entered.set()
        await release.wait()

    monkeypatch.setattr(store_module, "init_pg", slow_init_pg)
    store = PostgresWorkflowStore(pg_dsn)
    getter = asyncio.create_task(store.init())
    await entered.wait()

    # The wedged creation owns the lock, so this takes the give-up path.
    await asyncio.wait_for(store.close(timeout=0.5), 5.0)

    release.set()
    with pytest.raises(RuntimeError, match="closed while its pool was being created"):
        await asyncio.wait_for(getter, 10.0)
    assert store._holder._pool is None


async def test_close_connection_swallows_a_stalled_close(
    pg_dsn: str, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``close_connection`` must return even when the graceful close hangs.

    asyncpg's ``Connection.close(timeout=...)`` aborts the connection when
    its own timeout fires but then re-raises, and every caller of this
    helper is on a shutdown or reconnect path where that exception has
    nowhere useful to go.
    """
    conn = await asyncpg.connect(pg_dsn)

    async def never_finishes(*_args: object, **_kwargs: object) -> None:
        await asyncio.sleep(60)

    monkeypatch.setattr(type(conn), "close", never_finishes)
    with caplog.at_level(logging.WARNING, logger="d3bs.hosted"):
        start = time.monotonic()
        # No outer wait_for guard here on purpose: if the helper stopped
        # swallowing, this raises rather than hanging.
        await asyncio.wait_for(close_connection(conn, timeout=0.5), 5.0)
        elapsed = time.monotonic() - start

    assert 0.4 <= elapsed < 5.0
    assert conn.is_closed()
    assert any(
        r.name == "d3bs.hosted.pg" and "aborted instead" in r.getMessage()
        for r in caplog.records
    )
