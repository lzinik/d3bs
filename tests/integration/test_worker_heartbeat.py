"""H9, DB-free: heartbeat fail-stop.

``hosted.worker.HostedWorker`` normally needs Postgres, but the
behavior under test here — a heartbeat that fails repeatedly must
cancel every active drive and make ``run_forever`` exit rather than
keep driving with unrenewed leases — only depends on the shape of the
pool object ``lease.heartbeat`` calls ``.fetch`` on. A small fake pool
that always raises is enough to exercise it with no database at all.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any

import pytest
from cryptography.fernet import Fernet

from d3bs.hosted.worker import HostedWorker


class _FailingPool:
    """Mimics just enough of asyncpg.Pool for lease.heartbeat to blow up."""

    async def fetch(self, *args: Any, **kwargs: Any) -> list[Any]:
        raise ConnectionError("simulated pool failure")


class _EmptyQueue:
    async def dead_letter_exhausted(self) -> list[int]:
        return []

    async def claim(self, **kwargs: Any) -> list[Any]:
        return []


async def _noop_reap_expired(*args: Any, **kwargs: Any) -> list[str]:
    return []


async def _noop_claim_due_runs(*args: Any, **kwargs: Any) -> list[Any]:
    return []


@pytest.fixture
def worker(monkeypatch: pytest.MonkeyPatch) -> HostedWorker:
    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    return HostedWorker(
        "postgresql://unused/db",
        heartbeat_seconds=0.01,
        lease=timedelta(seconds=5),
        heartbeat_max_failures=3,
    )


async def test_heartbeat_fail_stop_cancels_active_drives(worker: HostedWorker) -> None:
    worker._pool = _FailingPool()  # type: ignore[assignment]
    tasks = {run_id: asyncio.create_task(asyncio.sleep(100)) for run_id in ("r1", "r2")}
    worker._active.update(tasks)

    assert worker.healthy is True
    with pytest.raises(RuntimeError, match="heartbeat failed 3 consecutive times"):
        await asyncio.wait_for(worker._heartbeat_forever(), timeout=5)

    assert worker.healthy is False
    assert worker._active == {}
    await asyncio.gather(*tasks.values(), return_exceptions=True)
    assert all(t.cancelled() for t in tasks.values())


async def test_heartbeat_survives_fewer_than_max_failures(worker: HostedWorker) -> None:
    """Fewer than ``heartbeat_max_failures`` consecutive failures must
    not cancel anything — only sustained failure fail-stops."""
    calls = 0

    class _FlakyPool:
        async def fetch(self, sql: str, *args: Any, **kwargs: Any) -> list[Any]:
            # PR 2.3: a successful renewal is now followed by one more
            # `pool.fetch` — the heartbeat's cancel_requested batch poll
            # (`hosted.lease.poll_cancel_requested`, a SELECT). Only the
            # renewal query (an UPDATE) should count toward/clear the
            # transient-failure budget; the poll must report nothing
            # requested so this test's "never cancelled" assertion holds.
            if sql.lstrip().upper().startswith("SELECT"):
                return []
            nonlocal calls
            calls += 1
            if calls <= 2:  # under the default budget of 3
                raise ConnectionError("transient")
            return [{"run_id": "r1"}]

    worker._pool = _FlakyPool()  # type: ignore[assignment]
    task = asyncio.create_task(asyncio.sleep(100))
    worker._active["r1"] = task
    hb_task = asyncio.create_task(worker._heartbeat_forever())
    try:
        # Give it a few heartbeat_seconds ticks to clear the transient
        # failures and successfully renew.
        await asyncio.sleep(0.2)
        assert worker.healthy is True
        assert not hb_task.done()
        assert worker._active.get("r1") is task  # never cancelled
    finally:
        hb_task.cancel()
        task.cancel()
        await asyncio.gather(hb_task, task, return_exceptions=True)


async def test_run_forever_observes_heartbeat_failure_and_exits(
    worker: HostedWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_forever must not ignore the heartbeat task — once it
    fail-stops, run_forever stops ticking and propagates the failure
    (a process supervisor sees a non-zero exit, not a worker quietly
    driving runs with unrenewed leases forever)."""

    async def _fake_setup() -> logging.Handler:
        worker._pool = _FailingPool()  # type: ignore[assignment]
        worker._queue = _EmptyQueue()  # type: ignore[assignment]
        worker._publisher_task = asyncio.create_task(asyncio.sleep(100))
        return logging.Handler()  # inert; removeHandler on it in finally is a no-op

    monkeypatch.setattr(worker, "_setup", _fake_setup)
    monkeypatch.setattr("d3bs.hosted.worker.reap_expired", _noop_reap_expired)
    monkeypatch.setattr("d3bs.hosted.worker.claim_due_runs", _noop_claim_due_runs)

    worker._active["r1"] = asyncio.create_task(asyncio.sleep(100))

    with pytest.raises(RuntimeError, match="heartbeat failed"):
        await asyncio.wait_for(worker.run_forever(), timeout=5)

    assert worker.healthy is False
    assert worker._active == {}


async def test_tick_sweeps_dead_letter_exhausted_every_cadence(
    worker: HostedWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M14: ``dead_letter_exhausted`` (a claimed row stuck past its
    attempts budget with an expired claim — see
    ``tests/integration/test_pg_queue.py`` for the queue-level proof it
    correctly dead-letters) must actually run from the worker's own
    tick loop on its normal cadence, not merely be reachable by hand —
    otherwise a poison event never gets resolved in a real deployment
    that never calls it directly."""
    calls = 0

    class _CountingQueue(_EmptyQueue):
        async def dead_letter_exhausted(self) -> list[int]:
            nonlocal calls
            calls += 1
            return []

    worker._pool = object()  # unused by the no-op reap/claim below
    worker._queue = _CountingQueue()  # type: ignore[assignment]
    monkeypatch.setattr("d3bs.hosted.worker.reap_expired", _noop_reap_expired)
    monkeypatch.setattr("d3bs.hosted.worker.claim_due_runs", _noop_claim_due_runs)
    # PR 5.2: `tick()` also claims due `schedule` triggers via
    # `self._store.claim_due_schedules(...)` — a real store method that
    # would otherwise open a real connection to the fake DSN above (see
    # `test_hosted_worker_unit.py`'s `_no_due_schedules` for the same fix).
    async def _no_due_schedules(*, now: Any, limit: int) -> list[Any]:
        return []

    worker._store.claim_due_schedules = _no_due_schedules  # type: ignore[method-assign]

    await worker.tick()
    await worker.tick()
    assert calls == 2
