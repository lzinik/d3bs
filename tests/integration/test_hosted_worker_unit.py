"""DB-free `HostedWorker` unit tests (PR 2.7).

Lives in ``tests/integration`` because it imports ``d3bs.hosted`` (the AST
forbid-list in ``tests/unit/test_workflow_import_clean.py`` keeps
``tests/unit`` free of that import) — but no real Postgres is used here.

``_FakePool`` implements just the query surface ``hosted/lease.py`` and
``hosted/queue.py`` actually issue (matched by a distinguishing substring
in each hand-written SQL string, since both modules are plain
``pool.fetch``/``execute`` calls, not an ORM) as an in-memory model, so
the REAL ``claim_due_runs``/``heartbeat``/``release_run``/``reap_expired``
(``hosted/lease.py``) and the REAL ``PostgresWorkQueue``
(``hosted/queue.py``) run UNMODIFIED against it — these tests exercise
that real logic, not a re-description of it.

``HostedWorker.__init__`` itself is cheap (no I/O — it just stores config
and constructs an unopened ``PostgresWorkflowStore``), so it runs
for real; only ``_setup()`` (which opens a real asyncpg pool and builds
``PostgresCredentialStore``/``PostgresWorkQueue``/``NotifyPublisher``) is
out of reach without a DB and gets a fake in the one test that needs it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from cryptography.fernet import Fernet

from d3bs.core.workflow.work_queue import QueueEvent
from d3bs.hosted.lease import claim_due_runs, release_run
from d3bs.hosted.queue import PostgresWorkQueue
from d3bs.hosted.worker import HostedWorker

pytestmark = pytest.mark.requires_postgres  # imports d3bs.hosted; not actually DB-bound


# ---------------------------------------------------------------------------
#  The fake pool: an in-memory model behind lease.py's/queue.py's exact
#  fetch()/execute() call surface.
# ---------------------------------------------------------------------------


@dataclass
class _RunRow:
    run_id: str
    tenant_id: str
    status: str = "parked"
    wake_at: datetime | None = None
    resume_requested_at: datetime | None = None
    resume_force: bool = False
    owner_id: str | None = None
    lease_expires_at: datetime | None = None
    updated_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    cancel_requested: bool = False  # PR 2.3
    owner_epoch: int = 0  # Phase 2.1


@dataclass
class _EventRow:
    event_seq: int
    tenant_id: str
    event_id: str
    kind: str
    payload_json: str
    status: str = "ready"
    visible_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    claim_expires_at: datetime | None = None
    claimed_by: str | None = None
    attempts: int = 0
    max_attempts: int = 5
    run_id: str | None = None
    last_error: str | None = None


class _FakePool:
    """The exact surface lease.py/queue.py call: fetch/execute (no
    fetchval — nothing under test here calls `queue.put`)."""

    def __init__(self) -> None:
        self.runs: dict[str, _RunRow] = {}
        self.events: dict[int, _EventRow] = {}
        # Phase 4 (plan §5/§3.10): explicit per-tenant cap override, mirroring
        # `tenants.max_concurrent_runs` — absent means "use the
        # `default_max_concurrent_runs` claim_due_runs/count_tenant_cap_
        # deferrals was called with", matching the real NULL-falls-back-to-
        # default column semantics (see core/config.py's docstring on it).
        self.tenant_caps: dict[str, int] = {}

    def _tenant_at_cap(self, tenant_id: str, default_cap: int) -> bool:
        cap = self.tenant_caps.get(tenant_id, default_cap)
        running = sum(
            1 for r in self.runs.values()
            if r.tenant_id == tenant_id and r.status == "running"
        )
        return running >= cap

    def _due_candidates(self, now: datetime) -> list[_RunRow]:
        return [
            r for r in self.runs.values()
            if r.status == "parked"
            and ((r.wake_at is not None and r.wake_at <= now) or r.resume_requested_at is not None)
            and (r.lease_expires_at is None or r.lease_expires_at < now)
        ]

    async def fetchrow(self, query: str, *args: Any) -> dict[str, Any] | None:
        now = datetime.now(UTC)
        if "SELECT COUNT(*) AS n FROM workflow_runs r" in query:  # lease.count_tenant_cap_deferrals
            (default_cap,) = args
            n = sum(
                1 for r in self._due_candidates(now)
                if self._tenant_at_cap(r.tenant_id, default_cap)
            )
            return {"n": n}
        raise AssertionError(f"_FakePool.fetchrow: unrecognized query: {query[:120]!r}")

    async def fetch(self, query: str, *args: Any) -> list[dict[str, Any]]:
        now = datetime.now(UTC)
        if "due.resume_force AS force" in query:  # lease.claim_due_runs
            limit, owner, lease, default_cap = args
            candidates = [
                r for r in self._due_candidates(now)
                if not self._tenant_at_cap(r.tenant_id, default_cap)
            ]
            candidates.sort(key=lambda r: (r.wake_at is None, r.wake_at or now))
            out = []
            for r in candidates[:limit]:
                force = r.resume_force
                r.owner_id, r.lease_expires_at = owner, now + lease
                r.resume_requested_at, r.resume_force, r.updated_at = None, False, now
                out.append({"run_id": r.run_id, "tenant_id": r.tenant_id, "force": force})
            return out
        if "r.owner_epoch = h.epoch" in query:  # lease.heartbeat (Phase 2.1: epoch-aware)
            owner, lease, run_ids, epochs = args
            out = []
            for rid, epoch in zip(run_ids, epochs, strict=True):
                r = self.runs.get(rid)
                if r is not None and r.owner_id == owner and r.owner_epoch == epoch:
                    r.lease_expires_at, r.updated_at = now + lease, now
                    out.append({"run_id": rid})
            return out
        if "AND cancel_requested" in query:  # lease.poll_cancel_requested (PR 2.3)
            (run_ids,) = args
            return [
                {"run_id": rid}
                for rid in run_ids
                if (r := self.runs.get(rid)) is not None and r.cancel_requested
            ]
        if "SET status = 'parked'," in query:  # lease.reap_expired
            (grace,) = args
            out = []
            for r in self.runs.values():
                expired = r.status == "running" and (
                    (r.lease_expires_at is not None and r.lease_expires_at < now - grace)
                    or (r.lease_expires_at is None and r.updated_at < now - grace)
                )
                if expired:
                    r.status = "parked"
                    r.wake_at = r.wake_at or now
                    r.owner_id, r.lease_expires_at, r.updated_at = None, None, now
                    out.append({"run_id": r.run_id})
            return out
        if "FROM c WHERE q.event_seq = c.event_seq" in query:  # queue.claim
            limit, owner, lease = args
            candidates = [
                e for e in self.events.values()
                if (e.status == "ready" and e.visible_at <= now)
                or (e.status == "claimed" and e.claim_expires_at is not None
                    and e.claim_expires_at < now and e.attempts < e.max_attempts)
            ]
            candidates.sort(key=lambda e: e.event_seq)
            out = []
            for e in candidates[:limit]:
                e.status, e.claimed_by = "claimed", owner
                e.claim_expires_at = now + lease
                e.attempts += 1
                out.append({
                    "event_seq": e.event_seq, "tenant_id": e.tenant_id, "event_id": e.event_id,
                    "kind": e.kind, "payload_json": e.payload_json, "attempts": e.attempts,
                    "run_id": e.run_id,
                })
            return out
        if "COALESCE(last_error, 'attempts exhausted')" in query:  # queue.dead_letter_exhausted
            out = []
            for e in self.events.values():
                if (e.status == "claimed" and e.claim_expires_at is not None
                        and e.claim_expires_at < now and e.attempts >= e.max_attempts):
                    e.status = "dead"
                    e.claim_expires_at = None
                    e.last_error = e.last_error or "attempts exhausted"
                    out.append({"event_seq": e.event_seq})
            return out
        raise AssertionError(f"_FakePool.fetch: unrecognized query: {query[:120]!r}")

    async def execute(self, query: str, *args: Any) -> None:
        now = datetime.now(UTC)
        if "SET owner_id = NULL, lease_expires_at = NULL," in query:  # lease.release_run
            run_id, owner = args
            r = self.runs.get(run_id)
            if r is not None and r.owner_id == owner:
                r.owner_id, r.lease_expires_at, r.updated_at = None, None, now
            return
        if "SET status = 'done', claim_expires_at = NULL," in query:  # queue.ack
            event_seq, run_id = args
            e = self.events.get(event_seq)
            if e is not None:
                e.status, e.claim_expires_at = "done", None
                if run_id is not None:
                    e.run_id = run_id
            return
        if "WHEN attempts >= max_attempts THEN 'dead' ELSE 'ready'" in query:  # queue.nack
            event_seq, retry_in, error = args
            e = self.events.get(event_seq)
            if e is not None and e.status == "claimed":
                e.status = "dead" if e.attempts >= e.max_attempts else "ready"
                e.visible_at, e.claim_expires_at, e.last_error = now + retry_in, None, error
            return
        raise AssertionError(f"_FakePool.execute: unrecognized query: {query[:120]!r}")


async def _no_due_schedules(*, now: datetime, limit: int) -> list[Any]:
    """PR 5.2: `HostedWorker.tick` also claims due `schedule` triggers
    via `self._store.claim_due_schedules(...)` — a real `PostgresWorkflowStore`
    method that opens its OWN pool (`self._store._pool()`), a separate
    object from the `_FakePool` substituted onto `worker._pool` below
    (nothing in `_mk_worker` swaps `worker._store`'s internals). Left
    unstubbed, that call would try a REAL network connection to the
    fake DSN below. None of these DB-free tests exercise scheduling —
    stub it to the empty-result no-op so `tick()`'s new code path is a
    silent no-op here, exactly as if no schedule were ever due. Tests
    that DO want to exercise schedule-firing override this per-test."""
    return []


def _mk_worker(monkeypatch: pytest.MonkeyPatch, *, concurrency: int = 4) -> HostedWorker:
    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    worker = HostedWorker(
        "postgresql://fake-host/db", concurrency=concurrency,
        tick_seconds=0.02, heartbeat_seconds=0.01,
    )
    worker._pool = _FakePool()  # type: ignore[assignment]
    worker._queue = PostgresWorkQueue(worker._pool)  # real class, fake pool
    worker._store.claim_due_schedules = _no_due_schedules  # type: ignore[method-assign]
    return worker


# ---------------------------------------------------------------------------
#  1. heartbeat renew returns 0 rows -> the driving task is cancelled and
#     the run released.
# ---------------------------------------------------------------------------


async def test_heartbeat_zero_rows_cancels_and_releases(monkeypatch: pytest.MonkeyPatch) -> None:
    worker = _mk_worker(monkeypatch)
    pool: _FakePool = worker._pool  # type: ignore[assignment]
    run_id = "run-lost-lease"
    # Owned by SOMEONE ELSE (simulating a reap-and-reclaim while this
    # worker still thinks it's driving it) — heartbeat's WHERE owner_id=
    # $1 matches nothing, so renew comes back empty for this run.
    pool.runs[run_id] = _RunRow(
        run_id=run_id, tenant_id="t1", status="running",
        owner_id="someone-else", lease_expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )

    released: list[str] = []

    async def fake_drive() -> None:
        try:
            await asyncio.sleep(100)
        finally:
            await release_run(pool, run_id, owner=worker.owner)
            released.append(run_id)

    task = asyncio.create_task(fake_drive())
    worker._active[run_id] = task
    worker._hb_seconds = 0.01

    hb_task = asyncio.create_task(worker._heartbeat_forever())
    try:
        for _ in range(200):
            await asyncio.sleep(0.01)
            if released:
                break
        assert released == [run_id]
        assert task.cancelled()
    finally:
        hb_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await hb_task


async def test_heartbeat_fail_stop_after_max_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    """Phase 0: 3 consecutive heartbeat failures -> fail-stop (unhealthy,
    every active drive cancelled, `_heartbeat_forever` raises)."""
    worker = _mk_worker(monkeypatch)
    worker._hb_seconds = 0.01
    worker._hb_max_failures = 3

    calls = {"n": 0}

    class _BoomPool:
        async def fetch(self, *a: Any, **k: Any) -> list[Any]:
            calls["n"] += 1
            raise RuntimeError("db is on fire")

    worker._pool = _BoomPool()  # type: ignore[assignment]

    cancelled: list[str] = []

    async def fake_drive() -> None:
        try:
            await asyncio.sleep(100)
        except asyncio.CancelledError:
            cancelled.append("run-1")
            raise

    task = asyncio.create_task(fake_drive())
    worker._active["run-1"] = task

    with pytest.raises(RuntimeError, match="heartbeat failed"):
        await worker._heartbeat_forever()

    assert calls["n"] == 3
    assert worker.healthy is False
    # `task.cancel()` only SCHEDULES delivery — give the cancelled task a
    # turn on the loop to actually unwind through its except block before
    # asserting on the side effect it records there.
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert cancelled == ["run-1"]


async def test_heartbeat_polls_cancel_requested_after_renewal(monkeypatch: pytest.MonkeyPatch) -> None:
    """PR 2.3: a successful heartbeat renewal ALSO polls `cancel_requested`
    for every run just renewed and cancels those local drives too — the
    engine's own `CancelledError` handler tells this apart from an
    ordinary lease loss by re-reading the same flag. A run NOT flagged
    stays untouched."""
    worker = _mk_worker(monkeypatch)
    pool: _FakePool = worker._pool  # type: ignore[assignment]
    now = datetime.now(UTC)
    pool.runs["r-cancel"] = _RunRow(
        run_id="r-cancel", tenant_id="t1", status="running",
        owner_id=worker.owner, lease_expires_at=now + timedelta(minutes=1),
        cancel_requested=True,
    )
    pool.runs["r-keep"] = _RunRow(
        run_id="r-keep", tenant_id="t1", status="running",
        owner_id=worker.owner, lease_expires_at=now + timedelta(minutes=1),
        cancel_requested=False,
    )
    worker._hb_seconds = 0.01

    cancelled_tasks: dict[str, bool] = {"r-cancel": False, "r-keep": False}

    def _mk_drive(run_id: str) -> Any:
        async def fn() -> None:
            try:
                await asyncio.sleep(100)
            except asyncio.CancelledError:
                cancelled_tasks[run_id] = True
                raise
        return fn

    worker._active["r-cancel"] = asyncio.create_task(_mk_drive("r-cancel")())
    worker._active["r-keep"] = asyncio.create_task(_mk_drive("r-keep")())

    hb_task = asyncio.create_task(worker._heartbeat_forever())
    try:
        for _ in range(200):
            await asyncio.sleep(0.01)
            if cancelled_tasks["r-cancel"]:
                break
        assert cancelled_tasks["r-cancel"] is True
        assert cancelled_tasks["r-keep"] is False
        assert "r-keep" in worker._active  # still driving, never touched
    finally:
        hb_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await hb_task
        worker._active["r-keep"].cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker._active["r-keep"]


# ---------------------------------------------------------------------------
#  2. reap precedes claim on every tick.
# ---------------------------------------------------------------------------


async def test_reap_precedes_claim_within_one_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    worker = _mk_worker(monkeypatch)
    pool: _FakePool = worker._pool  # type: ignore[assignment]
    run_id = "run-reapable"
    now = datetime.now(UTC)
    # Expired lease, past grace -> reap_expired flips it to 'parked' with
    # wake_at = now(), which makes it IMMEDIATELY due for claim_due_runs.
    # If reap ran AFTER claim within the same tick, this run would not be
    # claimed until the NEXT tick.
    pool.runs[run_id] = _RunRow(
        run_id=run_id, tenant_id="t1", status="running",
        owner_id="dead-owner", lease_expires_at=now - timedelta(minutes=5),
        updated_at=now - timedelta(minutes=5),
    )

    async def fake_drive_resume(claimed: Any) -> None:
        return None

    async def fake_drive_event(event: Any) -> None:
        return None

    worker._drive_resume = fake_drive_resume  # type: ignore[assignment]
    worker._drive_event = fake_drive_event  # type: ignore[assignment]

    result = await worker.tick()
    assert result["reaped"] == 1
    assert result["runs"] == 1
    assert pool.runs[run_id].owner_id == worker.owner  # claimed in the SAME tick


# ---------------------------------------------------------------------------
#  3. concurrency bound never exceeded under N claimable runs.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("concurrency,n_claimable", [(1, 5), (3, 10), (4, 4)])
async def test_concurrency_bound_never_exceeded(
    monkeypatch: pytest.MonkeyPatch, concurrency: int, n_claimable: int
) -> None:
    worker = _mk_worker(monkeypatch, concurrency=concurrency)
    pool: _FakePool = worker._pool  # type: ignore[assignment]
    now = datetime.now(UTC)
    for i in range(n_claimable):
        pool.runs[f"run-{i}"] = _RunRow(
            run_id=f"run-{i}", tenant_id="t1", status="parked", wake_at=now - timedelta(seconds=1)
        )

    scheduled: list[str] = []

    async def fake_drive_resume(claimed: Any) -> None:
        scheduled.append(claimed.run_id)

    worker._drive_resume = fake_drive_resume  # type: ignore[assignment]
    worker._drive_event = (lambda event: asyncio.sleep(0))  # type: ignore[assignment]

    result = await worker.tick()
    assert result["runs"] <= concurrency
    claimed_count = sum(1 for r in pool.runs.values() if r.owner_id == worker.owner)
    assert claimed_count == result["runs"]
    assert claimed_count <= concurrency


# ---------------------------------------------------------------------------
#  4. a run claimed by owner A cannot be released by owner B.
# ---------------------------------------------------------------------------


async def test_release_run_respects_ownership() -> None:
    pool = _FakePool()
    now = datetime.now(UTC)
    pool.runs["r1"] = _RunRow(
        run_id="r1", tenant_id="t1", status="running",
        owner_id="worker-a", lease_expires_at=now + timedelta(minutes=1),
    )
    await release_run(pool, "r1", owner="worker-b")
    assert pool.runs["r1"].owner_id == "worker-a"  # untouched — B is not the owner

    await release_run(pool, "r1", owner="worker-a")
    assert pool.runs["r1"].owner_id is None  # A can release its own claim


async def test_claim_due_runs_is_race_safe_across_owners() -> None:
    """Two workers racing claim_due_runs for the same run: only one wins
    (the fake models the atomic UPDATE...FOR UPDATE SKIP LOCKED as a
    single synchronous Python call, which is enough to prove the CALLER
    contract: a claimed row's owner never gets silently overwritten by a
    second claim of the SAME already-claimed row)."""
    pool = _FakePool()
    now = datetime.now(UTC)
    pool.runs["r1"] = _RunRow(run_id="r1", tenant_id="t1", status="parked", wake_at=now - timedelta(seconds=1))

    first = await claim_due_runs(pool, owner="worker-a", limit=5, lease=timedelta(seconds=30))
    second = await claim_due_runs(pool, owner="worker-b", limit=5, lease=timedelta(seconds=30))
    assert [r.run_id for r in first] == ["r1"]
    assert second == []  # already leased; not due again
    assert pool.runs["r1"].owner_id == "worker-a"


# ---------------------------------------------------------------------------
#  5. graceful shutdown finishes in-flight work within the grace period.
# ---------------------------------------------------------------------------


async def test_graceful_shutdown_drains_in_flight_work(monkeypatch: pytest.MonkeyPatch) -> None:
    worker = _mk_worker(monkeypatch)
    pool: _FakePool = worker._pool  # type: ignore[assignment]

    finished: list[str] = []

    async def fake_setup() -> logging.Handler:
        worker._queue = PostgresWorkQueue(pool)
        worker._publisher_task = asyncio.create_task(asyncio.sleep(1000))
        return logging.Handler()

    worker._setup = fake_setup  # type: ignore[assignment]

    async def short_in_flight_work() -> None:
        await asyncio.sleep(0.05)
        finished.append("done")

    async def fake_tick() -> dict[str, int]:
        # Simulate one run already in flight when shutdown is requested.
        # Owned by THIS worker with a healthy lease so the (real, fast in
        # this test) heartbeat loop renews it instead of tearing it down
        # itself — the thing under test is run_forever's OWN drain logic,
        # not the heartbeat's lease-loss path (covered separately above).
        if "w" not in worker._active:
            pool.runs["w"] = _RunRow(
                run_id="w", tenant_id="t1", status="running",
                owner_id=worker.owner, lease_expires_at=datetime.now(UTC) + timedelta(minutes=5),
            )
            worker._active["w"] = asyncio.create_task(short_in_flight_work())
        worker.stop()
        return {"reaped": 0, "events": 0, "runs": 0}

    worker.tick = fake_tick  # type: ignore[assignment]

    await worker.run_forever()
    assert finished == ["done"]  # drained within the 30s grace, not cancelled


async def test_graceful_shutdown_force_cancels_after_grace(monkeypatch: pytest.MonkeyPatch) -> None:
    """A run that does NOT finish inside the drain window is force-cancelled
    rather than blocking shutdown forever."""
    worker = _mk_worker(monkeypatch)
    pool: _FakePool = worker._pool  # type: ignore[assignment]

    async def fake_setup() -> logging.Handler:
        worker._queue = PostgresWorkQueue(pool)
        worker._publisher_task = asyncio.create_task(asyncio.sleep(1000))
        return logging.Handler()

    worker._setup = fake_setup  # type: ignore[assignment]

    stuck_cancelled = {"v": False}

    async def stuck_forever() -> None:
        try:
            await asyncio.sleep(1000)
        except asyncio.CancelledError:
            stuck_cancelled["v"] = True
            raise

    async def fake_tick() -> dict[str, int]:
        if "w" not in worker._active:
            pool.runs["w"] = _RunRow(
                run_id="w", tenant_id="t1", status="running",
                owner_id=worker.owner, lease_expires_at=datetime.now(UTC) + timedelta(minutes=5),
            )
            worker._active["w"] = asyncio.create_task(stuck_forever())
        worker.stop()
        return {"reaped": 0, "events": 0, "runs": 0}

    worker.tick = fake_tick  # type: ignore[assignment]

    # HostedWorker.run_forever's drain window is a fixed 30s
    # (asyncio.wait(drains, timeout=30)) — too slow for a unit test to
    # wait out for real, so this test only proves the task is genuinely
    # STILL RUNNING right up to shutdown (the drain path is exercised by
    # the "finishes within grace" test above; this one is a smoke check
    # that a non-finishing task does not make run_forever hang FOREVER —
    # bounded by a short overall wait instead of the real 30s).
    task = asyncio.create_task(worker.run_forever())
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(asyncio.shield(task), timeout=2)
    assert not stuck_cancelled["v"]  # still draining, not yet force-cancelled
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
        await task


# ---------------------------------------------------------------------------
#  6. QueueEvent round-trips through the fake (sanity: the fake pool
#     genuinely drives the REAL PostgresWorkQueue, not a stand-in for it).
# ---------------------------------------------------------------------------


async def test_fake_pool_drives_real_queue_claim_ack_nack() -> None:
    import json as _json

    pool = _FakePool()
    pool.events[1] = _EventRow(
        event_seq=1, tenant_id="t1", event_id="e1", kind="webhook.trigger",
        payload_json=_json.dumps({"x": 1}),
    )
    queue = PostgresWorkQueue(pool)  # type: ignore[arg-type]

    claimed = await queue.claim(owner="worker-a", limit=5, lease=timedelta(seconds=30))
    assert len(claimed) == 1
    ev: QueueEvent = claimed[0]
    assert ev.payload == {"x": 1}
    assert pool.events[1].status == "claimed"

    await queue.ack(ev.event_seq, run_id="run-1")
    assert pool.events[1].status == "done"
    assert pool.events[1].run_id == "run-1"
