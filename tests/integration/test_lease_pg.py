"""Lease mechanics: claim races, heartbeat ownership, reaper grace."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from d3bs.hosted.lease import (
    claim_due_runs,
    heartbeat,
    reap_expired,
    release_run,
)
from d3bs.hosted.tenants import create_tenant

from ..store_contract import _mk_run

pytestmark = pytest.mark.requires_postgres


@pytest.fixture
async def pool(pg_store):  # type: ignore[no-untyped-def]
    p = await pg_store._pool()
    await create_tenant(p, "acme")
    return p


async def _park_due(pg_store, pool, run_id: str) -> None:  # type: ignore[no-untyped-def]
    await _mk_run(pg_store, run_id)
    await pool.execute(
        "UPDATE workflow_runs SET status = 'parked', wake_at = now() - interval '1s'"
        " WHERE run_id = $1",
        run_id,
    )


async def test_two_claimers_never_share(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    for i in range(30):
        await _park_due(pg_store, pool, f"r{i}")

    async def drain(owner: str) -> set[str]:
        got: set[str] = set()
        while True:
            claimed = await claim_due_runs(pool, owner=owner, limit=4)
            if not claimed:
                return got
            got |= {c.run_id for c in claimed}

    a, b = await asyncio.gather(drain("w-a"), drain("w-b"))
    # Disjointness + completeness are the invariants. "Both claimed at
    # least one" is scheduler-timing-dependent on a single event loop
    # (flaky); real cross-process participation is proven, tolerant of
    # the analogous multi-process startup race via bounded retry, by
    # test_worker_two_process.test_two_workers_both_participate.
    assert len(a | b) == 30 and a.isdisjoint(b)


async def test_resume_request_rides_the_claim(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await _mk_run(pg_store, "rq")
    # parked with a FUTURE wake — not due — but resume was requested
    await pool.execute(
        "UPDATE workflow_runs SET status = 'parked',"
        " wake_at = now() + interval '1 hour',"
        " resume_requested_at = now(), resume_force = true WHERE run_id = 'rq'"
    )
    claimed = await claim_due_runs(pool, owner="w", limit=5)
    assert [(c.run_id, c.force) for c in claimed] == [("rq", True)]
    # the intent is consumed by the claim
    row = await pool.fetchrow(
        "SELECT resume_requested_at, resume_force, owner_id FROM workflow_runs"
        " WHERE run_id = 'rq'"
    )
    assert row is not None
    assert row["resume_requested_at"] is None and row["resume_force"] is False
    assert row["owner_id"] == "w"


async def test_heartbeat_renews_only_own_runs(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await _park_due(pg_store, pool, "mine")
    await _park_due(pg_store, pool, "theirs")
    mine = await claim_due_runs(pool, owner="w-1", limit=1)
    theirs = await claim_due_runs(pool, owner="w-2", limit=1)
    assert len(mine) == 1 and len(theirs) == 1

    # epoch=0: these runs were only ever created (_park_due -> _mk_run)
    # and lease-claimed — nothing has called engine.resume() to acquire
    # (bump) owner_epoch, so 0 is their only possible current value.
    renewed = await heartbeat(
        pool, owner="w-1", runs={mine[0].run_id: 0, theirs[0].run_id: 0}
    )
    # only the run w-1 owns renews; the other id signals lost ownership
    assert renewed == {mine[0].run_id}


async def test_heartbeat_refuses_renewal_when_epoch_has_moved_on(
    pg_store, pool
) -> None:  # type: ignore[no-untyped-def]
    """Phase 2.1: a reaped worker's heartbeat must not resurrect its
    lease. ``owner_id`` alone is not enough — the reaper clears it, but
    a worker whose heartbeat is merely slow (not dead) can still hold a
    stale local belief about which epoch it acquired. If some later
    ``acquire_run`` bumped ``owner_epoch`` since (a new owner's
    ``engine.resume()``), the renewal must exclude that run — exactly
    like an ordinary ownership loss — even if ``owner_id`` still
    happens to read back as this worker's (e.g. reaped, then reclaimed
    by ANOTHER worker who has not yet driven far enough to change
    owner_id... the epoch is the authoritative signal, not owner_id
    alone)."""
    await _park_due(pg_store, pool, "acquired")
    claimed = await claim_due_runs(pool, owner="w-1", limit=1)
    assert len(claimed) == 1
    # Simulate this worker's engine having acquired epoch 0 -> 1 at the
    # start of its drive (what the `on_acquired` callback captures)...
    await pool.execute(
        "UPDATE workflow_runs SET owner_epoch = 1 WHERE run_id = 'acquired'"
    )
    # ...then a reap + reclaim bumps it again, to 2, while this
    # worker's heartbeat still believes it holds epoch 1.
    await pool.execute(
        "UPDATE workflow_runs SET owner_epoch = 2, owner_id = 'w-1'"
        " WHERE run_id = 'acquired'"
    )
    renewed = await heartbeat(pool, owner="w-1", runs={"acquired": 1})
    assert renewed == set()  # excluded — epoch mismatch, not just owner_id
    # the CURRENT epoch renews fine (proving the row itself is healthy;
    # only the STALE epoch's renewal is refused).
    renewed = await heartbeat(pool, owner="w-1", runs={"acquired": 2})
    assert renewed == {"acquired"}


async def test_release_and_reclaim(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await _park_due(pg_store, pool, "rr")
    claimed = await claim_due_runs(pool, owner="w", limit=1)
    assert len(claimed) == 1
    # while leased, nobody else can claim it (still parked + lease held)
    assert await claim_due_runs(pool, owner="w2", limit=1) == []
    await release_run(pool, "rr", owner="w")
    again = await claim_due_runs(pool, owner="w2", limit=1)
    assert [c.run_id for c in again] == ["rr"]


async def test_reaper_respects_grace(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await _mk_run(pg_store, "stalled")
    await _mk_run(pg_store, "healthy")
    # stalled: running, lease expired well past grace
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = 'w-dead',"
        " lease_expires_at = now() - interval '60s' WHERE run_id = 'stalled'"
    )
    # healthy: running, lease expired but INSIDE the grace window
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = 'w-live',"
        " lease_expires_at = now() - interval '5s' WHERE run_id = 'healthy'"
    )
    reaped = await reap_expired(pool, grace=timedelta(seconds=15))
    assert reaped == ["stalled"]
    row = await pool.fetchrow(
        "SELECT status, wake_at, owner_id FROM workflow_runs WHERE run_id = 'stalled'"
    )
    assert row is not None
    assert row["status"] == "parked" and row["wake_at"] is not None
    assert row["owner_id"] is None
    # reclaimable immediately
    claimed = await claim_due_runs(pool, owner="w-new", limit=5)
    assert "stalled" in {c.run_id for c in claimed}


async def test_reaper_sweeps_orphaned_running_with_no_lease(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    """H11: a run 'running' with NO lease at all (not merely expired —
    e.g. a dispatch/drive crashed inside the process, alive long enough
    for its own ``finally`` to clear the lease via ``release_run`` but
    not to re-park or finalize the row). There is no lease timestamp to
    compare against, so the reaper ages it out via ``updated_at``
    instead, on the same grace window."""
    await _mk_run(pg_store, "orphan")
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = NULL,"
        " lease_expires_at = NULL, updated_at = now() - interval '60s'"
        " WHERE run_id = 'orphan'"
    )
    reaped = await reap_expired(pool, grace=timedelta(seconds=15))
    assert reaped == ["orphan"]
    row = await pool.fetchrow(
        "SELECT status, status_reason, wake_at, owner_id FROM workflow_runs"
        " WHERE run_id = 'orphan'"
    )
    assert row is not None
    assert row["status"] == "parked" and row["wake_at"] is not None
    assert row["owner_id"] is None
    assert "orphan" in (row["status_reason"] or "").lower()
    # reclaimable immediately, exactly like an ordinary expired lease
    claimed = await claim_due_runs(pool, owner="w-new", limit=5)
    assert "orphan" in {c.run_id for c in claimed}


async def test_reaper_leaves_fresh_orphan_inside_grace(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    """A running-with-no-lease row that was JUST created (updated_at
    recent) is not yet an orphan — the dispatching worker may simply be
    a moment away from registering its heartbeat."""
    await _mk_run(pg_store, "fresh")
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = NULL,"
        " lease_expires_at = NULL WHERE run_id = 'fresh'"
    )
    reaped = await reap_expired(pool, grace=timedelta(seconds=15))
    assert "fresh" not in reaped
    row = await pool.fetchrow("SELECT status FROM workflow_runs WHERE run_id = 'fresh'")
    assert row is not None and row["status"] == "running"


async def test_request_resume_recovers_orphan_truthfully(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    """H11: ``request_resume`` used to match only 'parked' rows, so a
    run orphaned as 'running' with no lease made the resume API return
    202 while updating zero rows. It must now match that case too, move
    the row to 'parked' + resume-requested (claim_due_runs's only entry
    point), and report truthfully whether it actually did anything."""
    await _mk_run(pg_store, "stuck")
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = NULL,"
        " lease_expires_at = NULL WHERE run_id = 'stuck'"
    )
    assert await pg_store.is_orphaned_running("stuck") is True

    matched = await pg_store.request_resume("stuck", force=False)
    assert matched is True

    row = await pool.fetchrow(
        "SELECT status, resume_requested_at FROM workflow_runs WHERE run_id = 'stuck'"
    )
    assert row is not None
    assert row["status"] == "parked" and row["resume_requested_at"] is not None
    claimed = await claim_due_runs(pool, owner="w", limit=5)
    assert "stuck" in {c.run_id for c in claimed}

    # a run that is actively leased (valid lease, still running) is
    # correctly left alone — not "recoverable this way".
    await _mk_run(pg_store, "actively-driving")
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = 'w-live',"
        " lease_expires_at = now() + interval '30s' WHERE run_id = 'actively-driving'"
    )
    assert await pg_store.request_resume("actively-driving", force=False) is False

    # an unknown run_id is truthfully a no-op too.
    assert await pg_store.request_resume("does-not-exist", force=False) is False
