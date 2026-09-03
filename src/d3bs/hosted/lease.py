"""Run claim / lease / heartbeat / reaper — multi-worker correctness.

Every path into ``engine.resume`` goes through a claim: workers race
``claim_due_runs`` (SKIP LOCKED), the winner stamps ``owner_id`` +
``lease_expires_at``, heartbeats renew, and a reaper returns runs whose
lease expired past a grace period to the claimable pool. Resume intent
(``resume_requested_at``/``resume_force``, written by the serve API)
rides the same claim — no separate queue events.

A dispatching worker (``hosted.dispatch``) stamps the lease in the SAME
insert that creates the run (``PostgresWorkflowStore.create_run`` with
``lease_owner``/``lease_expires_at``), so ``running``/``parked``-and-
leased rows never exist without a lease for longer than one statement
— H11's crash window between "row created" and "row leased" is closed
at the source. ``reap_expired`` still additionally sweeps rows that
somehow end up ``running`` with NO lease at all (``lease_expires_at IS
NULL``) — e.g. a worker process alive-but-crashing inside a drive after
``set_run_status(..., "running")`` but before it re-parks or finalizes,
whose ``finally`` still runs ``release_run`` and clears the lease.
``updated_at`` (present since schema v1) stands in for "how long has
this been sitting orphaned" since there is no lease timestamp to check.

Double-driver window (Phase 2.1, documented in docs/hosted.md): a
worker stalled longer than lease+grace can be reaped and its run
reclaimed; when it wakes it may still complete one more node's WORK
before its next failed heartbeat cancels it, but that node's
completion WRITE is fenced by owner_epoch (``core.workflow.
store_protocol`` / ``engine.StaleOwnerError``) — the reclaiming
worker's ``resume()`` bumped the epoch, so the stalled worker's write
carries a now-stale value and is rejected, not silently accepted. Only
the ACTION's side effect (not the store write) can still happen twice
in that narrow window, same as any non-idempotent action re-run after
a crash — the journal's per-``node_id:seq`` idempotency and the global
sequence bound that blast radius; task-per-run sandboxing closes it
fully. ``heartbeat`` additionally carries each run's acquired epoch
(see its own docstring) so a reaped worker's heartbeat cannot itself
resurrect a lease a new owner already holds.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import asyncpg

DEFAULT_LEASE = timedelta(seconds=60)
DEFAULT_GRACE = timedelta(seconds=15)


@dataclass(frozen=True)
class ClaimedRun:
    run_id: str
    tenant_id: str
    force: bool


async def claim_due_runs(
    pool: asyncpg.Pool,
    *,
    owner: str,
    limit: int,
    lease: timedelta = DEFAULT_LEASE,
) -> list[ClaimedRun]:
    """Claim parked runs that are due (timer elapsed) or resume-requested."""
    rows = await pool.fetch(
        """
        WITH due AS (
            SELECT run_id, resume_force FROM workflow_runs
            WHERE status = 'parked'
              AND (
                (wake_at IS NOT NULL AND wake_at <= now())
                OR resume_requested_at IS NOT NULL
              )
              AND (lease_expires_at IS NULL OR lease_expires_at < now())
            ORDER BY wake_at ASC NULLS FIRST
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE workflow_runs r
        SET owner_id = $2, lease_expires_at = now() + $3::interval, claimed_at = now(),
            resume_requested_at = NULL, resume_force = false, updated_at = now()
        FROM due WHERE r.run_id = due.run_id
        RETURNING r.run_id, r.tenant_id, due.resume_force AS force
        """,
        limit,
        owner,
        lease,
    )
    return [
        ClaimedRun(run_id=r["run_id"], tenant_id=r["tenant_id"], force=r["force"])
        for r in rows
    ]


async def heartbeat(
    pool: asyncpg.Pool,
    *,
    owner: str,
    runs: dict[str, int],
    lease: timedelta = DEFAULT_LEASE,
) -> set[str]:
    """Renew leases this owner still holds; the caller must cancel any
    run whose id is missing from the returned set (ownership lost).

    ``runs`` maps run_id -> the ``owner_epoch`` this worker's engine
    acquired when it started driving that run (Phase 2.1). A renewal
    only matches a row that STILL has that exact epoch — if some later
    ``acquire_run`` has since bumped it (this run was reaped and
    reclaimed by another worker while this one was merely slow, not
    dead), the row is silently excluded from the returned set exactly
    like an ownership loss, so a reaped worker's heartbeat can never
    resurrect a lease a new owner already holds. The old owner's OWN
    writes are separately fenced at the store regardless (every
    run-keyed write carries its epoch) — this is defense in depth, not
    the only thing preventing a stale write.
    """
    if not runs:
        return set()
    run_ids = list(runs.keys())
    epochs = [runs[rid] for rid in run_ids]
    rows = await pool.fetch(
        "UPDATE workflow_runs r"
        " SET lease_expires_at = now() + $2::interval, updated_at = now()"
        " FROM (SELECT unnest($3::text[]) AS run_id, unnest($4::bigint[]) AS epoch) AS h"
        " WHERE r.run_id = h.run_id AND r.owner_id = $1 AND r.owner_epoch = h.epoch"
        " RETURNING r.run_id",
        owner,
        lease,
        run_ids,
        epochs,
    )
    return {r["run_id"] for r in rows}


async def poll_cancel_requested(pool: asyncpg.Pool, run_ids: list[str]) -> set[str]:
    """PR 2.3: one batch query per heartbeat tick for every run this
    worker currently drives — the run ids whose ``cancel_requested``
    flag is set. The caller cancels each local drive task the same way
    an ordinary lease loss does (``HostedWorker._cancel_active``); the
    engine's own ``CancelledError`` handler tells a genuine cancel
    request apart from an unrelated cancellation by re-reading the same
    flag and writes the terminal ``cancelled`` status itself."""
    if not run_ids:
        return set()
    rows = await pool.fetch(
        "SELECT run_id FROM workflow_runs"
        " WHERE run_id = ANY($1::text[]) AND cancel_requested",
        run_ids,
    )
    return {r["run_id"] for r in rows}


async def release_run(pool: asyncpg.Pool, run_id: str, *, owner: str) -> None:
    """Drop the lease after the engine returned (terminal or re-parked)."""
    await pool.execute(
        "UPDATE workflow_runs SET owner_id = NULL, lease_expires_at = NULL,"
        " updated_at = now() WHERE run_id = $1 AND owner_id = $2",
        run_id,
        owner,
    )


async def reap_expired(
    pool: asyncpg.Pool, *, grace: timedelta = DEFAULT_GRACE
) -> list[str]:
    """Expired-lease 'running' rows go back to claimable 'parked'.

    Two cases share one sweep:
      - the ordinary one: a lease was stamped and it expired past grace.
      - the orphan (H11): status is 'running' but ``lease_expires_at``
        is NULL — nobody holds this run at all, and it will never
        satisfy the ordinary case's ``< now() - grace`` check because
        that compares against a timestamp that doesn't exist. Use
        ``updated_at`` (present since schema v1) as the "how long has
        this sat orphaned" clock instead, with the same grace window.

    ``wake_at`` is NULL while running (store invariant), so COALESCE
    re-wakes reclaimed runs immediately without clobbering a real timer.
    """
    rows = await pool.fetch(
        """
        UPDATE workflow_runs
        SET status = 'parked',
            status_reason = CASE
                WHEN lease_expires_at IS NULL THEN 'orphaned (no lease); reclaimed'
                ELSE 'lease expired; reclaimed'
            END,
            wake_at = COALESCE(wake_at, now()),
            owner_id = NULL, lease_expires_at = NULL, updated_at = now()
        WHERE (status = 'running' AND lease_expires_at IS NOT NULL
               AND lease_expires_at < now() - $1::interval)
           OR (status = 'running' AND lease_expires_at IS NULL
               AND updated_at < now() - $1::interval)
        RETURNING run_id
        """,
        grace,
    )
    return [r["run_id"] for r in rows]
