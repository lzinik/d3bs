"""Run claim / lease / heartbeat / reaper — multi-worker correctness.

Every path into ``engine.resume`` goes through a claim: workers race
``claim_due_runs`` (SKIP LOCKED), the winner stamps ``owner_id`` +
``lease_expires_at``, heartbeats renew, and a reaper returns runs whose
lease expired past a grace period to the claimable pool. Resume intent
(``resume_requested_at``/``resume_force``, written by the serve API)
rides the same claim — no separate queue events.

Residual double-driver window (documented in docs/hosted.md): a worker
stalled longer than lease+grace can be reaped and its run reclaimed;
when it wakes it may complete one more node before its next failed
heartbeat cancels it. The journal's per-``node_id:seq`` idempotency and
the global sequence bound the blast radius to a non-idempotent action
inside that window.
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
    run_ids: list[str],
    lease: timedelta = DEFAULT_LEASE,
) -> set[str]:
    """Renew leases this owner still holds; the caller must cancel any
    run whose id is missing from the returned set (ownership lost)."""
    if not run_ids:
        return set()
    rows = await pool.fetch(
        "UPDATE workflow_runs SET lease_expires_at = now() + $3::interval, updated_at = now()"
        " WHERE owner_id = $1 AND run_id = ANY($2::text[])"
        " RETURNING run_id",
        owner,
        run_ids,
        lease,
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

    ``wake_at`` is NULL while running (store invariant), so COALESCE
    re-wakes reclaimed runs immediately without clobbering a real timer.
    """
    rows = await pool.fetch(
        """
        UPDATE workflow_runs
        SET status = 'parked', status_reason = 'lease expired; reclaimed',
            wake_at = COALESCE(wake_at, now()),
            owner_id = NULL, lease_expires_at = NULL, updated_at = now()
        WHERE status = 'running' AND lease_expires_at IS NOT NULL
          AND lease_expires_at < now() - $1::interval
        RETURNING run_id
        """,
        grace,
    )
    return [r["run_id"] for r in rows]


async def mark_running(
    pool: asyncpg.Pool, run_id: str, *, owner: str, lease: timedelta = DEFAULT_LEASE
) -> None:
    """Stamp a freshly-created run (webhook dispatch path) with a lease
    before driving it, so the reaper can recover a crashed dispatch."""
    await pool.execute(
        "UPDATE workflow_runs SET owner_id = $2, lease_expires_at = now() + $3::interval,"
        " claimed_at = now(), updated_at = now() WHERE run_id = $1",
        run_id,
        owner,
        lease,
    )
