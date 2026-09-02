"""PostgresWorkQueue — the hosted work queue over ``queue_events``.

At-least-once with SKIP LOCKED claims, visibility-based redelivery,
bounded attempts with dead-lettering, and per-tenant idempotency via
``UNIQUE (tenant_id, event_id)``. Acked rows are retained (status
``done``) — the exit harness asserts on them; pruning is a later
operational concern.

``run_id`` is stamped by ``ack`` the moment a dispatched event's run
exists and is durable, BEFORE that run is driven (C3) — a worker never
holds a claim open for the duration of a drive. If an already-acked
row somehow comes back for redelivery (only reachable if something
else reopens it; ``nack`` itself refuses to), ``run_id`` tells the
caller to adopt the existing run instead of creating a duplicate
(``hosted.dispatch.dispatch_event``).
"""

from __future__ import annotations

import json
from datetime import timedelta

import asyncpg

from ..core.workflow.work_queue import QueueEvent

__all__ = ["PostgresWorkQueue"]


class PostgresWorkQueue:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def put(self, event: QueueEvent) -> bool:
        seq = await self._pool.fetchval(
            "INSERT INTO queue_events (tenant_id, event_id, kind, payload_json)"
            " VALUES ($1, $2, $3, $4)"
            " ON CONFLICT (tenant_id, event_id) DO NOTHING"
            " RETURNING event_seq",
            event.tenant_id,
            event.event_id,
            event.kind,
            json.dumps(event.payload),
        )
        return seq is not None

    async def claim(
        self, *, owner: str, limit: int, lease: timedelta
    ) -> list[QueueEvent]:
        # M14: a claimed row already at its attempts budget must not be
        # re-claimed forever — ``dead_letter_exhausted`` is the sweep
        # that finally resolves it (claim() alone can't attempt+1 past
        # the budget without this guard).
        rows = await self._pool.fetch(
            """
            WITH c AS (
                SELECT event_seq FROM queue_events
                WHERE (status = 'ready' AND visible_at <= now())
                   OR (status = 'claimed' AND claim_expires_at < now()
                       AND attempts < max_attempts)
                ORDER BY event_seq
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE queue_events q
            SET status = 'claimed', claimed_by = $2,
                claim_expires_at = now() + $3, attempts = attempts + 1
            FROM c WHERE q.event_seq = c.event_seq
            RETURNING q.*
            """,
            limit,
            owner,
            lease,
        )
        return [
            QueueEvent(
                event_seq=r["event_seq"],
                tenant_id=r["tenant_id"],
                event_id=r["event_id"],
                kind=r["kind"],
                payload=json.loads(r["payload_json"]),
                attempts=r["attempts"],
                run_id=r["run_id"],
            )
            for r in rows
        ]

    async def ack(self, event_seq: int, *, run_id: str | None = None) -> None:
        await self._pool.execute(
            "UPDATE queue_events SET status = 'done', claim_expires_at = NULL,"
            " run_id = COALESCE($2, run_id) WHERE event_seq = $1",
            event_seq,
            run_id,
        )

    async def nack(
        self, event_seq: int, *, retry_in: timedelta, error: str | None = None
    ) -> None:
        # Guarded to 'claimed' only: an event ``dispatch_event`` already
        # acked (run created + durable) must never be silently reopened
        # by a stray/late nack racing the ack.
        await self._pool.execute(
            """
            UPDATE queue_events
            SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'ready' END,
                visible_at = now() + $2,
                claim_expires_at = NULL,
                last_error = $3
            WHERE event_seq = $1 AND status = 'claimed'
            """,
            event_seq,
            retry_in,
            error,
        )

    async def dead_letter_exhausted(self) -> list[int]:
        """M14: claimed rows whose claim expired at (or past) the
        attempts budget never satisfy ``claim``'s reclaim predicate
        again — sweep them to 'dead' explicitly, mirroring ``nack``'s
        dead-lettering, instead of leaving them stuck 'claimed'."""
        rows = await self._pool.fetch(
            """
            UPDATE queue_events
            SET status = 'dead', claim_expires_at = NULL,
                last_error = COALESCE(last_error, 'attempts exhausted')
            WHERE status = 'claimed' AND claim_expires_at < now()
              AND attempts >= max_attempts
            RETURNING event_seq
            """
        )
        return [r["event_seq"] for r in rows]
