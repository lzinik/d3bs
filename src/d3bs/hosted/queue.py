"""PostgresWorkQueue — the hosted work queue over ``queue_events``.

At-least-once with SKIP LOCKED claims, visibility-based redelivery,
bounded attempts with dead-lettering, and per-tenant idempotency via
``UNIQUE (tenant_id, event_id)``. Acked rows are retained (status
``done``) — the exit harness asserts on them; pruning is a later
operational concern.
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
        rows = await self._pool.fetch(
            """
            WITH c AS (
                SELECT event_seq FROM queue_events
                WHERE (status = 'ready' AND visible_at <= now())
                   OR (status = 'claimed' AND claim_expires_at < now())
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
            )
            for r in rows
        ]

    async def ack(self, event_seq: int) -> None:
        await self._pool.execute(
            "UPDATE queue_events SET status = 'done', claim_expires_at = NULL"
            " WHERE event_seq = $1",
            event_seq,
        )

    async def nack(
        self, event_seq: int, *, retry_in: timedelta, error: str | None = None
    ) -> None:
        await self._pool.execute(
            """
            UPDATE queue_events
            SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'ready' END,
                visible_at = now() + $2,
                claim_expires_at = NULL,
                last_error = $3
            WHERE event_seq = $1
            """,
            event_seq,
            retry_in,
            error,
        )
