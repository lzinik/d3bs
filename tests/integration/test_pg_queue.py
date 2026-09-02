"""PostgresWorkQueue: idempotency, claim disjointness, redelivery, DLQ."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from d3bs.core.workflow.work_queue import QueueEvent, WorkQueue
from d3bs.hosted.queue import PostgresWorkQueue
from d3bs.hosted.tenants import create_tenant

pytestmark = pytest.mark.requires_postgres


@pytest.fixture
async def queue(pg_store):  # type: ignore[no-untyped-def]
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")
    return PostgresWorkQueue(pool)


def _evt(tenant: str, event_id: str, **payload: object) -> QueueEvent:
    return QueueEvent(tenant_id=tenant, event_id=event_id, payload=dict(payload))


async def test_satisfies_protocol(queue: PostgresWorkQueue) -> None:
    assert isinstance(queue, WorkQueue)


async def test_per_tenant_idempotency(queue: PostgresWorkQueue) -> None:
    assert await queue.put(_evt("acme", "delivery-1")) is True
    # duplicate within a tenant: rejected
    assert await queue.put(_evt("acme", "delivery-1")) is False
    # the SAME delivery id for another tenant: accepted (per-tenant keyspace)
    assert await queue.put(_evt("globex", "delivery-1")) is True

    claimed = await queue.claim(owner="w1", limit=10, lease=timedelta(seconds=30))
    assert sorted((e.tenant_id, e.event_id) for e in claimed) == [
        ("acme", "delivery-1"),
        ("globex", "delivery-1"),
    ]


async def test_concurrent_claimers_never_share(queue: PostgresWorkQueue) -> None:
    for i in range(200):
        await queue.put(_evt("acme", f"e{i}", i=i))

    async def drain(owner: str) -> list[int]:
        got: list[int] = []
        while True:
            batch = await queue.claim(owner=owner, limit=7, lease=timedelta(seconds=60))
            if not batch:
                return got
            for event in batch:
                assert event.event_seq is not None
                got.append(event.event_seq)
                await queue.ack(event.event_seq)

    a, b = await asyncio.gather(drain("w-a"), drain("w-b"))
    assert len(a) + len(b) == 200
    assert set(a).isdisjoint(set(b))
    assert len(a) > 0 and len(b) > 0  # both actually participated


async def test_redelivery_and_dead_letter(queue: PostgresWorkQueue, pg_store) -> None:  # type: ignore[no-untyped-def]
    await queue.put(_evt("acme", "flaky"))

    # claim + nack cycles until the attempts budget dead-letters it
    seen_attempts: list[int] = []
    for _ in range(5):  # max_attempts default = 5
        batch = await queue.claim(owner="w", limit=1, lease=timedelta(seconds=30))
        assert len(batch) == 1
        event = batch[0]
        seen_attempts.append(event.attempts)
        assert event.event_seq is not None
        await queue.nack(event.event_seq, retry_in=timedelta(0), error="boom")
    assert seen_attempts == [1, 2, 3, 4, 5]

    # dead: no longer claimable
    assert await queue.claim(owner="w", limit=1, lease=timedelta(seconds=30)) == []
    pool = await pg_store._pool()
    row = await pool.fetchrow(
        "SELECT status, last_error FROM queue_events WHERE event_id = 'flaky'"
    )
    assert row is not None and row["status"] == "dead" and row["last_error"] == "boom"


async def test_expired_claim_is_redelivered(queue: PostgresWorkQueue) -> None:
    await queue.put(_evt("acme", "stalled"))
    first = await queue.claim(owner="w-dead", limit=1, lease=timedelta(seconds=-1))
    assert len(first) == 1  # lease already expired (negative for the test)

    second = await queue.claim(owner="w-live", limit=1, lease=timedelta(seconds=60))
    assert len(second) == 1
    assert second[0].event_id == "stalled"
    assert second[0].attempts == 2  # redelivery counted


async def test_exhausted_claim_is_dead_lettered_not_reclaimed_forever(
    queue: PostgresWorkQueue, pg_store  # type: ignore[no-untyped-def]
) -> None:
    """M14: a claimed row already at its attempts budget must not be
    handed out again just because its claim expired — ``claim()``'s
    reclaim predicate now excludes it, and ``dead_letter_exhausted``
    finally resolves it instead of leaving it stuck 'claimed' forever."""
    await queue.put(_evt("acme", "poison"))
    for _ in range(4):  # max_attempts default = 5 → drive attempts to 4
        batch = await queue.claim(owner="w", limit=1, lease=timedelta(seconds=30))
        assert len(batch) == 1
        assert batch[0].event_seq is not None
        await queue.nack(batch[0].event_seq, retry_in=timedelta(0), error="boom")

    # 5th claim: at budget, and its claim lease is already expired.
    last = await queue.claim(owner="w-stuck", limit=1, lease=timedelta(seconds=-1))
    assert len(last) == 1 and last[0].attempts == 5
    last_seq = last[0].event_seq
    assert last_seq is not None

    # claim() must NOT reclaim it — attempts >= max_attempts excludes
    # it from the reclaim predicate even though its claim expired.
    assert await queue.claim(owner="w2", limit=1, lease=timedelta(seconds=30)) == []
    pool = await pg_store._pool()
    row = await pool.fetchrow("SELECT status FROM queue_events WHERE event_id = 'poison'")
    assert row is not None and row["status"] == "claimed"

    swept = await queue.dead_letter_exhausted()
    assert swept == [last_seq]
    row = await pool.fetchrow(
        "SELECT status, last_error FROM queue_events WHERE event_id = 'poison'"
    )
    assert row is not None and row["status"] == "dead" and row["last_error"]

    # idempotent: nothing left to sweep
    assert await queue.dead_letter_exhausted() == []


async def test_nack_is_a_no_op_once_acked(
    queue: PostgresWorkQueue, pg_store  # type: ignore[no-untyped-def]
) -> None:
    """A stray/late nack racing an ack must never reopen a done event —
    the redelivery-adoption path (hosted.dispatch) depends on an acked
    row staying acked."""
    await queue.put(_evt("acme", "raced"))
    batch = await queue.claim(owner="w", limit=1, lease=timedelta(seconds=30))
    assert len(batch) == 1 and batch[0].event_seq is not None
    seq = batch[0].event_seq
    await queue.ack(seq, run_id="run-123")

    await queue.nack(seq, retry_in=timedelta(0), error="late")

    pool = await pg_store._pool()
    row = await pool.fetchrow(
        "SELECT status, run_id FROM queue_events WHERE event_seq = $1", seq
    )
    assert row is not None
    assert row["status"] == "done"  # nack did not reopen it
    assert row["run_id"] == "run-123"
