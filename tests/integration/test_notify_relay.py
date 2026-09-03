"""LISTEN/NOTIFY fan-out: worker-side publisher → serve-side relay."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from d3bs.api.events import SNAPSHOT_EVENT, EventBus
from d3bs.hosted.notify import MAX_NOTIFY_BYTES, NotifyPublisher, NotifyRelay

pytestmark = pytest.mark.requires_postgres


async def test_publish_reaches_relay_bus(pg_store, pg_dsn) -> None:  # type: ignore[no-untyped-def]
    pool = await pg_store._pool()
    bus = EventBus()
    queue = bus.subscribe("r-notify")
    relay = NotifyRelay(pg_dsn, bus)
    relay_task = asyncio.create_task(relay.run())
    publisher = NotifyPublisher(pool)
    pub_task = asyncio.create_task(publisher.run())
    try:
        for _ in range(50):  # wait for the LISTEN connection
            if relay.connected:
                break
            await asyncio.sleep(0.1)
        assert relay.connected

        publisher.enqueue(
            {"event": "node.complete", "run_id": "r-notify", "node": "a", "status": "ok"}
        )
        payload = await asyncio.wait_for(queue.get(), 5)
        assert payload["event"] == "node.complete" and payload["node"] == "a"

        # oversized payloads are slimmed with a truncation flag
        publisher.enqueue(
            {
                "event": "node.complete",
                "run_id": "r-notify",
                "status": "ok",
                "blob": "x" * (MAX_NOTIFY_BYTES + 100),
            }
        )
        payload = await asyncio.wait_for(queue.get(), 5)
        assert payload.get("truncated") is True
        assert "blob" not in payload
        assert payload["run_id"] == "r-notify"
    finally:
        relay_task.cancel()
        pub_task.cancel()
        await asyncio.gather(relay_task, pub_task, return_exceptions=True)


async def test_publisher_never_drops_terminal_event_under_pressure(
    pg_store,  # type: ignore[no-untyped-def]
) -> None:
    """M15: a full ``NotifyPublisher`` queue drops the NEW non-terminal
    event, but a ``workflow.complete`` payload must never be the one
    dropped — even when the oldest queued items are themselves other
    runs' terminal payloads (those get held and put back, not
    displaced)."""
    pool = await pg_store._pool()
    publisher = NotifyPublisher(pool, maxsize=3)

    # Fill the queue: two terminal payloads (other runs) then one
    # non-terminal one, at capacity.
    publisher.enqueue({"event": "workflow.complete", "run_id": "r-a", "status": "done"})
    publisher.enqueue({"event": "workflow.complete", "run_id": "r-b", "status": "done"})
    publisher.enqueue({"event": "node.start", "run_id": "r-c"})
    assert publisher._queue.qsize() == 3

    # A non-terminal arrival is simply dropped when full.
    publisher.enqueue({"event": "node.start", "run_id": "r-d"})
    assert publisher._queue.qsize() == 3

    # A terminal arrival must be enqueued — evicting the non-terminal
    # r-c payload, never r-a's or r-b's still-pending completions.
    publisher.enqueue({"event": "workflow.complete", "run_id": "r-e", "status": "done"})
    drained = [publisher._queue.get_nowait() for _ in range(publisher._queue.qsize())]
    run_ids = [d["run_id"] for d in drained]
    assert "r-a" in run_ids and "r-b" in run_ids and "r-e" in run_ids
    assert "r-c" not in run_ids
    assert all(d["event"] == "workflow.complete" for d in drained)


async def test_relay_emits_reconnect_snapshot_for_live_subscribers(
    pg_store, pg_dsn  # type: ignore[no-untyped-def]
) -> None:
    """M15: ``_emit_reconnect_snapshots`` (what a LISTEN reconnect
    triggers) re-reads a run's real state from the store and pushes it
    as a `SNAPSHOT_EVENT` payload to every run with a live subscriber —
    exactly what a subscriber needs to reconcile whatever NOTIFY traffic
    it missed while the connection was down."""
    await pg_store.create_run(
        run_id="r-snap", workflow_name="wf", doc_json="{}", trigger={}
    )
    bus = EventBus()
    queue = bus.subscribe("r-snap")
    relay = NotifyRelay(pg_dsn, bus, store=pg_store)

    await relay._emit_reconnect_snapshots()

    payload = await asyncio.wait_for(queue.get(), 5)
    assert payload["event"] == SNAPSHOT_EVENT
    assert payload["run_id"] == "r-snap"
    assert payload["terminal"] is False
    snapshot = payload["snapshot"]
    assert snapshot["replay"] is True
    assert snapshot["run"]["run_id"] == "r-snap"
    assert snapshot["run"]["status"] == "running"


async def test_relay_reconnect_snapshot_marks_terminal_runs(
    pg_store, pg_dsn  # type: ignore[no-untyped-def]
) -> None:
    await pg_store.create_run(
        run_id="r-done", workflow_name="wf", doc_json="{}", trigger={}
    )
    await pg_store.set_run_status("r-done", "done", epoch=0)
    bus = EventBus()
    queue = bus.subscribe("r-done")
    relay = NotifyRelay(pg_dsn, bus, store=pg_store)

    await relay._emit_reconnect_snapshots()

    payload = await asyncio.wait_for(queue.get(), 5)
    assert payload["terminal"] is True
    assert payload["snapshot"]["run"]["status"] == "done"


async def test_relay_real_reconnect_triggers_snapshot(
    pg_store, pg_dsn, monkeypatch: pytest.MonkeyPatch  # type: ignore[no-untyped-def]
) -> None:
    """End-to-end: an actual LISTEN connection drop (not just a direct
    call to the helper) makes ``NotifyRelay.run`` reconnect and emit the
    snapshot — the first connect at process start must NOT emit one."""
    await pg_store.create_run(
        run_id="r-real-reconnect", workflow_name="wf", doc_json="{}", trigger={}
    )
    bus = EventBus()
    queue = bus.subscribe("r-real-reconnect")
    relay = NotifyRelay(pg_dsn, bus, store=pg_store)

    conns: list[asyncpg.Connection] = []
    real_connect = asyncpg.connect

    async def capturing_connect(*a: object, **kw: object) -> asyncpg.Connection:
        conn = await real_connect(*a, **kw)  # type: ignore[arg-type]
        conns.append(conn)
        return conn

    monkeypatch.setattr(asyncpg, "connect", capturing_connect)

    relay_task = asyncio.create_task(relay.run())
    try:
        for _ in range(50):
            if relay.connected:
                break
            await asyncio.sleep(0.1)
        assert relay.connected
        assert queue.empty()  # the first connect emits nothing

        await conns[0].close()  # force the drop the relay must notice

        payload = await asyncio.wait_for(queue.get(), 10)
        assert payload["event"] == SNAPSHOT_EVENT
        assert payload["snapshot"]["replay"] is True
        assert len(conns) == 2  # reconnected on a fresh connection
    finally:
        relay_task.cancel()
        await asyncio.gather(relay_task, return_exceptions=True)
