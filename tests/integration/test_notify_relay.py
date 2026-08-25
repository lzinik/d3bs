"""LISTEN/NOTIFY fan-out: worker-side publisher → serve-side relay."""

from __future__ import annotations

import asyncio

import pytest

from d3bs.api.events import EventBus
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
