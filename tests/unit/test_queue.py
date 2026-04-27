"""Tests for AsyncioEventQueue."""

from __future__ import annotations

import asyncio

import pytest

from d3bs.core.queue import AsyncioEventQueue, EventQueue
from d3bs.core.webhooks import PipelineEvent


def _make_event(event_id: str = "evt-1") -> PipelineEvent:
    return PipelineEvent(
        event_id=event_id,
        event_type="jira.ticket_triggered",
        ticket_id="PROJ-1",
        mr_id=None,
        repo_path="team/app",
        repo_host="gitlab.example.com",
        payload={},
    )


async def test_put_and_get():
    q = AsyncioEventQueue()
    event = _make_event()
    await q.put(event)
    result = await q.get()
    assert result.event_id == event.event_id


async def test_qsize():
    q = AsyncioEventQueue()
    assert q.qsize() == 0
    await q.put(_make_event("e1"))
    assert q.qsize() == 1
    await q.put(_make_event("e2"))
    assert q.qsize() == 2
    await q.get()
    assert q.qsize() == 1


async def test_maxsize_blocks():
    """Putting into a full queue should block until space is available."""
    q = AsyncioEventQueue(maxsize=1)
    await q.put(_make_event("first"))
    assert q.qsize() == 1

    # This put should block — wrap in wait_for with short timeout
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(q.put(_make_event("second")), timeout=0.05)


async def test_fifo_order():
    q = AsyncioEventQueue()
    for i in range(5):
        await q.put(_make_event(f"e{i}"))
    results = [await q.get() for _ in range(5)]
    assert [r.event_id for r in results] == [f"e{i}" for i in range(5)]


def test_implements_protocol():
    q = AsyncioEventQueue()
    assert isinstance(q, EventQueue)


async def test_task_done_and_join():
    q = AsyncioEventQueue()
    await q.put(_make_event("e"))
    item = await q.get()
    assert item.event_id == "e"
    q.task_done()
    # join should return immediately
    await asyncio.wait_for(q.join(), timeout=1.0)
