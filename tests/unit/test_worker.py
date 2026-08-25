"""Tests for WorkerPool."""

from __future__ import annotations

import asyncio
import contextlib
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig, SandboxConfig
from d3bs.core.queue import AsyncioEventQueue
from d3bs.core.webhooks import PipelineEvent
from d3bs.core.worker import WorkerPool


def _make_config() -> DevflowConfig:
    return DevflowConfig(
        default_model="claude-3-5-sonnet-20241022",
        log_level="INFO",
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="tok"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="tok"),
            ),
        },
    )


def _make_event(
    event_type: str = "jira.ticket_triggered",
    ticket_id: str | None = "PROJ-1",
    mr_id: str | None = None,
    event_id: str = "evt-1",
) -> PipelineEvent:
    return PipelineEvent(
        event_id=event_id,
        event_type=event_type,
        ticket_id=ticket_id,
        mr_id=mr_id,
        repo_path="team/app",
        repo_host="gitlab.example.com",
        payload={},
    )


@pytest.fixture
def config():
    return _make_config()


@pytest.fixture
def queue():
    return AsyncioEventQueue()


async def test_routes_ticket_event_to_solve_ticket(config, queue):
    """Worker routes jira.ticket_triggered to solve_ticket."""
    mock_result = MagicMock(status="merged-ready")
    mock_solve = AsyncMock(return_value=mock_result)

    event = _make_event(event_type="jira.ticket_triggered", ticket_id="PROJ-10")
    await queue.put(event)

    with patch("d3bs.core.worker.solve_ticket", mock_solve):
        pool = WorkerPool(queue=queue, config=config, concurrency=1)
        await pool.start()
        await asyncio.wait_for(queue.join(), timeout=5.0)
        await pool.stop()

    mock_solve.assert_called_once()
    call_args = mock_solve.call_args
    assert call_args.args[0] == "PROJ-10"


async def test_routes_mr_event_to_handle_comments(config, queue):
    """Worker routes gitlab.note_added to handle_comments."""
    mock_result = MagicMock(status="resolved")
    mock_handle = AsyncMock(return_value=mock_result)

    event = _make_event(
        event_type="gitlab.note_added", ticket_id=None, mr_id="42", event_id="evt-gl"
    )
    await queue.put(event)

    with patch("d3bs.core.worker.handle_comments", mock_handle):
        pool = WorkerPool(queue=queue, config=config, concurrency=1)
        await pool.start()
        await asyncio.wait_for(queue.join(), timeout=5.0)
        await pool.stop()

    mock_handle.assert_called_once()
    call_args = mock_handle.call_args
    assert call_args.args[0] == "42"


async def test_failure_logs_and_continues(config, queue):
    """Worker should not crash on pipeline failure; continues processing."""
    call_count = 0

    async def _flaky(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("simulated pipeline failure")
        return MagicMock(status="merged-ready")

    await queue.put(_make_event(event_id="fail-evt"))
    await queue.put(_make_event(event_id="ok-evt"))

    with patch("d3bs.core.worker.solve_ticket", _flaky):
        pool = WorkerPool(queue=queue, config=config, concurrency=1)
        await pool.start()
        await asyncio.wait_for(queue.join(), timeout=5.0)
        await pool.stop()

    assert call_count == 2
    assert pool.status_counts["failed"] >= 1
    assert pool.status_counts["completed"] >= 1


async def test_advisory_lock_serializes_same_ticket(config, queue):
    """Two events for the same ticket must not run concurrently."""
    order: list[str] = []
    running: list[str] = []

    async def _track(ticket_id, *, repo, config, **kwargs):
        running.append(ticket_id)
        assert len(running) == 1, f"Concurrent run detected! running={running}"
        await asyncio.sleep(0.05)
        order.append(ticket_id)
        running.pop()
        return MagicMock(status="merged-ready")

    for i in range(3):
        await queue.put(_make_event(ticket_id="PROJ-1", event_id=f"evt-lock-{i}"))

    with patch("d3bs.core.worker.solve_ticket", _track):
        pool = WorkerPool(queue=queue, config=config, concurrency=3)
        await pool.start()
        await asyncio.wait_for(queue.join(), timeout=10.0)
        await pool.stop()

    assert len(order) == 3


async def test_status_counts(config, queue):
    """Status counts should track running/completed/failed."""
    mock_result = MagicMock(status="merged-ready")
    mock_solve = AsyncMock(return_value=mock_result)

    for i in range(3):
        await queue.put(_make_event(event_id=f"evt-{i}", ticket_id=f"PROJ-{i}"))

    with patch("d3bs.core.worker.solve_ticket", mock_solve):
        pool = WorkerPool(queue=queue, config=config, concurrency=2)
        await pool.start()
        await asyncio.wait_for(queue.join(), timeout=5.0)
        await pool.stop()

    assert pool.status_counts["completed"] == 3
    assert pool.status_counts["running"] == 0


async def test_cancellation_calls_task_done_exactly_once() -> None:
    """Regression: the cancel path used to call task_done() twice (once in
    an except-branch, again in finally), raising ValueError from
    asyncio.Queue during graceful shutdown with an in-flight event."""
    import asyncio
    from unittest.mock import AsyncMock

    from d3bs.core.queue import AsyncioEventQueue
    from d3bs.core.webhooks import PipelineEvent
    from d3bs.core.worker import WorkerPool

    queue = AsyncioEventQueue()
    calls = 0
    original = queue.task_done

    def counting_task_done() -> None:
        nonlocal calls
        calls += 1
        original()

    queue.task_done = counting_task_done  # type: ignore[method-assign]

    started = asyncio.Event()

    pool = WorkerPool(queue=queue, config=AsyncMock(), concurrency=1)

    async def hang(event: PipelineEvent) -> None:
        started.set()
        await asyncio.Event().wait()  # block until cancelled

    pool._process_event = hang  # type: ignore[method-assign]

    await queue.put(
        PipelineEvent(
            event_id="e1",
            event_type="jira.ticket_triggered",
            ticket_id="T-1",
            mr_id=None,
            repo_path="g/r",
            repo_host="gitlab.example.com",
            payload={},
        )
    )
    task = asyncio.create_task(pool._worker(0))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, 2)
    assert calls == 1  # exactly once, no ValueError
