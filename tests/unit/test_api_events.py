"""Web API live events: bus semantics, SSE frames, ContextVar rescue."""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest

from d3bs.api import create_app
from d3bs.api.events import EventBus, spawn_run_task
from d3bs.core.log import log_event
from d3bs.core.pipeline import StageResult
from d3bs.workflows import BUILTIN_WORKFLOWS

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH, TIMER_DOC, _registry
from .test_workflow_engine import _limits

# ---------------------------------------------------------------------------
#  EventBus semantics
# ---------------------------------------------------------------------------


async def test_bus_drop_oldest_and_unsubscribe() -> None:
    bus = EventBus(maxsize=2)
    q1 = bus.subscribe("r1")
    q2 = bus.subscribe("r1")
    other = bus.subscribe("r2")
    for i in range(4):
        bus.publish("r1", {"i": i})
    # bounded queue kept only the newest two
    assert [q1.get_nowait()["i"], q1.get_nowait()["i"]] == [2, 3]
    assert q2.qsize() == 2
    assert other.qsize() == 0

    bus.unsubscribe("r1", q1)
    bus.publish("r1", {"i": 99})
    assert q1.qsize() == 0
    assert [q2.get_nowait()["i"], q2.get_nowait()["i"]] == [3, 99]  # drop-oldest again
    bus.unsubscribe("r1", q2)
    bus.unsubscribe("r2", other)
    bus.publish("r1", {"i": 100})  # no subscribers left: no-op
    assert bus._subs == {}


# ---------------------------------------------------------------------------
#  M15: per-run seq stamping + terminal-never-dropped
# ---------------------------------------------------------------------------


async def test_bus_stamps_monotonic_per_run_seq() -> None:
    bus = EventBus()
    q = bus.subscribe("r1")
    other = bus.subscribe("r2")
    bus.publish("r1", {"event": "node.start"})
    bus.publish("r1", {"event": "node.complete"})
    bus.publish("r2", {"event": "node.start"})  # independent counter
    assert [q.get_nowait()["seq"], q.get_nowait()["seq"]] == [1, 2]
    assert other.get_nowait()["seq"] == 1


async def test_bus_seed_seq_never_retreats() -> None:
    bus = EventBus()
    q = bus.subscribe("r1")
    bus.publish("r1", {"event": "a"})  # seq=1
    bus.seed_seq("r1", 0)  # lower than current: no-op
    assert bus.current_seq("r1") == 1
    bus.seed_seq("r1", 50)  # higher: bumps the floor
    bus.publish("r1", {"event": "b"})
    assert bus.current_seq("r1") == 51
    assert [q.get_nowait()["seq"], q.get_nowait()["seq"]] == [1, 51]


async def test_bus_preserves_pre_stamped_seq_and_bumps_watermark() -> None:
    """Hosted mode: a payload arriving from NotifyRelay already carries
    the worker's own per-run seq — the bus must not overwrite it, only
    track it so a later purely-local publish still sorts after it."""
    bus = EventBus()
    q = bus.subscribe("r1")
    bus.publish("r1", {"event": "node.start", "seq": 7})
    bus.publish("r1", {"event": "node.complete"})  # no pre-stamped seq
    assert [q.get_nowait()["seq"], q.get_nowait()["seq"]] == [7, 8]


async def test_bus_never_drops_terminal_event_under_pressure() -> None:
    """M15: fill a small queue past capacity with non-terminal events,
    then publish `workflow.complete` — it must still be delivered (the
    oldest non-terminal frame is evicted to make room, never the
    terminal one)."""
    bus = EventBus(maxsize=2)
    q = bus.subscribe("r1")
    for i in range(5):
        bus.publish("r1", {"event": "node.start", "i": i})
    bus.publish("r1", {"event": "workflow.complete", "status": "done"})
    delivered = [q.get_nowait() for _ in range(q.qsize())]
    # queue holds exactly maxsize items; the terminal one must be among them
    assert any(d["event"] == "workflow.complete" for d in delivered)


# ---------------------------------------------------------------------------
#  SSE frame helpers
# ---------------------------------------------------------------------------


async def _read_frames(lines: Any, *, until: str, limit: int = 200) -> list[tuple[str, Any]]:
    """Collect (event, data) frames until an `until` event arrives.

    ``lines`` is an ``aiter_lines()`` iterator — for two sequential reads
    of one stream it must be shared (a second ``aiter_lines()`` call
    raises ``StreamConsumed``).
    """
    frames: list[tuple[str, Any]] = []
    event: str | None = None
    async for line in lines:
        if line.startswith("event: "):
            event = line[len("event: "):]
        elif line.startswith("data: ") and event is not None:
            frames.append((event, json.loads(line[len("data: "):])))
            if event == until:
                return frames
            event = None
        elif line.startswith(":"):
            frames.append(("heartbeat", None))
            if until == "heartbeat":
                return frames
        if len(frames) >= limit:
            raise AssertionError(f"no {until!r} frame in {limit} frames: {frames}")
    raise AssertionError(f"stream ended without {until!r}: {frames}")


class GateRunner:
    """StageRunner that waits for the test to open the gate."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()

    async def __call__(self, stage: Any, spec: Any, inputs: dict[str, Any], sandbox: Any) -> StageResult:
        await self.gate.wait()
        return StageResult(status="ok", outputs={"echo": stage.id})


GATED_DOC: dict[str, Any] = {
    "workflow": "wf_sse_test",
    "nodes": [{"id": "a", "type": "agent", "runner": "builtin:gate"}],
    "edges": [{"from": "a", "to": "done"}],
    "limits": _limits(),
}


# ---------------------------------------------------------------------------
#  Real-server harness for live tails
#
#  httpx's ASGITransport buffers the whole response body, so an
#  unfinished stream deadlocks under it (verified). Live-tail tests run
#  the app under a real uvicorn server on an ephemeral port — the same
#  stack `d3bs web` uses.
# ---------------------------------------------------------------------------

import contextlib  # noqa: E402
from collections.abc import AsyncIterator  # noqa: E402


@contextlib.asynccontextmanager
async def _serve(app: Any) -> AsyncIterator[str]:
    import uvicorn

    config = uvicorn.Config(app, host="127.0.0.1", port=0, log_config=None)
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    for _ in range(500):
        if server.started:
            break
        if task.done():
            task.result()  # surface the startup error
        await asyncio.sleep(0.01)
    else:
        raise AssertionError("uvicorn never started")
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 10)


# ---------------------------------------------------------------------------
#  SSE integration
# ---------------------------------------------------------------------------


async def test_sse_snapshot_then_live_tail_then_done(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(BUILTIN_WORKFLOWS, "wf_sse_test", GATED_DOC)
    runner = GateRunner()
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, runner=runner), token=TOKEN
    )
    async with _serve(app) as base_url, httpx.AsyncClient(base_url=base_url, timeout=10) as client:
        resp = await client.post(
            "/api/workflows/wf_sse_test/trigger", headers=AUTH, json={}
        )
        run_id = resp.json()["run_id"]

        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=AUTH
        ) as stream:
            lines_iter = stream.aiter_lines()
            # snapshot arrives while the run is still gated
            first = await asyncio.wait_for(
                _read_frames(lines_iter, until="snapshot"), 5
            )
            snapshot = first[-1][1]
            assert snapshot["run"]["run_id"] == run_id
            assert snapshot["run"]["live"] is True

            runner.gate.set()
            frames = await asyncio.wait_for(_read_frames(lines_iter, until="done"), 5)

        logs = [d for e, d in frames if e == "log"]
        events = [d["event"] for d in logs]
        assert "node.complete" in events and "workflow.complete" in events
        complete = next(d for d in logs if d["event"] == "node.complete")
        assert complete["node"] == "a"  # engine field name is `node`
        assert complete["run_id"] == run_id
        done = frames[-1]
        assert done[0] == "done" and done[1]["status"] == "done"


async def test_sse_terminal_run_closes_after_snapshot(tmp_path: Path) -> None:
    from d3bs.core.workflow.schema import load_workflow_doc

    from .test_api_runs import _doc

    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(_doc()), {})
        await engine.execute(run_id)

        async with make_client(app) as client:
            async with client.stream(
                "GET", f"/api/runs/{run_id}/events", headers=AUTH
            ) as stream:
                frames = await asyncio.wait_for(_read_frames(stream.aiter_lines(), until="done"), 5)
            assert [e for e, _ in frames] == ["snapshot", "done"]
            assert len(frames[0][1]["executions"]) == 2
            # missing run → 404, no stream
            assert (await client.get("/api/runs/ghost/events", headers=AUTH)).status_code == 404


async def test_sse_heartbeat_on_parked_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import d3bs.api.runs as runs_mod

    monkeypatch.setattr(runs_mod, "HEARTBEAT_SECONDS", 0.05)
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with _serve(app) as base_url:
        from d3bs.core.workflow.schema import load_workflow_doc

        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(TIMER_DOC), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with httpx.AsyncClient(base_url=base_url, timeout=10) as client:
            async with client.stream(
                "GET", f"/api/runs/{run_id}/events", headers=AUTH
            ) as stream:
                frames = await asyncio.wait_for(
                    _read_frames(stream.aiter_lines(), until="heartbeat"), 5
                )
            assert frames[0][0] == "snapshot"
            assert frames[0][1]["run"]["status"] == "parked"


async def test_sse_frames_carry_ids(tmp_path: Path) -> None:
    """M15: every SSE frame is tagged `id: <run_id>:<seq>`."""
    from d3bs.core.workflow.schema import load_workflow_doc

    from .test_api_runs import _doc

    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(_doc()), {})
        await engine.execute(run_id)

        async with make_client(app) as client:
            ids: list[str] = []
            async with client.stream(
                "GET", f"/api/runs/{run_id}/events", headers=AUTH
            ) as stream:
                async for line in stream.aiter_lines():
                    if line.startswith("id: "):
                        ids.append(line[len("id: "):])
                    if line.startswith("event: done"):
                        break
        assert ids  # at least the snapshot frame carried one
        assert all(i.startswith(f"{run_id}:") for i in ids)


async def test_sse_last_event_id_marks_snapshot_as_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M15: a plain connect's snapshot is not a replay; a reconnect that
    sends `Last-Event-ID` gets one marked `replay: true`."""
    monkeypatch.setitem(BUILTIN_WORKFLOWS, "wf_sse_test", GATED_DOC)
    runner = GateRunner()
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, runner=runner), token=TOKEN
    )
    async with _serve(app) as base_url, httpx.AsyncClient(base_url=base_url, timeout=10) as client:
        resp = await client.post(
            "/api/workflows/wf_sse_test/trigger", headers=AUTH, json={}
        )
        run_id = resp.json()["run_id"]

        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=AUTH
        ) as stream:
            first = await asyncio.wait_for(
                _read_frames(stream.aiter_lines(), until="snapshot"), 5
            )
        assert first[-1][1]["replay"] is False

        headers = {**AUTH, "Last-Event-ID": f"{run_id}:1"}
        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=headers
        ) as stream:
            second = await asyncio.wait_for(
                _read_frames(stream.aiter_lines(), until="snapshot"), 5
            )
        assert second[-1][1]["replay"] is True

        # a Last-Event-ID naming a DIFFERENT run is ignored (treated as
        # absent), not mistaken for a match.
        headers = {**AUTH, "Last-Event-ID": "some-other-run:1"}
        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=headers
        ) as stream:
            third = await asyncio.wait_for(
                _read_frames(stream.aiter_lines(), until="snapshot"), 5
            )
        assert third[-1][1]["replay"] is False


async def test_sse_heartbeat_rechecks_status_and_ends_stream(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M15: if a run's terminal transition never reaches this
    subscriber's queue as an event (simulated here by mutating the
    store directly, bypassing the bus entirely), the stream must still
    end — the heartbeat loop re-reads the run's durable status and
    closes with a `done` frame instead of heartbeating forever."""
    import d3bs.api.runs as runs_mod

    monkeypatch.setattr(runs_mod, "HEARTBEAT_SECONDS", 0.05)
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with _serve(app) as base_url:
        from d3bs.core.workflow.schema import load_workflow_doc

        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(TIMER_DOC), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with httpx.AsyncClient(base_url=base_url, timeout=10) as client:
            async with client.stream(
                "GET", f"/api/runs/{run_id}/events", headers=AUTH
            ) as stream:
                lines_iter = stream.aiter_lines()
                await asyncio.wait_for(_read_frames(lines_iter, until="heartbeat"), 5)
                # No `workflow.complete` event is ever published for this
                # transition — the fallback must not depend on the bus.
                # epoch=1: engine.execute() above acquired (bumped 0->1)
                # before parking, so 1 is the run's current owner_epoch.
                await app.state.runtime.store.set_run_status(
                    run_id, "done", epoch=1
                )
                frames = await asyncio.wait_for(
                    _read_frames(lines_iter, until="done"), 5
                )
            assert frames[-1][0] == "done"
            assert frames[-1][1]["status"] == "done"


async def test_contextvar_rescues_events_without_run_id(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app):
        bus = app.state.bus
        queue = bus.subscribe("rescue-run")

        async def emits_stage_event() -> None:
            # stage.* events carry no run_id (verified in core/stage_runner)
            log_event(
                logging.getLogger("d3bs.core.fake_stage"),
                logging.INFO,
                "stage.llm_complete",
                stage="a",
            )

        task = spawn_run_task(app, "rescue-run", emits_stage_event())
        await task
        payload = await asyncio.wait_for(queue.get(), 2)
        assert payload["event"] == "stage.llm_complete"
        assert payload["run_id"] == "rescue-run"
        assert payload["stage"] == "a"
        assert app.state.run_tasks == {}  # drive wrapper cleaned up


async def test_emit_scrubs_known_secrets(tmp_path: Path) -> None:
    """Engine error strings can carry provider/HTTP text; the handler
    must scrub string fields before any subscriber sees them."""
    from d3bs.api.events import EventBus, RunEventHandler
    from d3bs.core.secret_scrubber import SecretRedactor

    bus = EventBus()
    queue = bus.subscribe("r-scrub")
    handler = RunEventHandler(
        bus, asyncio.get_running_loop(), SecretRedactor(["fake-known-secret-0123456789"])
    )
    logger = logging.getLogger("d3bs.test.scrub")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        log_event(
            logger,
            logging.INFO,
            "node.retry",
            run_id="r-scrub",
            node="check",
            error="401 from https://x with token fake-known-secret-0123456789 rejected",
        )
    finally:
        logger.removeHandler(handler)
    payload = await asyncio.wait_for(queue.get(), 2)
    assert "fake-known-secret-0123456789" not in payload["error"]
    assert "401" in payload["error"]  # the rest of the message survives


async def test_emit_scrubs_nested_dict_and_list_payload_values(tmp_path: Path) -> None:
    """A field can be a nested dict/list (e.g. node `outputs`), not just
    a top-level string — `emit` must recurse into those too (M8)."""
    from d3bs.api.events import EventBus, RunEventHandler
    from d3bs.core.secret_scrubber import SecretRedactor

    bus = EventBus()
    queue = bus.subscribe("r-scrub-nested")
    handler = RunEventHandler(
        bus, asyncio.get_running_loop(), SecretRedactor(["fake-nested-secret-987654321"])
    )
    logger = logging.getLogger("d3bs.test.scrub_nested")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        log_event(
            logger,
            logging.INFO,
            "node.complete",
            run_id="r-scrub-nested",
            node="check",
            outputs={
                "content": [
                    {"type": "text", "text": "leaked fake-nested-secret-987654321 here"},
                ],
                "meta": {"nested": {"deep": "also fake-nested-secret-987654321"}},
            },
        )
    finally:
        logger.removeHandler(handler)
    payload = await asyncio.wait_for(queue.get(), 2)
    assert "fake-nested-secret-987654321" not in json.dumps(payload["outputs"])
    assert payload["outputs"]["meta"]["nested"]["deep"] != "also fake-nested-secret-987654321"
