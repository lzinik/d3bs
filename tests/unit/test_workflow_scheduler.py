"""WakeScheduler: due-run resumption, skip semantics, single-tick drive."""

from __future__ import annotations

import asyncio
from typing import Any

import yaml as pyyaml

from d3bs.core.workflow.actions import ActionContext, ActionRegistry
from d3bs.core.workflow.scheduler import WakeScheduler
from d3bs.core.workflow.schema import load_workflow_doc

from .test_workflow_engine import _engine, _limits


def _nap_doc() -> dict[str, Any]:
    return {
        "workflow": "napper",
        "nodes": [
            {"id": "work", "type": "action", "action": "work", "edge_mode": "first"},
            {"id": "nap", "type": "timer", "duration": "5m"},
        ],
        "edges": [
            {"from": "work", "to": "done", "if": "$nodes.work.outputs.finished"},
            {"from": "work", "to": "nap"},
            {"from": "nap", "to": "work"},
        ],
        "limits": _limits(),
    }


def _counting_work(registry: ActionRegistry, finish_after: int) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    async def work(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(args)
        return {"finished": len(calls) >= finish_after}

    registry.register("work", work, idempotent=True)
    return calls


async def test_tick_resumes_only_due_runs() -> None:
    engine, store, registry, _, clock = _engine()
    calls = _counting_work(registry, finish_after=99)
    doc = load_workflow_doc(_nap_doc())

    due_id = await engine.start_run(doc, {})
    await engine.execute(due_id)
    clock.advance(301)  # due run's nap elapsed

    fresh_id = await engine.start_run(doc, {})
    await engine.execute(fresh_id)  # parks with a wake 5m from *now*

    scheduler = WakeScheduler(store=store, engine=engine)
    resumed = await scheduler.tick()
    assert resumed == 1
    assert len(calls) == 3  # one initial pass each + one resumed pass

    due = await store.get_run(due_id)
    fresh = await store.get_run(fresh_id)
    assert due is not None and due.status == "parked"  # napped again
    assert fresh is not None and fresh.status == "parked"


async def test_tick_drives_run_to_completion() -> None:
    engine, store, registry, _, clock = _engine()
    _counting_work(registry, finish_after=2)
    run_id = await engine.start_run(load_workflow_doc(_nap_doc()), {})
    await engine.execute(run_id)

    scheduler = WakeScheduler(store=store, engine=engine)
    clock.advance(301)
    assert await scheduler.tick() == 1
    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"

    # nothing due anymore: tick is a no-op
    assert await scheduler.tick() == 0


async def test_tick_survives_broken_run(monkeypatch: Any) -> None:
    engine, store, registry, _, clock = _engine()
    _counting_work(registry, finish_after=99)
    doc = load_workflow_doc(_nap_doc())
    bad = await engine.start_run(doc, {})
    await engine.execute(bad)
    good = await engine.start_run(doc, {})
    await engine.execute(good)
    clock.advance(301)

    # corrupt the first run's stored doc so resume raises
    await store._raw_execute(
        "UPDATE workflow_runs SET doc_json = '{\"nope\": 1}' WHERE run_id = ?",
        (bad,),
    )
    scheduler = WakeScheduler(store=store, engine=engine)
    resumed = await scheduler.tick()
    assert resumed == 1  # the good one; the bad one was skipped, not fatal
    bad_row = await store.get_run(bad)
    assert bad_row is not None and bad_row.status == "failed"


def _cron_doc() -> dict[str, Any]:
    return {
        "workflow": "cron_wf",
        "trigger": {
            "type": "schedule",
            "cron": "*/5 * * * *",
            "timezone": "UTC",
            "inputs": {"greeting": "hi"},
        },
        "nodes": [{"id": "a", "type": "action", "action": "work"}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }


async def test_schedule_fires_exactly_one_run_per_due_tick() -> None:
    """PR 5.2: a due schedule starts exactly one run per due tick, none
    when not due, and once after a long outage (no catch-up storm)."""
    engine, store, registry, _, clock = _engine()
    calls: list[dict[str, Any]] = []

    async def work(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(args)
        return {"ok": True}

    registry.register("work", work, idempotent=True)
    yaml_text = pyyaml.safe_dump(_cron_doc(), sort_keys=False)
    await store.put_workflow("cron_wf", yaml_text)
    await store.sync_schedule(
        "cron_wf", cron="*/5 * * * *", timezone="UTC", now=clock.now()
    )

    scheduler = WakeScheduler(store=store, engine=engine)

    # not due yet: no run created.
    resumed = await scheduler.tick()
    assert resumed == 0
    assert await store.list_runs() == []

    # due: exactly one run.
    clock.advance(301)
    await scheduler.tick()
    runs = await store.list_runs()
    assert len(runs) == 1
    assert runs[0].workflow_name == "cron_wf"
    assert runs[0].trigger == {"greeting": "hi"}
    assert len(calls) == 1

    sched = await store.get_schedule("cron_wf")
    assert sched is not None
    assert sched.last_run_id == runs[0].run_id

    # a long outage (many missed periods) still fires exactly once,
    # scheduled fresh from `now` — not a catch-up storm.
    clock.advance(3600 * 24)
    await scheduler.tick()
    runs2 = await store.list_runs()
    assert len(runs2) == 2  # one more, not dozens
    assert len(calls) == 2


async def test_schedule_skip_does_not_stop_tick(monkeypatch: Any) -> None:
    """A schedule whose stored document no longer validates (or was
    deleted) is skipped with a log line, not fatal to the tick — mirrors
    `test_tick_survives_broken_run`'s resume-side contract."""
    engine, store, registry, _, clock = _engine()
    await store.sync_schedule(
        "ghost_wf", cron="*/5 * * * *", timezone="UTC", now=clock.now()
    )
    clock.advance(301)
    scheduler = WakeScheduler(store=store, engine=engine)
    resumed = await scheduler.tick()  # no stored workflow "ghost_wf" -> skip
    assert resumed == 0
    assert await store.list_runs() == []


async def test_tick_registers_resume_in_spawner_registry_while_running() -> None:
    """H10a: when a `run_task_spawner` is injected (web mode wires it to
    the SAME `app.state.run_tasks` `spawn_run_task` uses), the run must
    be visible in that registry for the whole time the scheduler is
    driving it — that's what makes `api/runs.py`'s `_is_live` correctly
    409 a concurrent UI resume instead of racing a second driver onto
    the same run."""
    engine, store, registry, _, clock = _engine()
    gate = asyncio.Event()
    started = asyncio.Event()
    calls = 0

    async def work(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"finished": False}  # first pass: nap, don't block execute()
        started.set()
        await gate.wait()  # second pass (the scheduler's resume): hang here
        return {"finished": True}

    registry.register("work", work, idempotent=True)
    doc = load_workflow_doc(_nap_doc())
    run_id = await engine.start_run(doc, {})
    await engine.execute(run_id)
    clock.advance(301)

    run_tasks: dict[str, asyncio.Task[Any]] = {}

    def spawner(rid: str, coro: Any) -> asyncio.Task[Any]:
        task = asyncio.ensure_future(coro)
        run_tasks[rid] = task
        task.add_done_callback(lambda _t: run_tasks.pop(rid, None))
        return task

    scheduler = WakeScheduler(store=store, engine=engine, run_task_spawner=spawner)
    tick_task = asyncio.create_task(scheduler.tick())
    await asyncio.wait_for(started.wait(), timeout=5)
    # Mid-resume, before the tick has returned: the registry already
    # carries this run's task.
    assert run_id in run_tasks and not run_tasks[run_id].done()
    gate.set()
    resumed = await tick_task
    assert resumed == 1
    assert run_id not in run_tasks  # cleaned up once the resume finished
