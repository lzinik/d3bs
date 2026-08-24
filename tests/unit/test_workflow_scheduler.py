"""WakeScheduler: due-run resumption, skip semantics, single-tick drive."""

from __future__ import annotations

from typing import Any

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
    def _corrupt() -> None:
        conn = store._ensure_conn()  # noqa: SLF001
        conn.execute(
            "UPDATE workflow_runs SET doc_json = '{\"nope\": 1}' WHERE run_id = ?",
            (bad,),
        )

    _corrupt()
    scheduler = WakeScheduler(store=store, engine=engine)
    resumed = await scheduler.tick()
    assert resumed == 1  # the good one; the bad one was skipped, not fatal
    bad_row = await store.get_run(bad)
    assert bad_row is not None and bad_row.status == "failed"
