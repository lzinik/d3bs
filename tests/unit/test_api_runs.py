"""Web API run endpoints: listing, detail, timeline, channels, resume."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from d3bs.api import create_app
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.core.workflow.schema import load_workflow_doc

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_workflow_engine import _limits, _register_recorder


def _registry() -> ActionRegistry:
    registry = ActionRegistry()
    _register_recorder(registry, "x.a")
    return registry

AUTH = {"Authorization": f"Bearer {TOKEN}"}


def _doc(name: str = "wf_api") -> dict[str, Any]:
    return {
        "workflow": name,
        "nodes": [
            {"id": "a", "type": "action", "action": "x.a"},
            {"id": "b", "type": "action", "action": "x.a", "with": {"prev": "$nodes.a.outputs.done"}},
        ],
        "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
        "limits": _limits(),
    }


TIMER_DOC: dict[str, Any] = {
    "workflow": "wf_timer",
    "nodes": [
        {"id": "a", "type": "action", "action": "x.a"},
        {"id": "nap", "type": "timer", "duration": "5m"},
    ],
    "edges": [
        {"from": "a", "to": "nap"},
        {"from": "nap", "to": "done"},
    ],
    "limits": _limits(),
}


async def _poll_status(client: Any, run_id: str, want: str, *, timeout: float = 5.0) -> dict[str, Any]:
    async def _wait() -> dict[str, Any]:
        while True:
            resp = await client.get(f"/api/runs/{run_id}", headers=AUTH)
            data: dict[str, Any] = resp.json()
            if data["status"] == want:
                return data
            await asyncio.sleep(0.02)

    return await asyncio.wait_for(_wait(), timeout)


async def test_runs_listing_detail_and_channels(tmp_path: Path) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        done_ids = []
        for name in ("alpha", "alpha", "beta"):
            run_id = await engine.start_run(load_workflow_doc(_doc(name)), {})
            await engine.execute(run_id)
            done_ids.append(run_id)

        async with make_client(app) as client:
            resp = await client.get("/api/runs", headers=AUTH)
            runs = resp.json()["runs"]
            assert len(runs) == 3
            assert all(r["status"] == "done" and r["live"] is False for r in runs)

            resp = await client.get("/api/runs?workflow=beta", headers=AUTH)
            assert [r["run_id"] for r in resp.json()["runs"]] == [done_ids[2]]

            resp = await client.get("/api/runs?status=failed", headers=AUTH)
            assert resp.json()["runs"] == []
            # unknown status literal is rejected by validation
            assert (await client.get("/api/runs?status=bogus", headers=AUTH)).status_code == 422

            page1 = (await client.get("/api/runs?limit=2", headers=AUTH)).json()["runs"]
            page2 = (await client.get("/api/runs?limit=2&offset=2", headers=AUTH)).json()["runs"]
            assert len(page1) == 2 and len(page2) == 1

            detail = (await client.get(f"/api/runs/{done_ids[0]}", headers=AUTH)).json()
            assert detail["workflow_name"] == "alpha"
            assert detail["doc"]["workflow"] == "alpha"  # parsed snapshot, alias keys
            assert detail["doc"]["edges"][0]["from"] == "a"
            assert detail["counts"]["node_executions"] == 2
            assert detail["counts"]["llm_calls"] == 0  # action nodes are exempt

            execs = (
                await client.get(f"/api/runs/{done_ids[0]}/executions", headers=AUTH)
            ).json()["executions"]
            assert [(e["node_id"], e["status"]) for e in execs] == [("a", "ok"), ("b", "ok")]
            assert execs[1]["outputs"] == {"done": True}

            channels = (
                await client.get(f"/api/runs/{done_ids[0]}/channels", headers=AUTH)
            ).json()["channels"]
            assert set(channels) == {"a", "b"}

            for missing in ("/api/runs/ghost", "/api/runs/ghost/executions", "/api/runs/ghost/channels"):
                assert (await client.get(missing, headers=AUTH)).status_code == 404


async def test_resume_parked_run_via_api(tmp_path: Path) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(TIMER_DOC), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with make_client(app) as client:
            resp = await client.post(
                f"/api/runs/{run_id}/resume", headers=AUTH, json={"force": True}
            )
            assert resp.status_code == 202
            data = await _poll_status(client, run_id, "done")
            assert data["live"] is False

            # terminal now → 409
            resp = await client.post(f"/api/runs/{run_id}/resume", headers=AUTH)
            assert resp.status_code == 409
            assert (
                await client.post("/api/runs/ghost/resume", headers=AUTH)
            ).status_code == 404


async def test_scheduler_resume_visible_as_live_and_blocks_concurrent_ui_resume(
    tmp_path: Path,
) -> None:
    """H10: while the wake scheduler drives a resume, the API must
    report the run as live — it now registers into the SAME
    `app.state.run_tasks` registry `spawn_run_task` (UI resumes) uses —
    and a concurrent UI resume must 409 instead of racing a second
    driver onto the same run."""
    registry = ActionRegistry()
    _register_recorder(registry, "x.a")
    gate = asyncio.Event()
    started = asyncio.Event()

    async def hold(ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("hold", hold, idempotent=True)
    doc = {
        "workflow": "wf_scheduler_live",
        "nodes": [
            {"id": "a", "type": "action", "action": "x.a"},
            {"id": "nap", "type": "timer", "duration": "5m"},
            {"id": "b", "type": "action", "action": "hold"},
        ],
        "edges": [
            {"from": "a", "to": "nap"},
            {"from": "nap", "to": "b"},
            {"from": "b", "to": "done"},
        ],
        "limits": _limits(),
    }
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=registry), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(doc), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        store = app.state.runtime.store
        past = "2020-01-01T00:00:00+00:00"
        await store._raw_execute(
            "UPDATE workflow_runs SET wake_at = ? WHERE run_id = ?", (past, run_id)
        )
        await store._raw_execute(
            "UPDATE node_executions SET wake_at = ?"
            " WHERE run_id = ? AND node_kind = 'timer'",
            (past, run_id),
        )

        async with make_client(app) as client:
            tick_task = asyncio.create_task(app.state.scheduler.tick())
            await asyncio.wait_for(started.wait(), timeout=5)

            resp = await client.get(f"/api/runs/{run_id}", headers=AUTH)
            assert resp.json()["live"] is True

            resp = await client.post(f"/api/runs/{run_id}/resume", headers=AUTH)
            assert resp.status_code == 409

            gate.set()
            resumed = await tick_task
            assert resumed == 1
            data = await _poll_status(client, run_id, "done")
            assert data["live"] is False
