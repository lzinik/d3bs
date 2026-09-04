"""Web API run endpoints: listing, detail, timeline, channels, resume."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from d3bs.api import create_app
from d3bs.core.config import DevflowConfig, LLMConfig
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.workflow_runtime import build_runtime

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_workflow_engine import ScriptedRunner, _limits, _register_recorder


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


def _human_doc(**human_overrides: Any) -> dict[str, Any]:
    # edge_mode "first": switch semantics over the decision — otherwise
    # the unconditional catch-all edge below fires ALONGSIDE the
    # decision-specific one under the "all" default.
    node: dict[str, Any] = {
        "id": "gate", "type": "human", "prompt": "Ship it?", "edge_mode": "first",
        "outputs": ["decision"],
    }
    node.update(human_overrides)
    return {
        "workflow": "wf_human",
        "nodes": [
            node,
            {"id": "ship", "type": "action", "action": "x.a"},
        ],
        "edges": [
            {"from": "gate", "to": "ship", "if": "$nodes.gate.outputs.decision == 'approve'"},
            {"from": "gate", "to": "failed"},
            {"from": "ship", "to": "done"},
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


async def test_web_mode_redactor_includes_llm_key_and_web_token(tmp_path: Path) -> None:
    """M8: the web-mode redactor (`app.state.redactor`, built in
    `api/app.py`) must know about every credential the process holds —
    not just provider tokens. Seeds a failed execution whose error
    contains BOTH `config.llm.api_key` and the process's own web bearer
    token, then confirms the read path (`/executions`) redacts both."""
    llm_key = "fake-llm-key-9876543210xyz"

    def _build() -> Any:
        return build_runtime(
            DevflowConfig(llm=LLMConfig(provider="openai-compatible", api_key=llm_key)),
            db_path=tmp_path / "wf.db",
            providers={},
            stage_runner=ScriptedRunner(),
            sandbox_factory=lambda: MagicMock(),
            registry=_registry(),
        )

    app = create_app(runtime_builder=_build, token=TOKEN)
    async with app.router.lifespan_context(app):
        store = app.state.runtime.store
        run_id = "run-web-redact"
        await store.create_run(run_id=run_id, workflow_name="wf", doc_json="{}", trigger={})
        seq = await store.begin_execution(
            run_id=run_id, node_id="a", node_kind="action", epoch=0
        )
        await store.complete_execution(
            run_id, seq, status="failed",
            error=f"401 using key {llm_key} and bearer {TOKEN} rejected",
            epoch=0,
        )

        async with make_client(app) as client:
            resp = await client.get(f"/api/runs/{run_id}/executions", headers=AUTH)
            assert resp.status_code == 200, resp.text
            error = resp.json()["executions"][0]["error"]
            assert llm_key not in error
            assert TOKEN not in error
            assert "401" in error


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


async def test_cancel_parked_run_immediately_via_api(tmp_path: Path) -> None:
    """PR 2.3: a parked run has no driver to notice a cancel request —
    the API performs the terminal transition itself, in the same call
    (200), rather than leaving the flag for nobody to poll."""
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(TIMER_DOC), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with make_client(app) as client:
            resp = await client.post(f"/api/runs/{run_id}/cancel", headers=AUTH)
            assert resp.status_code == 200, resp.text
            assert resp.json() == {"run_id": run_id, "status": "cancelled"}

            detail = (await client.get(f"/api/runs/{run_id}", headers=AUTH)).json()
            assert detail["status"] == "cancelled"

            # terminal now: a second cancel 409s, same as resume already does.
            assert (
                await client.post(f"/api/runs/{run_id}/cancel", headers=AUTH)
            ).status_code == 409
            assert (
                await client.post(f"/api/runs/{run_id}/resume", headers=AUTH)
            ).status_code == 409

            assert (
                await client.post("/api/runs/ghost/cancel", headers=AUTH)
            ).status_code == 404


async def test_cancel_running_run_via_api_stops_the_drive(tmp_path: Path) -> None:
    """A live (web-mode `run_tasks`-driven) run's cancel request
    cancels its task, which the engine notices and finalizes as
    'cancelled' — unlike an UNREQUESTED external cancellation (see
    test_workflow_engine.py's H7 test), which leaves the row
    'running' so it stays resumable elsewhere."""
    from d3bs.api.events import spawn_run_task

    registry = ActionRegistry()
    gate = asyncio.Event()
    started = asyncio.Event()

    async def hold(ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("hold", hold, idempotent=True)
    doc = {
        "workflow": "wf_cancel_live",
        "nodes": [{"id": "a", "type": "action", "action": "hold"}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=registry), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(doc), {})
        spawn_run_task(app, run_id, engine.execute(run_id))
        await asyncio.wait_for(started.wait(), timeout=5)

        async with make_client(app) as client:
            resp = await client.get(f"/api/runs/{run_id}", headers=AUTH)
            assert resp.json()["live"] is True

            resp = await client.post(f"/api/runs/{run_id}/cancel", headers=AUTH)
            assert resp.status_code == 202
            assert resp.json() == {"run_id": run_id, "status": "cancel_requested"}

            gate.set()  # release the (now-cancelled) hung action; harmless
            data = await _poll_status(client, run_id, "cancelled")
            assert data["live"] is False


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


async def test_run_detail_lists_waiting_human_gate(tmp_path: Path) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(_human_doc()), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with make_client(app) as client:
            detail = (await client.get(f"/api/runs/{run_id}", headers=AUTH)).json()
            assert len(detail["waiting"]) == 1
            w = detail["waiting"][0]
            assert w["node_id"] == "gate"
            assert w["prompt"] == "Ship it?"
            assert w["choices"] == ["approve", "reject"]
            assert w["wake_at"] is None

            # a non-parked run reports no waiting gates.
            done_run = await engine.start_run(load_workflow_doc(_doc("wf_no_wait")), {})
            await engine.execute(done_run)
            done_detail = (await client.get(f"/api/runs/{done_run}", headers=AUTH)).json()
            assert done_detail["waiting"] == []


async def test_submit_input_web_mode_matrix(tmp_path: Path) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id = await engine.start_run(load_workflow_doc(_human_doc()), {})
        handle = await engine.execute(run_id)
        assert handle.status == "parked"

        async with make_client(app) as client:
            # 404 unknown run
            resp = await client.post(
                "/api/runs/ghost/input", headers=AUTH, json={"decision": "approve"}
            )
            assert resp.status_code == 404

            # 422 unknown decision
            resp = await client.post(
                f"/api/runs/{run_id}/input", headers=AUTH, json={"decision": "bogus"}
            )
            assert resp.status_code == 422

            # 422 comment too long (over InputRequest's own max_length)
            resp = await client.post(
                f"/api/runs/{run_id}/input",
                headers=AUTH,
                json={"decision": "approve", "comment": "x" * 4001},
            )
            assert resp.status_code == 422

            # 202 happy path: node_id omitted (only one node waiting)
            resp = await client.post(
                f"/api/runs/{run_id}/input",
                headers=AUTH,
                json={"decision": "approve", "comment": "lgtm"},
            )
            assert resp.status_code == 202, resp.text
            body = resp.json()
            assert body == {"run_id": run_id, "node_id": "gate", "status": "resuming"}

            await _poll_status(client, run_id, "done")
            execs = (
                await client.get(f"/api/runs/{run_id}/executions", headers=AUTH)
            ).json()["executions"]
            gate_exec = next(e for e in execs if e["node_id"] == "gate")
            assert gate_exec["outputs"]["decision"] == "approve"
            assert gate_exec["outputs"]["comment"] == "lgtm"
            assert gate_exec["outputs"]["submitted_by"] == "local"

            # 409 terminal now
            resp = await client.post(
                f"/api/runs/{run_id}/input", headers=AUTH, json={"decision": "approve"}
            )
            assert resp.status_code == 409

        # a fresh run, submitted while still 'running' (never executed):
        # 409 not parked.
        running_run = await engine.start_run(load_workflow_doc(_human_doc()), {})
        async with make_client(app) as client:
            resp = await client.post(
                f"/api/runs/{running_run}/input", headers=AUTH, json={"decision": "approve"}
            )
            assert resp.status_code == 409


async def test_submit_input_requires_node_id_when_multiple_waiting(tmp_path: Path) -> None:
    fanout_doc = {
        "workflow": "wf_fanout_gates",
        "nodes": [
            {"id": "start", "type": "action", "action": "x.a", "edge_mode": "all"},
            {"id": "g1", "type": "human"},
            {"id": "g2", "type": "human"},
        ],
        "edges": [
            {"from": "start", "to": "g1"},
            {"from": "start", "to": "g2"},
            {"from": "g1", "to": "done"},
            {"from": "g2", "to": "done"},
        ],
        "limits": _limits(),
    }
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app):
        engine = app.state.runtime.engine
        run_id2 = await engine.start_run(load_workflow_doc(fanout_doc), {})
        handle2 = await engine.execute(run_id2)
        assert handle2.status == "parked"

        async with make_client(app) as client:
            detail = (await client.get(f"/api/runs/{run_id2}", headers=AUTH)).json()
            assert len(detail["waiting"]) == 2

            resp = await client.post(
                f"/api/runs/{run_id2}/input", headers=AUTH, json={"decision": "approve"}
            )
            assert resp.status_code == 422

            resp = await client.post(
                f"/api/runs/{run_id2}/input",
                headers=AUTH,
                json={"node_id": "g1", "decision": "approve"},
            )
            assert resp.status_code == 202
            body = resp.json()
            assert body["node_id"] == "g1"

            # a decided node id is refused (already decided / 409).
            resp = await client.post(
                f"/api/runs/{run_id2}/input",
                headers=AUTH,
                json={"node_id": "g1", "decision": "reject"},
            )
            assert resp.status_code == 409

            # an unknown node id among the waiting set is refused too.
            resp = await client.post(
                f"/api/runs/{run_id2}/input",
                headers=AUTH,
                json={"node_id": "bogus", "decision": "approve"},
            )
            assert resp.status_code == 409
