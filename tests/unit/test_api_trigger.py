"""Web API trigger: the full browser path — POST → engine drives → done."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from d3bs.api import create_app
from d3bs.core.pipeline import StageResult
from d3bs.workflows import BUILTIN_WORKFLOWS

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH, _poll_status, _registry
from .test_workflow_engine import _limits

ACTION_DOC: dict[str, Any] = {
    "workflow": "wf_trigger_test",
    "description": "api trigger fixture",
    "trigger": {"type": "manual", "inputs": {"target": "!required"}},
    "nodes": [
        {"id": "a", "type": "action", "action": "x.a", "with": {"target": "$trigger.target"}},
        {"id": "b", "type": "action", "action": "x.a"},
    ],
    "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
    "limits": _limits(),
}


@pytest.fixture
def builtin_doc(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    monkeypatch.setitem(BUILTIN_WORKFLOWS, "wf_trigger_test", ACTION_DOC)
    return ACTION_DOC


async def test_trigger_runs_to_done(tmp_path: Path, builtin_doc: dict[str, Any]) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app), make_client(app) as client:
        listed = (await client.get("/api/workflows", headers=AUTH)).json()["workflows"]
        assert {"name": "wf_trigger_test", "source": "builtin"} in listed

        resp = await client.post(
            "/api/workflows/wf_trigger_test/trigger",
            headers=AUTH,
            json={"inputs": {"target": "pr-7"}},
        )
        assert resp.status_code == 202
        run_id = resp.json()["run_id"]

        data = await _poll_status(client, run_id, "done")
        assert data["trigger"] == {"target": "pr-7"}

        execs = (
            await client.get(f"/api/runs/{run_id}/executions", headers=AUTH)
        ).json()["executions"]
        assert [(e["node_id"], e["status"]) for e in execs] == [("a", "ok"), ("b", "ok")]


async def test_trigger_validation_errors(tmp_path: Path, builtin_doc: dict[str, Any]) -> None:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()), token=TOKEN
    )
    async with app.router.lifespan_context(app), make_client(app) as client:
        # missing required input → 422, and no run row is left behind
        resp = await client.post(
            "/api/workflows/wf_trigger_test/trigger", headers=AUTH, json={"inputs": {}}
        )
        assert resp.status_code == 422
        assert "target" in resp.json()["detail"]
        assert (await client.get("/api/runs", headers=AUTH)).json()["runs"] == []

        resp = await client.post(
            "/api/workflows/nope/trigger", headers=AUTH, json={"inputs": {}}
        )
        assert resp.status_code == 404


async def test_trigger_failure_reaches_failed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    failing_doc: dict[str, Any] = {
        "workflow": "wf_fail_test",
        "nodes": [{"id": "a", "type": "agent", "agent": "ghost_agent"}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "failed", "if": "$nodes.a.status == 'failed'"},
        ],
        "limits": _limits(),
    }
    monkeypatch.setitem(BUILTIN_WORKFLOWS, "wf_fail_test", failing_doc)
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/workflows/wf_fail_test/trigger", headers=AUTH, json={"inputs": {}}
        )
        assert resp.status_code == 202
        run_id = resp.json()["run_id"]
        # ghost_agent doesn't resolve → node fails → failure edge routes
        data = await _poll_status(client, run_id, "failed")
        assert data["live"] is False


async def test_scripted_failure_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from .test_workflow_engine import ScriptedRunner

    doc: dict[str, Any] = {
        "workflow": "wf_scripted_fail",
        "nodes": [{"id": "a", "type": "agent", "runner": "builtin:x"}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "failed", "if": "$nodes.a.status == 'failed'"},
        ],
        "limits": _limits(),
    }
    monkeypatch.setitem(BUILTIN_WORKFLOWS, "wf_scripted_fail", doc)
    runner = ScriptedRunner({"a": [StageResult(status="failed", error="boom")]})
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, runner=runner), token=TOKEN
    )
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/workflows/wf_scripted_fail/trigger", headers=AUTH, json={}
        )
        assert resp.status_code == 202
        run_id = resp.json()["run_id"]
        await _poll_status(client, run_id, "failed")
        execs = (
            await client.get(f"/api/runs/{run_id}/executions", headers=AUTH)
        ).json()["executions"]
        assert execs[-1]["error"] == "boom"
