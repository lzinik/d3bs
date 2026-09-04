"""Web API workflow CRUD: stored docs, validation, shadowing, e2e."""

from __future__ import annotations

import asyncio
import json as _json
from pathlib import Path
from typing import Any

import httpx
import pytest

from d3bs.api import create_app

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_events import GateRunner, _read_frames, _serve
from .test_api_runs import AUTH, _poll_status, _registry

WF_YAML = """\
workflow: my_watch
description: stored-doc fixture
nodes:
  - id: ping
    type: action
    action: x.a
edges:
  - from: ping
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""


def _app(tmp_path: Path, **kw: Any) -> Any:
    return create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry(), **kw),
        token=TOKEN,
    )


async def test_crud_round_trip_and_catalog(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        assert resp.json() == {"name": "my_watch", "warnings": [], "rev": 1}

        listed = (await client.get("/api/workflows", headers=AUTH)).json()["workflows"]
        by_name = {i["name"]: i for i in listed}
        assert by_name["my_watch"]["source"] == "stored"
        assert by_name["ci_babysitter"]["source"] == "builtin"

        got = (await client.get("/api/workflows/my_watch", headers=AUTH)).json()
        assert got["yaml"] == WF_YAML
        assert got["source"] == "stored" and got["layout"] is None
        # server-parsed doc uses alias keys — clients never parse YAML
        assert got["doc"]["workflow"] == "my_watch"
        assert got["doc"]["edges"][0]["from"] == "ping"

        # layout: saved separately, survives yaml-only saves
        resp = await client.put(
            "/api/workflows/my_watch/layout",
            headers=AUTH,
            json={"layout": {"ping": {"x": 10.5, "y": 20.0}}},
        )
        assert resp.status_code == 204
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": WF_YAML + "# touched\n"}
        )
        assert resp.status_code == 200
        got = (await client.get("/api/workflows/my_watch", headers=AUTH)).json()
        assert got["layout"] == {"ping": {"x": 10.5, "y": 20.0}}

        # builtin docs render yaml + doc, are read-only
        got = (await client.get("/api/workflows/ci_babysitter", headers=AUTH)).json()
        assert got["source"] == "builtin" and "workflow: ci_babysitter" in got["yaml"]
        resp = await client.put(
            "/api/workflows/ci_babysitter", headers=AUTH, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 409 and "fork" in resp.json()["detail"]
        assert (
            await client.delete("/api/workflows/ci_babysitter", headers=AUTH)
        ).status_code == 403

        assert (
            await client.delete("/api/workflows/my_watch", headers=AUTH)
        ).status_code == 204
        assert (
            await client.delete("/api/workflows/my_watch", headers=AUTH)
        ).status_code == 404
        assert (
            await client.put(
                "/api/workflows/my_watch/layout", headers=AUTH, json={"layout": {}}
            )
        ).status_code == 404


CRON_WF_YAML = """\
workflow: cron_watch
trigger:
  type: schedule
  cron: "*/5 * * * *"
  timezone: UTC
  inputs:
    greeting: hi
nodes:
  - id: ping
    type: action
    action: x.a
edges:
  - from: ping
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""


async def test_schedule_trigger_sync_get_and_list(tmp_path: Path) -> None:
    """PR 5.2: PUT syncs the schedule binding (mode-agnostic — this is
    `d3bs web`'s SQLite store); GET shows it; GET /api/schedules lists
    it; editing the trigger away from `schedule` removes it; deleting
    the workflow removes it too (store.delete_workflow's cascade)."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/workflows/cron_watch", headers=AUTH, json={"yaml": CRON_WF_YAML}
        )
        assert resp.status_code == 200, resp.text

        got = (await client.get("/api/workflows/cron_watch", headers=AUTH)).json()
        sched = got["schedule"]
        assert sched is not None
        assert sched["cron"] == "*/5 * * * *"
        assert sched["timezone"] == "UTC"
        assert sched["next_fire_at"] is not None
        assert sched["last_fired_at"] is None and sched["last_run_id"] is None

        listed = (await client.get("/api/schedules", headers=AUTH)).json()["schedules"]
        assert len(listed) == 1
        assert listed[0]["workflow_name"] == "cron_watch"
        assert listed[0]["enabled"] is True

        # a builtin (never synced) reports schedule: null.
        builtin = (await client.get("/api/workflows/ci_babysitter", headers=AUTH)).json()
        assert builtin["schedule"] is None

        # re-syncing the SAME cron/timezone keeps next_fire_at (a no-op
        # save must not reset the clock).
        first_next = sched["next_fire_at"]
        resp = await client.put(
            "/api/workflows/cron_watch", headers=AUTH, json={"yaml": CRON_WF_YAML}
        )
        assert resp.status_code == 200
        got2 = (await client.get("/api/workflows/cron_watch", headers=AUTH)).json()
        assert got2["schedule"]["next_fire_at"] == first_next

        # editing the trigger away from `schedule` removes the binding.
        manual_yaml = CRON_WF_YAML.replace(
            'trigger:\n  type: schedule\n  cron: "*/5 * * * *"\n  timezone: UTC\n'
            "  inputs:\n    greeting: hi\n",
            "",
        )
        resp = await client.put(
            "/api/workflows/cron_watch", headers=AUTH, json={"yaml": manual_yaml}
        )
        assert resp.status_code == 200, resp.text
        got3 = (await client.get("/api/workflows/cron_watch", headers=AUTH)).json()
        assert got3["schedule"] is None
        assert (await client.get("/api/schedules", headers=AUTH)).json()["schedules"] == []

        # re-add the schedule, then delete the workflow — cascades.
        await client.put(
            "/api/workflows/cron_watch", headers=AUTH, json={"yaml": CRON_WF_YAML}
        )
        assert (
            await client.get("/api/schedules", headers=AUTH)
        ).json()["schedules"] != []
        resp = await client.delete("/api/workflows/cron_watch", headers=AUTH)
        assert resp.status_code == 204
        assert (await client.get("/api/schedules", headers=AUTH)).json()["schedules"] == []


async def test_put_rejects_invalid_docs_with_graph_errors(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        bad = WF_YAML.replace("to: done", "to: ghost_node")
        resp = await client.put("/api/workflows/my_watch", headers=AUTH, json={"yaml": bad})
        assert resp.status_code == 422
        errors = resp.json()["detail"]["errors"]
        assert any("ghost_node" in e for e in errors)

        # name mismatch between URL and document
        resp = await client.put(
            "/api/workflows/other_name", headers=AUTH, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 422
        assert any("must match" in e for e in resp.json()["detail"]["errors"])

        # non-mapping YAML
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": "- just\n- a list\n"}
        )
        assert resp.status_code == 422

        # nothing got stored along the way
        assert (await client.get("/api/workflows/my_watch", headers=AUTH)).status_code == 404


async def test_revisions_list_get_restore(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # unknown workflow: 404 before any document exists
        assert (
            await client.get("/api/workflows/my_watch/revisions", headers=AUTH)
        ).status_code == 404

        resp = await client.put(
            "/api/workflows/my_watch",
            headers=AUTH,
            json={"yaml": WF_YAML, "message": "first save"},
        )
        assert resp.status_code == 200
        assert resp.json() == {"name": "my_watch", "warnings": [], "rev": 1}

        v2 = WF_YAML + "# v2\n"
        resp = await client.put("/api/workflows/my_watch", headers=AUTH, json={"yaml": v2})
        assert resp.status_code == 200 and resp.json()["rev"] == 2

        # identical yaml re-PUT: no new revision appended
        resp = await client.put("/api/workflows/my_watch", headers=AUTH, json={"yaml": v2})
        assert resp.status_code == 200 and resp.json()["rev"] == 2

        got = (await client.get("/api/workflows/my_watch", headers=AUTH)).json()
        assert got["rev"] == 2

        listed = (
            await client.get("/api/workflows/my_watch/revisions", headers=AUTH)
        ).json()["revisions"]
        assert [r["rev"] for r in listed] == [2, 1]  # newest first
        assert "yaml" not in listed[0]  # list view omits the body
        assert listed[1]["message"] == "first save"

        one = (
            await client.get("/api/workflows/my_watch/revisions/1", headers=AUTH)
        ).json()
        assert one == {
            "rev": 1,
            "yaml": WF_YAML,
            "created_at": one["created_at"],
            "created_by": "local",
            "message": "first save",
        }

        assert (
            await client.get("/api/workflows/my_watch/revisions/99", headers=AUTH)
        ).status_code == 404

        resp = await client.post(
            "/api/workflows/my_watch/revisions/1/restore", headers=AUTH
        )
        assert resp.status_code == 201
        assert resp.json() == {"rev": 3}
        got = (await client.get("/api/workflows/my_watch", headers=AUTH)).json()
        assert got["yaml"] == WF_YAML and got["rev"] == 3

        listed = (
            await client.get("/api/workflows/my_watch/revisions", headers=AUTH)
        ).json()["revisions"]
        assert listed[0]["rev"] == 3 and listed[0]["message"] == "restore of rev 1"

        assert (
            await client.post(
                "/api/workflows/my_watch/revisions/99/restore", headers=AUTH
            )
        ).status_code == 404

        # builtins never have stored revisions
        assert (
            await client.get("/api/workflows/ci_babysitter/revisions", headers=AUTH)
        ).status_code == 404


async def test_restore_invalid_revision_returns_422_and_creates_no_revision(
    tmp_path: Path,
) -> None:
    """A revision whose document no longer validates (here: its
    `workflow:` field no longer matches the stored name — the same
    check `PUT` has always enforced) is refused with PUT's exact 422
    shape, and no new revision is appended."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put("/api/workflows/my_watch", headers=AUTH, json={"yaml": WF_YAML})
        assert resp.status_code == 200 and resp.json()["rev"] == 1

        store = app.state.runtime.store
        bad_yaml = WF_YAML.replace("workflow: my_watch", "workflow: something_else")
        await store._raw_execute(
            "INSERT INTO workflow_revisions"
            " (name, rev, yaml, created_at, created_by, message)"
            " VALUES ('my_watch', 2, ?, datetime('now'), 'test', NULL)",
            (bad_yaml,),
        )

        resp = await client.post(
            "/api/workflows/my_watch/revisions/2/restore", headers=AUTH
        )
        assert resp.status_code == 422
        assert "errors" in resp.json()["detail"]

        listed = (
            await client.get("/api/workflows/my_watch/revisions", headers=AUTH)
        ).json()["revisions"]
        # rev 2 is the bad revision inserted above (test setup, not the
        # restore call); the failed restore itself created nothing —
        # there is no rev 3.
        assert [r["rev"] for r in listed] == [2, 1]


async def test_env_expansion_lenient_validate_strict_trigger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("D3BS_WF_TEST_VAR", raising=False)
    env_yaml = WF_YAML.replace(
        "action: x.a", "action: x.a\n    with:\n      target: ${D3BS_WF_TEST_VAR}"
    )
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # validate: lenient — structural ok, unset var is a warning
        resp = await client.post(
            "/api/workflows/validate", headers=AUTH, json={"yaml": env_yaml}
        )
        body = resp.json()
        assert body["ok"] is True
        assert any("D3BS_WF_TEST_VAR" in w for w in body["warnings"])

        # validate: structural failure reports errors
        resp = await client.post(
            "/api/workflows/validate",
            headers=AUTH,
            json={"yaml": env_yaml.replace("to: done", "to: ghost")},
        )
        body = resp.json()
        assert body["ok"] is False and body["errors"]

        # PUT stores it (with the warning); trigger is strict → 422
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": env_yaml}
        )
        assert resp.status_code == 200
        assert any("D3BS_WF_TEST_VAR" in w for w in resp.json()["warnings"])
        resp = await client.post(
            "/api/workflows/my_watch/trigger", headers=AUTH, json={}
        )
        assert resp.status_code == 422
        assert "D3BS_WF_TEST_VAR" in resp.json()["detail"]

        # set the var → trigger works, and doc_json/GET keep the LITERAL
        # reference — never the resolved value (H5).
        monkeypatch.setenv("D3BS_WF_TEST_VAR", "pr-1")
        resp = await client.post(
            "/api/workflows/my_watch/trigger", headers=AUTH, json={}
        )
        assert resp.status_code == 202
        run_id = resp.json()["run_id"]
        await _poll_status(client, run_id, "done")

        detail = (await client.get(f"/api/runs/{run_id}", headers=AUTH)).json()
        body_text = _json.dumps(detail)
        assert "pr-1" not in body_text
        assert "${D3BS_WF_TEST_VAR}" in body_text


async def test_web_mode_env_ref_prefix_allowlist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only ${D3BS_WF_*} may be referenced from a stored document in web
    mode (H5) — anything else is refused at PUT, not just at trigger, so
    it can never become an oracle over the whole server environment."""
    monkeypatch.setenv("D3BS_WF_TOKEN", "pr-1")
    monkeypatch.setenv("NOT_ALLOWED", "should-never-be-readable")
    disallowed_yaml = WF_YAML.replace(
        "action: x.a", "action: x.a\n    with:\n      target: ${NOT_ALLOWED}"
    )
    allowed_yaml = WF_YAML.replace(
        "action: x.a", "action: x.a\n    with:\n      target: ${D3BS_WF_TOKEN}"
    )
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": disallowed_yaml}
        )
        assert resp.status_code == 422
        assert "D3BS_WF_" in str(resp.json()["detail"])
        assert (
            await client.get("/api/workflows/my_watch", headers=AUTH)
        ).status_code == 404

        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": allowed_yaml}
        )
        assert resp.status_code == 200
        resp = await client.post(
            "/api/workflows/my_watch/trigger", headers=AUTH, json={}
        )
        assert resp.status_code == 202
        await _poll_status(client, resp.json()["run_id"], "done")


async def test_stored_doc_shadows_builtin(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app):
        # A shadow can't be created through the API (409) — simulate one
        # written out-of-band (e.g. by a future import path).
        shadow = WF_YAML.replace("workflow: my_watch", "workflow: ci_babysitter")
        await app.state.runtime.store.put_workflow("ci_babysitter", shadow)
        async with make_client(app) as client:
            listed = (await client.get("/api/workflows", headers=AUTH)).json()["workflows"]
            entries = [i for i in listed if i["name"] == "ci_babysitter"]
            assert entries == [
                {"name": "ci_babysitter", "source": "stored", "updated_at": entries[0]["updated_at"]}
            ]
            got = (await client.get("/api/workflows/ci_babysitter", headers=AUTH)).json()
            assert got["source"] == "stored"

            # trigger resolves the stored doc: 1 action node, no inputs needed
            resp = await client.post(
                "/api/workflows/ci_babysitter/trigger", headers=AUTH, json={}
            )
            assert resp.status_code == 202
            run_id = resp.json()["run_id"]
            data = await _poll_status(client, run_id, "done")
            assert data["counts"]["node_executions"] == 1


async def test_flagship_stored_doc_e2e_over_sse(
    tmp_path: Path,
) -> None:
    """The canonical web path: PUT a stored doc, trigger it, watch the
    SSE stream to done — through a real server."""
    gated = """\
workflow: wf_e2e
nodes:
  - id: work
    type: agent
    runner: builtin:gate
edges:
  - from: work
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""
    runner = GateRunner()
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, runner=runner), token=TOKEN
    )
    async with _serve(app) as base_url, httpx.AsyncClient(base_url=base_url, timeout=10) as client:
        resp = await client.put(
            "/api/workflows/wf_e2e", headers=AUTH, json={"yaml": gated}
        )
        assert resp.status_code == 200
        resp = await client.post(
            "/api/workflows/wf_e2e/trigger", headers=AUTH, json={}
        )
        assert resp.status_code == 202
        run_id = resp.json()["run_id"]

        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=AUTH
        ) as stream:
            lines = stream.aiter_lines()
            first = await asyncio.wait_for(_read_frames(lines, until="snapshot"), 5)
            assert first[-1][1]["run"]["workflow_name"] == "wf_e2e"
            runner.gate.set()
            frames = await asyncio.wait_for(_read_frames(lines, until="done"), 5)
        assert frames[-1][1]["status"] == "done"
        events = [d["event"] for e, d in frames if e == "log"]
        assert "node.complete" in events and "workflow.complete" in events


async def test_context_endpoints_501_in_web_mode(tmp_path: Path) -> None:
    """The context store is hosted-only; web mode answers 501 (route
    exists, backend absent) rather than 404."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        assert (await client.get("/api/context", headers=AUTH)).status_code == 501
        assert (
            await client.put("/api/context/d", headers=AUTH,
                             json={"title": "t", "body": "b"})
        ).status_code == 501
        assert (
            await client.get("/api/context/search?q=x", headers=AUTH)
        ).status_code == 501
        assert (await client.get("/api/billing", headers=AUTH)).status_code == 501


async def test_templates_endpoint(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/templates", headers=AUTH)).json()
        names = {t["name"] for t in body["templates"]}
        assert "mr_watchdog" in names and "pr_triage_hook" in names
        for template in body["templates"]:
            assert template["yaml"] and template["description"]
