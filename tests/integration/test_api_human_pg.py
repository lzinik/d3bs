"""POST /api/runs/{id}/input against real Postgres (serve mode, PR 5.1):
tenant isolation, the request_resume admission path, and the store's
submit_node_input/waiting_inputs/set_execution_outputs trio under a
real asyncpg pool (unit tests only exercise SQLite for these)."""

from __future__ import annotations

import json
from typing import Any

import pytest

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres


async def _seed_waiting_human_run(
    store: Any, *, run_id: str, node_id: str = "gate"
) -> int:
    """A run 'parked' at a single waiting human node — as if a worker
    had already driven it there. No worker runs in this test process,
    so the row is seeded directly, the same way
    test_api_serve_pg.py::test_read_path_redacts_non_pattern_tenant_token
    seeds an execution row without a worker."""
    await store.create_run(run_id=run_id, workflow_name="wf_human", doc_json="{}", trigger={})
    seq = await store.begin_execution(
        run_id=run_id, node_id=node_id, node_kind="human", epoch=0
    )
    await store.set_execution_outputs(
        run_id, seq, {"prompt": "Ship it?", "choices": ["approve", "reject"]}, epoch=0
    )
    await store.set_run_status(run_id, "parked", epoch=0)
    return seq


async def test_serve_mode_input_sets_resume_intent(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    acme = two_tenants["acme"]
    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-human-acme"
    # node_exec_seq is a GLOBAL sequence in Postgres (store_protocol.py's
    # only requirement is monotonic PER RUN, gaps fine) — capture the
    # seq this test's own row actually got rather than assuming 1.
    seq = await _seed_waiting_human_run(scoped, run_id=run_id)

    async with _client(serve_app) as client:
        detail = (await client.get(f"/api/runs/{run_id}", headers=_auth(acme))).json()
        assert len(detail["waiting"]) == 1
        assert detail["waiting"][0] == {
            "node_id": "gate", "seq": seq, "prompt": "Ship it?",
            "choices": ["approve", "reject"], "wake_at": None,
        }

        resp = await client.post(
            f"/api/runs/{run_id}/input",
            headers=_auth(acme),
            json={"decision": "approve", "comment": "lgtm"},
        )
        assert resp.status_code == 202, resp.text
        assert resp.json() == {
            "run_id": run_id, "node_id": "gate", "status": "resume_requested",
        }

    # serve mode never drives in-process: the decision is durably
    # merged into the row (submit_node_input), and request_resume set
    # the SAME resume-intent columns POST /resume relies on for a
    # worker's claim loop to pick up — verified directly against the
    # row, mirroring test_api_serve_pg.py's own resume-intent check.
    pool = await serve_app.state.base_store._pool()
    row = await pool.fetchrow(
        "SELECT resume_requested_at, resume_force FROM workflow_runs"
        " WHERE run_id = $1",
        run_id,
    )
    assert row is not None
    assert row["resume_requested_at"] is not None
    assert row["resume_force"] is False

    exec_row = await pool.fetchrow(
        "SELECT outputs_json FROM node_executions WHERE run_id = $1 AND node_id = 'gate'",
        run_id,
    )
    assert exec_row is not None
    outputs = json.loads(exec_row["outputs_json"])
    assert outputs["decision"] == "approve"
    assert outputs["comment"] == "lgtm"
    assert outputs["submitted_by"] is not None  # the acme key's key_id
    assert outputs["submitted_at"] is not None

    # already decided: a second submission 409s.
    async with _client(serve_app) as client:
        resp = await client.post(
            f"/api/runs/{run_id}/input", headers=_auth(acme), json={"decision": "reject"}
        )
        assert resp.status_code == 409


async def test_input_is_tenant_scoped_like_every_other_run_endpoint(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    acme, globex = two_tenants["acme"], two_tenants["globex"]
    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-human-cross-tenant"
    await _seed_waiting_human_run(scoped, run_id=run_id)

    async with _client(serve_app) as client:
        # a foreign tenant's run_id 404s here exactly as it does on
        # every other /api/runs/{id}/* endpoint.
        resp = await client.post(
            f"/api/runs/{run_id}/input", headers=_auth(globex), json={"decision": "approve"}
        )
        assert resp.status_code == 404

        resp = await client.get(f"/api/runs/{run_id}", headers=_auth(globex))
        assert resp.status_code == 404

        # the owning tenant can still submit it.
        resp = await client.post(
            f"/api/runs/{run_id}/input", headers=_auth(acme), json={"decision": "reject"}
        )
        assert resp.status_code == 202


async def test_unknown_decision_422_and_unknown_run_404(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    acme = two_tenants["acme"]
    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-human-bad-decision"
    await _seed_waiting_human_run(scoped, run_id=run_id)

    async with _client(serve_app) as client:
        resp = await client.post(
            f"/api/runs/{run_id}/input", headers=_auth(acme), json={"decision": "bogus"}
        )
        assert resp.status_code == 422

        resp = await client.post(
            "/api/runs/ghost/input", headers=_auth(acme), json={"decision": "approve"}
        )
        assert resp.status_code == 404
