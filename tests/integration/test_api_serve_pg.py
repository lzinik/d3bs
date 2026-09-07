"""create_app(mode='serve') against a real Postgres: tenant auth,
cross-tenant isolation via scoped stores, env policy, trigger/resume
intent rows."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from d3bs.api.events import SNAPSHOT_EVENT
from d3bs.hosted import tenants as hosted_tenants

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres

WF_YAML = """\
workflow: pr_triage
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""






async def test_tenant_auth_and_identity(serve_app: Any, two_tenants: dict[str, str]) -> None:
    async with _client(serve_app) as client:
        assert (await client.get("/api/runs")).status_code == 401
        assert (
            await client.get("/api/runs", headers=_auth("d3bs_garbage_nope"))
        ).status_code == 401

        me = (await client.get("/api/me", headers=_auth(two_tenants["acme"]))).json()
        assert me["tenant"] == {"id": "acme", "name": "Acme Corp"}

        # revoked keys fail closed (cache is fresh per app instance)
        pool = await serve_app.state.base_store._pool()
        extra = await hosted_tenants.issue_key(pool, "globex")
        assert (
            await client.get("/api/me", headers=_auth(extra.token))
        ).status_code == 200
        # note: the 30s principal cache means revocation is eventually
        # consistent within a process; verify the store-level refusal
        assert await hosted_tenants.revoke_key(pool, extra.key_id) is True
        assert await hosted_tenants.verify_token(pool, extra.token) is None


async def test_cross_tenant_isolation(serve_app: Any, two_tenants: dict[str, str]) -> None:
    acme, globex = two_tenants["acme"], two_tenants["globex"]
    async with _client(serve_app) as client:
        # same workflow name per tenant, isolated content
        for token, marker in ((acme, "acme/web"), (globex, "globex/api")):
            resp = await client.put(
                "/api/workflows/pr_triage",
                headers=_auth(token),
                json={"yaml": WF_YAML.replace("acme/web", marker)},
            )
            assert resp.status_code == 200, resp.text
        a_doc = (await client.get("/api/workflows/pr_triage", headers=_auth(acme))).json()
        g_doc = (await client.get("/api/workflows/pr_triage", headers=_auth(globex))).json()
        assert "acme/web" in a_doc["yaml"] and "globex/api" in g_doc["yaml"]

        # acme triggers its stored doc: run row created + immediately claimable
        resp = await client.post(
            "/api/workflows/pr_triage/trigger", headers=_auth(acme), json={}
        )
        assert resp.status_code == 202, resp.text
        run_id = resp.json()["run_id"]
        run = (await client.get(f"/api/runs/{run_id}", headers=_auth(acme))).json()
        assert run["status"] == "parked" and run["wake_at"] is not None

        # every read/mutation path 404s for the other tenant
        for path in (
            f"/api/runs/{run_id}",
            f"/api/runs/{run_id}/executions",
            f"/api/runs/{run_id}/channels",
            f"/api/runs/{run_id}/events",
        ):
            assert (
                await client.get(path, headers=_auth(globex))
            ).status_code == 404, path
        assert (
            await client.post(f"/api/runs/{run_id}/resume", headers=_auth(globex))
        ).status_code == 404

        # stats are tenant-scoped
        a_stats = (await client.get("/api/stats", headers=_auth(acme))).json()
        g_stats = (await client.get("/api/stats", headers=_auth(globex))).json()
        assert a_stats["total"] == 1 and g_stats["total"] == 0

        # resume records intent on the row for a worker to claim
        resp = await client.post(
            f"/api/runs/{run_id}/resume", headers=_auth(acme), json={"force": True}
        )
        assert resp.status_code == 202
        assert resp.json()["status"] == "resume_requested"
        pool = await serve_app.state.base_store._pool()
        row = await pool.fetchrow(
            "SELECT resume_requested_at, resume_force FROM workflow_runs"
            " WHERE run_id = $1",
            run_id,
        )
        assert row is not None
        assert row["resume_requested_at"] is not None and row["resume_force"] is True


async def test_env_policy_hosted(serve_app: Any, two_tenants: dict[str, str]) -> None:
    acme = two_tenants["acme"]
    env_yaml = WF_YAML.replace('mr_id: "1"', "mr_id: ${PR_NUMBER}")
    secret_yaml = WF_YAML.replace(
        'repo_path: acme/web', "repo_path: ${secret:repo.path}"
    ).replace("workflow: pr_triage", "workflow: secret_wf")
    async with _client(serve_app) as client:
        # plain ${VAR} is refused everywhere in hosted mode
        resp = await client.post(
            "/api/workflows/validate", headers=_auth(acme), json={"yaml": env_yaml}
        )
        body = resp.json()
        assert body["ok"] is False
        assert any("${PR_NUMBER}" in e for e in body["errors"])
        resp = await client.put(
            "/api/workflows/pr_triage", headers=_auth(acme), json={"yaml": env_yaml}
        )
        assert resp.status_code == 422

        # ${secret:KEY} validates + stores; triggering without the
        # credential 422s with the missing key; with it, 202.
        resp = await client.post(
            "/api/workflows/validate", headers=_auth(acme), json={"yaml": secret_yaml}
        )
        assert resp.json()["ok"] is True
        resp = await client.put(
            "/api/workflows/secret_wf", headers=_auth(acme), json={"yaml": secret_yaml}
        )
        assert resp.status_code == 200, resp.text
        resp = await client.post(
            "/api/workflows/secret_wf/trigger", headers=_auth(acme), json={}
        )
        assert resp.status_code == 422
        assert "${secret:repo.path}" in resp.json()["detail"]

        await serve_app.state.cred_store.set(
            "acme", "repo.path", "acme/private-repo", accessor="test"
        )
        resp = await client.post(
            "/api/workflows/secret_wf/trigger", headers=_auth(acme), json={}
        )
        assert resp.status_code == 202, resp.text

        # the resolves were audited (miss then hit)
        pool = await serve_app.state.base_store._pool()
        audit = await pool.fetch(
            "SELECT found FROM credential_access_audit"
            " WHERE tenant_id = 'acme' AND key = 'repo.path'"
            " AND event = 'resolve' ORDER BY audit_id"
        )
        assert [r["found"] for r in audit] == [False, True]

        # H5: the credential store was only PROBED for existence — the
        # stored run row (nobody has driven it; there is no worker in
        # this test) keeps the LITERAL reference, never the resolved
        # value. GET /api/runs/{id} echoes the same template.
        run_id = resp.json()["run_id"]
        row = await pool.fetchrow(
            "SELECT doc_json FROM workflow_runs WHERE run_id = $1", run_id
        )
        assert row is not None
        assert "acme/private-repo" not in row["doc_json"]
        assert "${secret:repo.path}" in row["doc_json"]

        detail = (
            await client.get(f"/api/runs/{run_id}", headers=_auth(acme))
        ).json()
        assert "acme/private-repo" not in str(detail)
        assert detail["doc"]["nodes"][0]["with"]["repo_path"] == "${secret:repo.path}"


async def test_read_path_redacts_non_pattern_tenant_token(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """M8 belt-and-braces: `api/runs.py`'s read path (`/executions` and
    the SSE snapshot) must redact a tenant's stored credential from an
    execution error even when the value is opaque (no recognisable
    pattern) and the row was written WITHOUT going through the worker's
    write-time scrub hook (hosted/worker.py) — e.g. a row from before
    that fix shipped, or written by some other path. `_redactor_for`
    (api/runs.py) builds a tenant-scoped redactor from the credential
    store for exactly this case."""
    acme = two_tenants["acme"]
    SECRET = "opaque-jira-server-pat-does-not-match-any-pattern-000111222"
    await serve_app.state.cred_store.set(
        "acme", "jira.token", SECRET, accessor="test"
    )

    # Seed a run + execution directly on the scoped store — bypassing
    # the worker entirely, so nothing has scrubbed this error yet.
    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-read-path-redact"
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    seq = await scoped.begin_execution(
        run_id=run_id, node_id="check", node_kind="action", epoch=0
    )
    await scoped.complete_execution(
        run_id, seq, status="failed",
        error=f"401 from jira: token {SECRET} rejected",
        epoch=0,
    )
    # The run row itself has its own status, separate from the
    # execution's — `complete_execution` only touches `node_executions`.
    # Bypassing the worker means nothing ever marks the RUN terminal, so
    # `/events` would loop on heartbeats forever and its generator would
    # never return. httpx's `ASGITransport` runs the whole ASGI app to
    # completion before handing back anything (see
    # `httpx._transports.asgi.ASGITransport.handle_async_request`), so
    # `client.stream(...)` below would hang forever waiting on a
    # response that never finishes. Mark the run terminal so the SSE
    # generator's `if run.status in TERMINAL_STATUSES: ...; return`
    # fires right after the snapshot frame.
    await scoped.set_run_status(run_id, "failed", reason="test", epoch=0)

    async with _client(serve_app) as client:
        resp = await client.get(
            f"/api/runs/{run_id}/executions", headers=_auth(acme)
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert SECRET not in str(body)
        assert "401" in body["executions"][0]["error"]

        chan = await client.get(f"/api/runs/{run_id}/channels", headers=_auth(acme))
        assert SECRET not in str(chan.json())

        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=_auth(acme)
        ) as stream:
            async for line in stream.aiter_lines():
                if line.startswith("data:"):
                    assert SECRET not in line
                    break

    # A foreign tenant's redactor must NOT be seeded with acme's secret.
    globex = two_tenants["globex"]
    globex_scoped = serve_app.state.base_store.scoped("globex")
    g_run_id = "run-read-path-globex"
    await globex_scoped.create_run(
        run_id=g_run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    g_seq = await globex_scoped.begin_execution(
        run_id=g_run_id, node_id="check", node_kind="action", epoch=0
    )
    await globex_scoped.complete_execution(
        g_run_id, g_seq, status="failed", error=f"leaked {SECRET} unexpectedly",
        epoch=0,
    )
    async with _client(serve_app) as client:
        resp = await client.get(
            f"/api/runs/{g_run_id}/executions", headers=_auth(globex)
        )
        assert resp.status_code == 200, resp.text
        # globex has no credential matching SECRET, so it isn't scrubbed
        # here — proves the redactor really is tenant-scoped, not global.
        assert SECRET in resp.json()["executions"][0]["error"]


async def test_relay_reconnect_snapshot_redacts_tenant_credential(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """M8 + M15: the relay's LISTEN-reconnect snapshot must be scrubbed
    too, not just the connect-time one.

    ``NotifyRelay._emit_reconnect_snapshots`` (hosted/notify.py) builds
    its snapshot off the base, unscoped store with no redactor — it has
    no request, so it has no tenant. ``stream_events`` therefore
    re-scrubs every relayed snapshot with the request's own
    tenant-scoped redactor before yielding it; without that, one
    ``/events`` stream would ship a scrubbed first frame and then a raw
    reconnect frame carrying the same execution error.
    """
    acme = two_tenants["acme"]
    SECRET = "opaque-relay-replay-pat-matches-no-pattern-000333444"
    await serve_app.state.cred_store.set(
        "acme", "jira.token", SECRET, accessor="test"
    )

    # Seed a run + failed execution directly on the scoped store, as in
    # `test_read_path_redacts_non_pattern_tenant_token`: nothing has
    # scrubbed this error at write time.
    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-relay-replay-redact"
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    seq = await scoped.begin_execution(
        run_id=run_id, node_id="check", node_kind="action", epoch=0
    )
    await scoped.complete_execution(
        run_id, seq, status="failed",
        error=f"401 from jira: token {SECRET} rejected",
        epoch=0,
    )
    # The RUN row stays non-terminal for the whole test: that keeps the
    # connect-time snapshot from ending the stream before the relayed
    # one arrives, and it keeps the generator's heartbeat status
    # re-check from firing. The stream is ended below by a
    # `workflow.complete` payload instead, exactly as a real worker's
    # NOTIFY would end it.
    bus = serve_app.state.bus
    relay = serve_app.state.relay  # the one create_app wired up

    async with _client(serve_app) as client:
        request = asyncio.create_task(
            client.get(f"/api/runs/{run_id}/events", headers=_auth(acme))
        )
        try:
            # `stream_events` subscribes before it builds its snapshot,
            # so a live run id means the connect-time frame is either
            # out or queued behind nothing.
            for _ in range(200):
                if run_id in bus.live_run_ids():
                    break
                await asyncio.sleep(0.05)
            assert run_id in bus.live_run_ids()

            # A second subscriber sees the raw payload the relay
            # publishes — the same dict `stream_events` receives.
            spy = bus.subscribe(run_id)
            try:
                await relay._emit_reconnect_snapshots()
                bus.publish(
                    run_id,
                    {"event": "workflow.complete", "run_id": run_id, "status": "failed"},
                )
                resp = await asyncio.wait_for(request, 20)
                raw = await asyncio.wait_for(spy.get(), 5)
            finally:
                bus.unsubscribe(run_id, spy)
        finally:
            request.cancel()

    assert resp.status_code == 200, resp.text
    body = resp.text
    # The relayed frame really did arrive (the connect-time one carries
    # `"replay": false`) ...
    assert '"replay": true' in body
    # ... and no frame on this stream carries the credential.
    assert SECRET not in body
    assert "401" in body  # scrubbed, not dropped

    # The relay itself still publishes the unscrubbed snapshot, and
    # `stream_events` must not have mutated that shared dict in place —
    # it fans out to every subscriber of this run.
    assert raw["event"] == SNAPSHOT_EVENT
    assert raw["snapshot"]["replay"] is True
    assert SECRET in raw["snapshot"]["executions"][0]["error"]


async def test_list_runs_redacts_tenant_credential(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """M8 belt-and-braces, pinned for `GET /api/runs` and the SSE
    snapshot's `run` summary too: `list_runs` and `build_snapshot` both
    render a `RunSummary` from the raw row, so they must run the same
    `_redactor_for`-built tenant redactor over `status_reason` that
    `/executions` already gets via `Execution.from_row` — otherwise a
    `status_reason` written by any path that bypassed the worker's
    write-time scrub (hosted/worker.py) leaks straight out of the list
    endpoint and the initial `/events` frame."""
    acme = two_tenants["acme"]
    SECRET = "opaque-jira-server-pat-does-not-match-any-pattern-555666777"
    await serve_app.state.cred_store.set(
        "acme", "jira.token", SECRET, accessor="test"
    )

    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-list-runs-redact"
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    # Terminal from the start — bypasses the worker's write-time scrub
    # entirely, and (per the sibling test above) must be terminal
    # anyway so the `/events` stream below returns after the snapshot
    # frame instead of hanging on heartbeats forever.
    await scoped.set_run_status(
        run_id, "failed", reason=f"run failed: token {SECRET} rejected", epoch=0
    )

    async with _client(serve_app) as client:
        resp = await client.get("/api/runs", headers=_auth(acme))
        assert resp.status_code == 200, resp.text
        assert SECRET not in resp.text
        body = resp.json()
        by_id = {r["run_id"]: r for r in body["runs"]}
        assert run_id in by_id
        assert by_id[run_id]["status_reason"]
        assert "rejected" in by_id[run_id]["status_reason"]

        async with client.stream(
            "GET", f"/api/runs/{run_id}/events", headers=_auth(acme)
        ) as stream:
            async for line in stream.aiter_lines():
                if line.startswith("data:"):
                    assert SECRET not in line
                    assert "rejected" in line
                    break

    # Tenant scoping: globex has no matching credential, so its own
    # run's status_reason comes back unscrubbed.
    globex = two_tenants["globex"]
    globex_scoped = serve_app.state.base_store.scoped("globex")
    g_run_id = "run-list-runs-globex"
    await globex_scoped.create_run(
        run_id=g_run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    await globex_scoped.set_run_status(
        g_run_id, "failed", reason=f"run failed: token {SECRET} rejected", epoch=0
    )
    async with _client(serve_app) as client:
        resp = await client.get("/api/runs", headers=_auth(globex))
        assert resp.status_code == 200, resp.text
        assert SECRET in resp.text


async def test_workflow_revisions_hosted(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """PR 5.5, serve mode against real Postgres: PUT stamps
    ``created_by`` from the tenant's key id, list/get/restore work, and
    a tenant's revision history is invisible to (and unrestorable by)
    every other tenant — the same ``scoped()`` isolation every other
    workflow-document endpoint already has."""
    acme, globex = two_tenants["acme"], two_tenants["globex"]
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/workflows/pr_triage",
            headers=_auth(acme),
            json={"yaml": WF_YAML, "message": "acme v1"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["rev"] == 1

        v2 = WF_YAML.replace("acme/web", "acme/web2")
        resp = await client.put(
            "/api/workflows/pr_triage", headers=_auth(acme), json={"yaml": v2}
        )
        assert resp.status_code == 200 and resp.json()["rev"] == 2

        listed = (
            await client.get("/api/workflows/pr_triage/revisions", headers=_auth(acme))
        ).json()["revisions"]
        assert [r["rev"] for r in listed] == [2, 1]
        assert listed[1]["message"] == "acme v1"
        assert listed[1]["created_by"] is not None  # the tenant's key_id, not None

        one = (
            await client.get(
                "/api/workflows/pr_triage/revisions/1", headers=_auth(acme)
            )
        ).json()
        assert "acme/web" in one["yaml"] and "acme/web2" not in one["yaml"]

        # a foreign tenant sees none of it: unknown workflow -> 404
        assert (
            await client.get(
                "/api/workflows/pr_triage/revisions", headers=_auth(globex)
            )
        ).status_code == 404
        assert (
            await client.get(
                "/api/workflows/pr_triage/revisions/1", headers=_auth(globex)
            )
        ).status_code == 404
        assert (
            await client.post(
                "/api/workflows/pr_triage/revisions/1/restore", headers=_auth(globex)
            )
        ).status_code == 404

        resp = await client.post(
            "/api/workflows/pr_triage/revisions/1/restore", headers=_auth(acme)
        )
        assert resp.status_code == 201 and resp.json()["rev"] == 3
        got = (
            await client.get("/api/workflows/pr_triage", headers=_auth(acme))
        ).json()
        assert "acme/web2" not in got["yaml"] and got["rev"] == 3


async def test_get_run_redacts_tenant_credential(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """M8 belt-and-braces: pins `GET /api/runs/{run_id}` (`get_run` in
    api/runs.py) to the same tenant-scoped `_redactor_for` used by
    `/executions` and `/channels`, instead of the process-global
    redactor — a tenant's stored credential must be scrubbed from both
    `doc` and `status_reason` on the read path even for a row written
    without going through the worker's write-time scrub hook."""
    acme = two_tenants["acme"]
    SECRET = "opaque-jira-server-pat-does-not-match-any-pattern-333444555"
    await serve_app.state.cred_store.set(
        "acme", "jira.token", SECRET, accessor="test"
    )

    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-get-run-redact"
    doc_json = json.dumps(
        {"nodes": [{"id": "check", "with": {"note": f"token {SECRET} here"}}]}
    )
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json=doc_json, trigger={}
    )
    await scoped.set_run_status(
        run_id, "failed", reason=f"run failed: token {SECRET} rejected", epoch=0
    )
    seq = await scoped.begin_execution(
        run_id=run_id, node_id="check", node_kind="action", epoch=0
    )
    await scoped.complete_execution(
        run_id, seq, status="failed",
        error=f"401 from jira: token {SECRET} rejected",
        epoch=0,
    )

    async with _client(serve_app) as client:
        resp = await client.get(f"/api/runs/{run_id}", headers=_auth(acme))
        assert resp.status_code == 200, resp.text
        assert SECRET not in resp.text
        body = resp.json()
        assert body["status_reason"]
        assert "rejected" in body["status_reason"]
        assert SECRET not in json.dumps(body["doc"])

        # Consistency with /executions: same tenant, same secret.
        exec_resp = await client.get(
            f"/api/runs/{run_id}/executions", headers=_auth(acme)
        )
        assert exec_resp.status_code == 200, exec_resp.text
        assert SECRET not in exec_resp.text

    # A foreign tenant (globex) has no matching credential, so its own
    # run's SECRET-shaped value is NOT scrubbed here — proves the
    # redactor really is tenant-scoped, same as `/executions`.
    globex = two_tenants["globex"]
    globex_scoped = serve_app.state.base_store.scoped("globex")
    g_run_id = "run-get-run-globex"
    g_doc_json = json.dumps(
        {"nodes": [{"id": "check", "with": {"note": f"token {SECRET} here"}}]}
    )
    await globex_scoped.create_run(
        run_id=g_run_id, workflow_name="wf", doc_json=g_doc_json, trigger={}
    )
    await globex_scoped.set_run_status(
        g_run_id, "failed", reason=f"run failed: token {SECRET} rejected", epoch=0
    )

    async with _client(serve_app) as client:
        resp = await client.get(f"/api/runs/{g_run_id}", headers=_auth(globex))
        assert resp.status_code == 200, resp.text
        assert SECRET in resp.text


async def test_get_run_redacts_credential_in_trigger(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """`trigger` is caller-supplied (webhook body / trigger inputs), so
    unlike `doc` it can genuinely carry a raw credential value rather
    than a template reference. `from_row_detail` already scrubs `doc`
    and `status_reason` (see `test_get_run_redacts_tenant_credential`
    above); this pins `trigger` to the same tenant-scoped `_redactor_for`
    read-path scrub, while proving the rest of the trigger structure
    (keys, surrounding text) survives untouched."""
    acme = two_tenants["acme"]
    SECRET = "opaque-jira-server-pat-does-not-match-any-pattern-777888999"
    await serve_app.state.cred_store.set(
        "acme", "jira.token", SECRET, accessor="test"
    )

    scoped = serve_app.state.base_store.scoped("acme")
    run_id = "run-get-run-trigger-redact"
    trigger = {"inputs": {"api_token": SECRET, "note": f"token {SECRET} here"}, "kind": "webhook"}
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger=trigger
    )

    async with _client(serve_app) as client:
        resp = await client.get(f"/api/runs/{run_id}", headers=_auth(acme))
        assert resp.status_code == 200, resp.text
        assert SECRET not in resp.text
        body = resp.json()
        assert body["trigger"]["kind"] == "webhook"
        api_token = body["trigger"]["inputs"]["api_token"]
        assert isinstance(api_token, str) and api_token and api_token != SECRET
        assert "here" in body["trigger"]["inputs"]["note"]

    # A foreign tenant (globex) has no matching credential, so its own
    # run's SECRET-shaped value is NOT scrubbed here — same tenant-scoping
    # proof as `test_get_run_redacts_tenant_credential`.
    globex = two_tenants["globex"]
    globex_scoped = serve_app.state.base_store.scoped("globex")
    g_run_id = "run-get-run-trigger-globex"
    await globex_scoped.create_run(
        run_id=g_run_id, workflow_name="wf", doc_json="{}", trigger=trigger
    )

    async with _client(serve_app) as client:
        resp = await client.get(f"/api/runs/{g_run_id}", headers=_auth(globex))
        assert resp.status_code == 200, resp.text
        assert resp.json()["trigger"]["inputs"]["api_token"] == SECRET
