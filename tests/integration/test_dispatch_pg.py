"""End-to-end: signed webhook → queue → dispatch → engine-driven run.

The fuse the roadmap called "run executor + trigger layer": a delivery
enters through the per-tenant ingress, a claimed queue event builds the
tenant's per-run runtime (recording fakes; audited credential
resolves), and the engine drives the stored workflow to terminal.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import yaml
from cryptography.fernet import Fernet
from httpx import ASGITransport

from d3bs.api import create_app
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.hosted import tenants as hosted_tenants
from d3bs.hosted.dispatch import DispatchError, create_leased_run, dispatch_event
from d3bs.hosted.fakes import RecordingProviderClient
from d3bs.hosted.queue import PostgresWorkQueue
from d3bs.tenant_runtime import build_tenant_runtime

pytestmark = pytest.mark.requires_postgres

SECRET = "fake-hook-secret-0123456789"
SENTINEL = "fake-acme-github-token-0123456789"

WF_YAML = """\
workflow: pr_triage
trigger:
  type: webhook
  provider: github
  events: ["pull_request.opened"]
  map:
    repo_path: $payload.repository.full_name
    mr_id: $payload.pull_request.number
  inputs:
    repo_path: "!required"
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: $trigger.repo_path
      mr_id: $trigger.mr_id
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""


@pytest.fixture
async def stack(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> AsyncIterator[dict[str, Any]]:
    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("D3BS_FAKE_PROVIDERS", "1")
    monkeypatch.setenv("D3BS_FAKE_PROVIDERS_LOG", str(tmp_path / "calls.jsonl"))
    monkeypatch.setenv("D3BS_TENANT_RUN_ROOT", str(tmp_path / "tenants"))
    app = create_app(mode="serve", db_url=pg_dsn)
    async with app.router.lifespan_context(app):
        pool = await app.state.base_store._pool()
        record, key = await hosted_tenants.create_tenant(pool, "acme")
        await app.state.cred_store.set(
            "acme", "webhook.github.secret", SECRET, accessor="test"
        )
        await app.state.cred_store.set(
            "acme", "github.token", SENTINEL, accessor="test"
        )
        yield {
            "app": app,
            "pool": pool,
            "token": key.token,
            "webhook_token": record.webhook_token,
            "calls_log": tmp_path / "calls.jsonl",
        }


def _signed(body: dict[str, Any], delivery: str) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(SECRET.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-GitHub-Event": "pull_request",
        "X-GitHub-Delivery": delivery,
        "Content-Type": "application/json",
    }


async def test_webhook_to_done_run(stack: dict[str, Any]) -> None:
    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200, resp.text
        got = (await client.get("/api/workflows/pr_triage", headers=auth)).json()
        assert got["webhook_url"] == f"/webhooks/github/{stack['webhook_token']}"

        body = {
            "action": "opened",
            "pull_request": {"number": 42},
            "repository": {"full_name": "acme/web"},
        }
        raw, headers = _signed(body, "delivery-1")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["workflows"] == ["pr_triage"]

    # a worker's tick: claim + dispatch (which now creates + leases the
    # run and acks the event itself, BEFORE driving — C3/H11)
    queue = PostgresWorkQueue(stack["pool"])
    events = await queue.claim(owner="w-test", limit=5, lease=timedelta(seconds=60))
    assert len(events) == 1
    result = await dispatch_event(
        events[0],
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        queue=queue,
        owner="w-test",
    )
    assert result.status == "done"
    row = await stack["pool"].fetchrow(
        "SELECT status, run_id FROM queue_events WHERE event_seq = $1",
        events[0].event_seq,
    )
    assert row is not None and row["status"] == "done" and row["run_id"] == result.run_id

    # the run is tenant-scoped, its inputs mapped from the payload
    scoped = app.state.base_store.scoped("acme")
    run = await scoped.get_run(result.run_id)
    assert run is not None and run.status == "done"
    assert run.trigger == {"repo_path": "acme/web", "mr_id": 42}
    execs = await scoped.list_executions(result.run_id)
    assert [(e.node_id, e.status) for e in execs] == [("check", "ok")]

    # the recording fake proves the run used ACME's sentinel token
    calls = [
        json.loads(line)
        for line in stack["calls_log"].read_text().splitlines()
    ]
    assert calls and all(c["tenant"] == "acme" and c["token"] == SENTINEL for c in calls)

    # ...and the credential audit ties the resolves to this dispatch
    audit = await stack["pool"].fetch(
        "SELECT key, accessor FROM credential_access_audit"
        " WHERE tenant_id = 'acme' AND accessor = 'worker:w-test'"
    )
    assert any(r["key"] == "github.token" for r in audit)


async def test_poison_event_dead_letters(stack: dict[str, Any]) -> None:
    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        # payload missing the mapped path → dispatch must nack, not crash
        body = {"action": "opened", "pull_request": {"number": 1}}
        raw, headers = _signed(body, "delivery-poison")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200

    queue = PostgresWorkQueue(stack["pool"])
    for attempt in range(1, 6):
        events = await queue.claim(owner="w", limit=1, lease=timedelta(seconds=60))
        assert len(events) == 1 and events[0].attempts == attempt
        with pytest.raises(DispatchError, match="repository"):
            await dispatch_event(
                events[0],
                base_store=app.state.base_store,
                cred_store=app.state.cred_store,
                queue=queue,
                owner="w",
            )
        assert events[0].event_seq is not None
        await queue.nack(
            events[0].event_seq, retry_in=timedelta(0), error="map failure"
        )
    assert await queue.claim(owner="w", limit=1, lease=timedelta(seconds=60)) == []
    status = await stack["pool"].fetchval(
        "SELECT status FROM queue_events WHERE event_id LIKE 'delivery-poison%'"
    )
    assert status == "dead"


async def test_platform_fallback_flags_dispatched_run(
    stack: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A credless-LLM tenant's webhook run under the platform env gets
    llm_managed=true (credential-source-at-build semantics: an
    action-only workflow still flags — it bills zero tokens)."""
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://localhost:1/v1")
    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        body = {"action": "opened", "pull_request": {"number": 7},
                "repository": {"full_name": "acme/web"}}
        raw, headers = _signed(body, "delivery-managed")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200

    queue = PostgresWorkQueue(stack["pool"])
    events = await queue.claim(owner="w-m", limit=1, lease=timedelta(seconds=60))
    assert len(events) == 1

    # mirror the worker's on_run_started stamping
    async def on_run_started(run_id: str, runtime: Any) -> None:
        if runtime.llm_managed:
            await app.state.base_store.mark_llm_managed(run_id)

    result = await dispatch_event(
        events[0],
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        queue=queue,
        owner="w-m",
        on_run_started=on_run_started,
    )
    assert result.status == "done"
    run = await app.state.base_store.scoped("acme").get_run(result.run_id)
    assert run is not None and run.llm_managed is True

    # with a BYO base_url stored, a second run is unflagged
    # (H4: written directly to the cred store — bypassing the
    # PUT /api/connectors write-time check this test isn't exercising —
    # so allowlist the synthetic host the same way an operator would
    # for a real self-hosted endpoint.)
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "tenant")
    await app.state.cred_store.set(
        "acme", "llm.base_url", "http://tenant:11434/v1", accessor="test"
    )
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        raw, headers = _signed(body, "delivery-byo")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200
    events = await queue.claim(owner="w-m", limit=1, lease=timedelta(seconds=60))
    result = await dispatch_event(
        events[0],
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        queue=queue,
        owner="w-m",
        on_run_started=on_run_started,
    )
    run = await app.state.base_store.scoped("acme").get_run(result.run_id)
    assert run is not None and run.llm_managed is False


async def test_slow_run_outlives_queue_lease_without_duplicating(
    stack: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """C3: a node slower than the queue claim lease used to be
    re-claimed and re-dispatched as a brand-new run every lease period.
    ``dispatch_event`` now acks (with run_id recorded) BEFORE driving,
    so the event is durably 'done' long before the slow node finishes —
    a second claim attempt while the drive is still in flight must find
    nothing, and only one run must ever exist for this delivery."""

    async def _slow_fetch_mr_state(
        self: RecordingProviderClient, repo: Any, *, mr_id: str
    ) -> dict[str, Any]:
        await asyncio.sleep(3)
        return {"state": "merged", "has_conflicts": False, "approved": True,
                "behind_count": 0}

    monkeypatch.setattr(
        RecordingProviderClient, "fetch_mr_state", _slow_fetch_mr_state
    )

    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        body = {"action": "opened", "pull_request": {"number": 99},
                "repository": {"full_name": "acme/web"}}
        raw, headers = _signed(body, "delivery-slow")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200

    queue = PostgresWorkQueue(stack["pool"])
    # A 1s queue claim lease — far shorter than the 3s the node sleeps.
    events = await queue.claim(owner="w-slow", limit=1, lease=timedelta(seconds=1))
    assert len(events) == 1

    drive = asyncio.create_task(
        dispatch_event(
            events[0],
            base_store=app.state.base_store,
            cred_store=app.state.cred_store,
            queue=queue,
            owner="w-slow",
        )
    )
    try:
        # Give the queue claim time to expire (1s) while the node is
        # still sleeping (3s total) — the old code would have let this
        # event be re-claimed and re-dispatched right here.
        await asyncio.sleep(1.5)
        again = await queue.claim(owner="w-other", limit=5, lease=timedelta(seconds=60))
        assert again == [], "event was re-claimed while still driving (C3 regression)"

        row = await stack["pool"].fetchrow(
            "SELECT status, run_id, attempts FROM queue_events"
            " WHERE event_id LIKE 'delivery-slow%'"
        )
        assert row is not None
        assert row["status"] == "done"  # acked well before the drive finished
        assert row["run_id"] is not None
        assert row["attempts"] == 1
    finally:
        result = await drive

    assert result.status == "done"
    runs = await stack["pool"].fetch(
        "SELECT run_id FROM workflow_runs WHERE trigger_json::jsonb->>'mr_id' = '99'"
    )
    assert len(runs) == 1


async def test_redelivery_with_run_id_adopts_without_duplicating(
    stack: dict[str, Any],
) -> None:
    """If an already-acked event somehow comes back for redelivery (its
    ``run_id`` is still set — nack itself refuses to reopen a 'done'
    row, so this simulates whatever else might), dispatch_event must
    adopt the existing run rather than create a second one."""
    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        body = {"action": "opened", "pull_request": {"number": 5},
                "repository": {"full_name": "acme/web"}}
        raw, headers = _signed(body, "delivery-redeliver")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200

    queue = PostgresWorkQueue(stack["pool"])
    events = await queue.claim(owner="w1", limit=1, lease=timedelta(seconds=60))
    assert len(events) == 1
    first = await dispatch_event(
        events[0],
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        queue=queue,
        owner="w1",
    )
    assert first.status == "done"

    # Simulate redelivery of the already-acked, run_id-bearing row (the
    # module docstring's "something reopened it" case) rather than
    # going through nack, which refuses this on purpose.
    await stack["pool"].execute(
        "UPDATE queue_events SET status = 'ready', visible_at = now()"
        " WHERE event_id LIKE 'delivery-redeliver%'"
    )
    redelivered = await queue.claim(owner="w2", limit=1, lease=timedelta(seconds=60))
    assert len(redelivered) == 1
    assert redelivered[0].run_id == first.run_id

    second = await dispatch_event(
        redelivered[0],
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        queue=queue,
        owner="w2",
    )
    # Adopted the existing (terminal) run — no new run_id, no drive.
    assert second.run_id == first.run_id

    runs = await stack["pool"].fetch(
        "SELECT run_id FROM workflow_runs WHERE trigger_json::jsonb->>'mr_id' = '5'"
    )
    assert len(runs) == 1
    execs = await app.state.base_store.scoped("acme").list_executions(first.run_id)
    assert [(e.node_id, e.status) for e in execs] == [("check", "ok")]


SECRET_WF_YAML = """\
workflow: secret_bind_e2e
nodes:
  - id: probe
    type: action
    action: test.probe
    with:
      tok: ${secret:extra.token}
edges:
  - from: probe
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""

FAKE_SECRET = "fake-x-secret-0123456789"


async def test_bind_time_secret_resolution_audits_with_the_run_id(
    stack: dict[str, Any],
) -> None:
    """H5, end to end against real Postgres: dispatch.py creates the run
    BEFORE building the tenant runtime (reordered so a real run id can
    be threaded through) and the engine's injected resolver audits its
    resolve with THAT run's id — not the worker/tenant-config accessor
    used for provider credentials elsewhere in the same runtime build.
    """
    app = stack["app"]
    await app.state.cred_store.set(
        "acme", "extra.token", FAKE_SECRET, accessor="test"
    )

    seen: list[dict[str, Any]] = []
    registry = ActionRegistry()

    async def probe(ctx: Any, args: dict[str, Any]) -> dict[str, Any]:
        # Records what it saw for the test's own assertions, but its
        # ACTUAL node output deliberately does NOT echo the secret back
        # — proving the resolved value only reaches the action's `args`,
        # never anything the engine journals/persists on its own.
        seen.append(args)
        return {"received": bool(args.get("tok"))}

    registry.register("test.probe", probe, idempotent=True)

    scoped = app.state.base_store.scoped("acme")
    doc = load_workflow_doc(yaml.safe_load(SECRET_WF_YAML))
    run_id = await create_leased_run(
        scoped,
        doc,
        {},
        start_parked=True,
        lease_owner="w-test",
        lease_expires_at=datetime.now(UTC) + timedelta(seconds=60),
    )

    runtime = await build_tenant_runtime(
        "acme",
        base_store=app.state.base_store,
        cred_store=app.state.cred_store,
        accessor="worker:w-test",
        run_id=run_id,
        registry=registry,
    )
    try:
        handle = await runtime.engine.resume(run_id)
    finally:
        await runtime.aclose()

    assert handle.status == "done"
    assert seen == [{"tok": FAKE_SECRET}]

    # doc_json (the run's own snapshot) keeps the LITERAL reference —
    # never the resolved value.
    row = await stack["pool"].fetchrow(
        "SELECT doc_json FROM workflow_runs WHERE run_id = $1", run_id
    )
    assert FAKE_SECRET not in row["doc_json"]
    assert "${secret:extra.token}" in row["doc_json"]

    # the node's own recorded outputs/journal never carry the value —
    # only the action_journal's result and node_executions' outputs,
    # neither of which the resolved secret ever reaches (only `args`,
    # in-memory, does).
    exec_row = await stack["pool"].fetchrow(
        "SELECT outputs_json FROM node_executions"
        " WHERE run_id = $1 AND node_id = 'probe'",
        run_id,
    )
    assert exec_row is not None
    assert FAKE_SECRET not in (exec_row["outputs_json"] or "")
    journal_row = await stack["pool"].fetchrow(
        "SELECT result_json FROM action_journal WHERE run_id = $1", run_id
    )
    assert journal_row is not None
    assert FAKE_SECRET not in (journal_row["result_json"] or "")

    # the resolve is audited against THIS run id specifically — distinct
    # from the "worker:<owner>" accessor used for provider/LLM config
    # resolves in the very same tenant-runtime build.
    audit = await stack["pool"].fetch(
        "SELECT accessor, found, run_id FROM credential_access_audit"
        " WHERE tenant_id = 'acme' AND key = 'extra.token' AND event = 'resolve'"
    )
    assert any(
        r["accessor"] == f"run:{run_id}" and r["found"] and r["run_id"] == run_id
        for r in audit
    )
