"""End-to-end: signed webhook → queue → dispatch → engine-driven run.

The fuse the roadmap called "run executor + trigger layer": a delivery
enters through the per-tenant ingress, a claimed queue event builds the
tenant's per-run runtime (recording fakes; audited credential
resolves), and the engine drives the stored workflow to terminal.
"""

from __future__ import annotations

import asyncio
import contextlib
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
    # PR 3.3 / decision #4: trigger_map.resolve_map now always attaches
    # the raw delivery payload too, under "payload" — that's what makes
    # $trigger.payload.<path> resolve from conditions/params, not just
    # from values explicitly listed in trigger.map.
    assert run.trigger == {"repo_path": "acme/web", "mr_id": 42, "payload": body}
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
    # M6: the idempotency key is sha256(raw_body):{workflow_name}, not
    # the delivery-id header — this fresh scratch DB has exactly one
    # queued event, so match on tenant instead of the (now absent)
    # "delivery-poison" substring.
    status = await stack["pool"].fetchval(
        "SELECT status FROM queue_events WHERE tenant_id = 'acme'"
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
            # epoch=0: mirrors hosted/worker.py's on_run_started, which
            # fires before engine.resume() ever acquires this fresh run.
            await app.state.base_store.mark_llm_managed(run_id, epoch=0)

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
        # M6: the idempotency key is sha256(raw_body) — a byte-identical
        # replay of `body` (even under a fresh delivery header) now
        # correctly dedups instead of creating a second run, so this
        # second delivery needs its own distinct body.
        body2 = {**body, "pull_request": {"number": 8}}
        raw, headers = _signed(body2, "delivery-byo")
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

        # M6: event_id is sha256(raw_body):{workflow_name}, not the
        # delivery-id header — key on tenant_id instead (one row in
        # this fresh scratch DB).
        row = await stack["pool"].fetchrow(
            "SELECT status, run_id, attempts FROM queue_events"
            " WHERE tenant_id = 'acme'"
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
    # M6: event_id is sha256(raw_body):{workflow_name}, not the
    # delivery-id header — key on tenant_id instead (one row here).
    await stack["pool"].execute(
        "UPDATE queue_events SET status = 'ready', visible_at = now()"
        " WHERE tenant_id = 'acme'"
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


async def test_fresh_db_default_tenant_seeded_suspended(pg_dsn: str) -> None:
    """M7: a fresh hosted DB must not expose a usable 'default' webhook
    endpoint — the old seed was active with the fixed, public literal
    token 'default-local'."""
    from d3bs.hosted.pg import create_pool, init_pg

    pool = await create_pool(pg_dsn)
    try:
        await init_pg(pool)
        row = await pool.fetchrow(
            "SELECT status, webhook_token FROM tenants WHERE tenant_id = 'default'"
        )
    finally:
        await pool.close()
    assert row is not None
    assert row["status"] == "suspended"
    assert row["webhook_token"] != "default-local"
    assert len(row["webhook_token"]) >= 16


async def test_replay_with_different_delivery_header_dedups(
    stack: dict[str, Any]
) -> None:
    """M6: the idempotency key is sha256(raw_body), not the (unsigned)
    delivery-id header — a captured valid delivery replayed with a
    fresh header value must dedup, not create a second run."""
    app = stack["app"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        body = {"action": "opened", "pull_request": {"number": 17},
                "repository": {"full_name": "acme/web"}}
        raw, headers1 = _signed(body, "delivery-original")
        first = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers1
        )
        assert first.status_code == 200

        # Same body, "redelivered" with a DIFFERENT delivery id — the
        # kind of thing a provider does on its own retry, and exactly
        # what an attacker replaying a captured delivery would send.
        _, headers2 = _signed(body, "delivery-replayed")
        second = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers2
        )
        assert second.status_code == 409

    rows = await stack["pool"].fetch(
        "SELECT event_id FROM queue_events WHERE tenant_id = 'acme'"
    )
    assert len(rows) == 1


async def test_webhook_secret_audit_only_on_verified_success(
    stack: dict[str, Any]
) -> None:
    """M7: the signature-secret lookup itself must not write an audit
    row (hit or miss) — only a successfully-verified delivery does,
    exactly once, via ``audit_verified``."""
    app = stack["app"]
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        body = {"action": "opened", "pull_request": {"number": 3},
                "repository": {"full_name": "acme/web"}}
        raw, bad_headers = _signed(body, "delivery-bad")
        bad_headers["X-Hub-Signature-256"] = "sha256=" + "0" * 64
        bad = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=bad_headers
        )
        assert bad.status_code == 401

        good_raw, good_headers = _signed(body, "delivery-good")
        good = await client.post(
            f"/webhooks/github/{stack['webhook_token']}",
            content=good_raw,
            headers=good_headers,
        )
        assert good.status_code == 200

    # Two POSTs (one rejected, one verified) against this route must
    # leave exactly one audit row for it — from the successful one.
    audit = await stack["pool"].fetch(
        "SELECT found FROM credential_access_audit"
        " WHERE tenant_id = 'acme' AND key = 'webhook.github.secret'"
        " AND accessor = 'webhook'"
    )
    assert len(audit) == 1
    assert audit[0]["found"] is True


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


async def test_heartbeat_cancels_an_active_drive(
    stack: dict[str, Any], pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PR 2.3, hosted mode: a real ``HostedWorker`` claims and drives a
    webhook run whose node sleeps well past one heartbeat interval; a
    cancel request lands on the row (durably, via `request_cancel`)
    while it is in flight. The heartbeat loop's batch poll of
    `cancel_requested` for every run this worker still holds after
    renewing leases finds it and cancels the local drive task — same
    mechanism as an ordinary lease loss (`_cancel_active`) — and the
    engine's own `CancelledError` handler re-reads the flag to tell the
    two apart, writing a terminal `cancelled` status instead of leaving
    the row `running`.

    The run is proven to be genuinely IN-FLIGHT (past `acquire_run`'s
    CAS to 'running', not merely leased) before the cancel request is
    sent, by waiting for a `'started'` execution row on the slow node
    itself — a run is "born parked-and-leased" (Phase 0), so `owner_id
    IS NOT NULL` alone (the previous gate) is satisfied the instant the
    row is created, still inside `request_cancel`'s 'parked' ->
    immediate-cancel window; racing into THAT window is a legitimate,
    different outcome of the cancel contract (#64), reproduced in CI on
    PR #68's Postgres leg, where it wrote the terminal status with the
    REQUESTER's own reason instead of exercising the driver's
    cooperative-cancel path this test means to cover. Waiting for the
    'started' row closes that window deterministically."""

    async def _slow_fetch_mr_state(
        self: RecordingProviderClient, repo: Any, *, mr_id: str
    ) -> dict[str, Any]:
        await asyncio.sleep(5)
        return {"state": "merged", "has_conflicts": False, "approved": True,
                "behind_count": 0}

    monkeypatch.setattr(
        RecordingProviderClient, "fetch_mr_state", _slow_fetch_mr_state
    )

    app = stack["app"]
    pool = stack["pool"]
    auth = {"Authorization": f"Bearer {stack['token']}"}
    async with httpx.AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        resp = await client.put(
            "/api/workflows/pr_triage", headers=auth, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        body = {"action": "opened", "pull_request": {"number": 77},
                "repository": {"full_name": "acme/web"}}
        raw, headers = _signed(body, "delivery-cancel")
        resp = await client.post(
            f"/webhooks/github/{stack['webhook_token']}", content=raw, headers=headers
        )
        assert resp.status_code == 200

    from d3bs.hosted.store import PostgresWorkflowStore
    from d3bs.hosted.worker import HostedWorker

    worker = HostedWorker(
        pg_dsn, concurrency=2, tick_seconds=0.2,
        heartbeat_seconds=0.3, lease=timedelta(seconds=30),
    )
    worker_task = asyncio.create_task(worker.run_forever())
    cancel_store: Any = None
    try:
        async def _wait_run_id() -> str:
            while True:
                row = await pool.fetchrow(
                    "SELECT run_id FROM workflow_runs"
                    " WHERE trigger_json::jsonb->>'mr_id' = '77'"
                )
                if row is not None:
                    return str(row["run_id"])
                await asyncio.sleep(0.1)

        run_id = await asyncio.wait_for(_wait_run_id(), timeout=15)

        async def _wait_driving() -> None:
            # Deterministically proves the driver is past `acquire_run`'s
            # CAS to 'running' and genuinely executing the slow node —
            # not merely leased (see the docstring above on why
            # `owner_id IS NOT NULL` alone raced into `request_cancel`'s
            # 'parked' branch in CI).
            while True:
                row = await pool.fetchrow(
                    "SELECT 1 FROM node_executions"
                    " WHERE run_id = $1 AND node_id = 'check' AND status = 'started'",
                    run_id,
                )
                if row is not None:
                    return
                await asyncio.sleep(0.1)

        await asyncio.wait_for(_wait_driving(), timeout=15)
        execs_before = await pool.fetchval(
            "SELECT COUNT(*) FROM node_executions WHERE run_id = $1", run_id
        )

        cancel_store = PostgresWorkflowStore(pg_dsn)
        await cancel_store.init()
        new_status = await cancel_store.request_cancel(run_id, reason="cancelled:test")
        # The run is now provably 'running' (waited for above), so this
        # lands on `request_cancel`'s flag-only branch — but the exact
        # snapshot value is still not the contract; what the contract
        # promises is that the flag landed on a live run (`new_status is
        # not None`, i.e. the `UPDATE ... WHERE status IN
        # ('running','parked')` matched) and is durably set. WHO ends up
        # writing the terminal reason (requester vs. driver) depends on
        # exactly when the heartbeat's own cooperative poll fires
        # relative to this call returning — implementation timing, not
        # asserted here.
        assert new_status is not None
        flag = await pool.fetchval(
            "SELECT cancel_requested FROM workflow_runs WHERE run_id = $1", run_id
        )
        assert flag is True

        async def _wait_cancelled() -> str | None:
            while True:
                row = await pool.fetchrow(
                    "SELECT status, status_reason FROM workflow_runs WHERE run_id = $1",
                    run_id,
                )
                assert row is not None
                if row["status"] == "cancelled":
                    return row["status_reason"]
                await asyncio.sleep(0.2)

        reason = await asyncio.wait_for(_wait_cancelled(), timeout=20)
        # Contract: the run reaches terminal 'cancelled' with SOME
        # `cancelled:*` reason — not specifically 'cancelled:driver',
        # since which of the two legitimate cancel paths (#64: parked ->
        # immediate with the requester's reason, running -> cooperative
        # with the driver's) actually wins is implementation timing.
        assert reason is not None and reason.startswith("cancelled:")

        # No new node ever began after the cancel request landed — the
        # in-flight node was cut off, nothing else was scheduled in its
        # place.
        execs_after = await pool.fetchval(
            "SELECT COUNT(*) FROM node_executions WHERE run_id = $1", run_id
        )
        assert execs_after == execs_before

        row = await pool.fetchrow(
            "SELECT owner_id, lease_expires_at FROM workflow_runs WHERE run_id = $1",
            run_id,
        )
        assert row is not None
        assert row["owner_id"] is None  # release_run ran on the way out
        assert row["lease_expires_at"] is None
    finally:
        if cancel_store is not None:
            await cancel_store.close()
        worker.stop()
        worker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(worker_task, timeout=10)
