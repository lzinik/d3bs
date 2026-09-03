"""Managed-inference billing v1: period math, the ledger, quota state,
pricing, /api/billing, and the admission-control enforcement points."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from d3bs.hosted.billing import (
    QUOTA_REASON_PREFIX,
    BillingService,
    next_reset,
    period_start,
    price,
)
from d3bs.hosted.tenants import create_tenant

from .conftest import _auth, _client
from .test_usage_pg import _seed

pytestmark = pytest.mark.requires_postgres


def test_period_math_month_boundaries() -> None:
    mid = datetime(2026, 8, 27, 13, 45, tzinfo=UTC)
    assert period_start(mid) == datetime(2026, 8, 1, tzinfo=UTC)
    assert next_reset(mid) == datetime(2026, 9, 1, tzinfo=UTC)
    dec = datetime(2026, 12, 31, 23, 59, tzinfo=UTC)
    assert next_reset(dec) == datetime(2027, 1, 1, tzinfo=UTC)


def test_price_env_layer(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("D3BS_BILLING_PRICE_INPUT_PER_MTOK", raising=False)
    monkeypatch.delenv("D3BS_BILLING_PRICE_OUTPUT_PER_MTOK", raising=False)
    assert price(1_000_000, 1_000_000) is None
    monkeypatch.setenv("D3BS_BILLING_PRICE_INPUT_PER_MTOK", "3")
    monkeypatch.setenv("D3BS_BILLING_PRICE_OUTPUT_PER_MTOK", "15")
    monkeypatch.setenv("D3BS_BILLING_CURRENCY", "EUR")
    out = price(2_000_000, 500_000)
    assert out == {
        "amount": "13.50",  # 2 * 3 + 0.5 * 15
        "currency": "EUR",
        "input_per_mtok": "3",
        "output_per_mtok": "15",
    }


async def test_ledger_and_quota_state(pg_store) -> None:  # type: ignore[no-untyped-def]
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")
    billing = BillingService(pool)

    # runs half: one managed (60/30), one BYO (100/50) — BYO must not bill
    await _seed(pg_store, "acme", "a1", 100)
    await _seed(pg_store, "acme", "a2", 60)
    await pg_store.mark_llm_managed("a2")
    # events half: managed builder + managed embed + a BYO builder call
    await billing.record_event(
        "acme", source="builder", purpose="chat",
        llm_managed=True, input_tokens=40, output_tokens=10,
    )
    await billing.record_event(
        "acme", source="embeddings", purpose="put",
        llm_managed=True, input_tokens=7, output_tokens=0,
    )
    await billing.record_event(
        "acme", source="builder", purpose="plan",
        llm_managed=False, input_tokens=999, output_tokens=999,
    )

    state = await billing.quota_state("acme")
    used = state["used"]
    assert used["runs"] == {"input_tokens": 60, "output_tokens": 30}
    assert used["builder"] == {"input_tokens": 40, "output_tokens": 10}
    assert used["embeddings"] == {"input_tokens": 7, "output_tokens": 0}
    assert used["total_tokens"] == 60 + 30 + 40 + 10 + 7
    assert state["quota"] is None and state["remaining"] is None
    assert state["exhausted"] is False

    # quota gates on the total; isolation: globex sees nothing
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 100 WHERE tenant_id = 'acme'"
    )
    state = await billing.quota_state("acme")
    assert state["exhausted"] is True and state["remaining"] == 0
    assert await billing.quota_error_if_exhausted("acme") is not None
    globex = await billing.quota_state("globex")
    assert globex["used"]["total_tokens"] == 0
    assert await billing.quota_error_if_exhausted("globex") is None


async def test_admission_helper_byo_short_circuits(
    serve_app, two_tenants, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    """managed_admission_error: platform env + no creds + quota 0 →
    detail; BYO creds → None even when exhausted."""
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    pool = await serve_app.state.base_store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    billing = serve_app.state.billing
    cred_store = serve_app.state.cred_store
    detail = await billing.managed_admission_error(cred_store, "acme")
    assert detail is not None and QUOTA_REASON_PREFIX in detail
    await cred_store.set("acme", "llm.base_url", "http://byo.example/v1", accessor="test")
    assert await billing.managed_admission_error(cred_store, "acme") is None


async def test_trigger_402_when_exhausted(
    serve_app, two_tenants, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    pool = await serve_app.state.base_store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    yaml = (
        "workflow: wf\n"
        "trigger: {type: manual, inputs: {}}\n"
        "limits: {max_node_executions: 5, max_duration: 1h, max_llm_calls: 2}\n"
        "nodes:\n  - {id: a, type: action, action: context.search,"
        " with: {query: hi}}\n"
        "edges:\n  - {from: a, to: done}\n"
    )
    async with _client(serve_app) as client:
        for headers in (acme, globex):
            resp = await client.put(
                "/api/workflows/wf", headers=headers, json={"yaml": yaml}
            )
            assert resp.status_code == 200, resp.text
        resp = await client.post("/api/workflows/wf/trigger", headers=acme, json={})
        assert resp.status_code == 402
        assert QUOTA_REASON_PREFIX in resp.json()["detail"]
        # unlimited tenant admits fine
        resp = await client.post("/api/workflows/wf/trigger", headers=globex, json={})
        assert resp.status_code == 202


async def test_builder_402_before_llm(
    serve_app, two_tenants, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    """Quota is checked BEFORE any LLM call: with a dead platform
    endpoint the exhausted tenant gets 402, not 502."""
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    pool = await serve_app.state.base_store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    acme = _auth(two_tenants["acme"])
    async with _client(serve_app) as client:
        resp = await client.post(
            "/api/builder/plan", headers=acme, json={"description": "watch a PR"}
        )
        assert resp.status_code == 402
        assert QUOTA_REASON_PREFIX in resp.json()["detail"]


async def test_billing_endpoint_shape(
    serve_app, two_tenants, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    monkeypatch.setenv("D3BS_BILLING_PRICE_INPUT_PER_MTOK", "3")
    monkeypatch.setenv("D3BS_BILLING_PRICE_OUTPUT_PER_MTOK", "15")
    pool = await serve_app.state.base_store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 1000 WHERE tenant_id = 'acme'"
    )
    billing = serve_app.state.billing
    await billing.record_event(
        "acme", source="builder", purpose="generate",
        llm_managed=True, input_tokens=100, output_tokens=20,
    )
    acme = _auth(two_tenants["acme"])
    async with _client(serve_app) as client:
        body = (await client.get("/api/billing", headers=acme)).json()
    assert body["quota"] == 1000 and body["exhausted"] is False
    assert body["remaining"] == 1000 - 120
    assert body["used"]["builder"] == {"input_tokens": 100, "output_tokens": 20}
    assert body["price"]["amount"] == "0.00"  # 120 tokens rounds to nothing
    assert body["next_reset"] > body["period_start"]


async def test_embedder_suppressed_when_exhausted(
    serve_app, two_tenants, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    """Platform-managed embeds skip softly over quota: PUT still works,
    embedded: false."""
    monkeypatch.setenv("D3BS_PLATFORM_EMBED_BASE_URL", "http://127.0.0.1:9/v1")
    monkeypatch.setenv("D3BS_PLATFORM_EMBED_MODEL", "fake-embed")
    pool = await serve_app.state.base_store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    acme = _auth(two_tenants["acme"])
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/context/doc1",
            headers=acme,
            json={"title": "t", "body": "b"},
        )
        assert resp.json() == {"doc_id": "doc1", "created": True, "embedded": False}


async def test_dispatch_parks_managed_run_over_quota(
    pg_store, monkeypatch  # type: ignore[no-untyped-def]
) -> None:
    """Webhook-dispatched managed runs park until the period resets
    instead of driving (mirrors test_dispatch_pg's direct-dispatch
    pattern)."""
    from cryptography.fernet import Fernet

    from d3bs.hosted.dispatch import dispatch_event
    from d3bs.hosted.queue import PostgresWorkQueue
    from d3bs.hosted.secrets import PostgresCredentialStore

    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    cred_store = PostgresCredentialStore(pool, Fernet.generate_key().decode())
    scoped = pg_store.scoped("acme")
    yaml = (
        "workflow: hooked\n"
        "trigger:\n  type: webhook\n  provider: github\n"
        "  events: [push]\n  inputs: {}\n  map: {}\n"
        "limits: {max_node_executions: 5, max_duration: 1h, max_llm_calls: 2}\n"
        "nodes:\n  - {id: a, type: action, action: context.search,"
        " with: {query: hi}}\n"
        "edges:\n  - {from: a, to: done}\n"
    )
    await scoped.put_workflow("hooked", yaml)
    from datetime import timedelta

    from d3bs.hosted.queue import QueueEvent

    queue = PostgresWorkQueue(pool)
    await queue.put(
        QueueEvent(
            tenant_id="acme",
            event_id="d1",
            payload={"workflow_name": "hooked", "body": {}},
        )
    )
    [event] = await queue.claim(owner="w1", limit=1, lease=timedelta(seconds=60))
    result = await dispatch_event(
        event, base_store=pg_store, cred_store=cred_store, queue=queue, owner="w1"
    )
    assert result.status == "parked"
    run = await scoped.get_run(result.run_id)
    assert run is not None and run.status == "parked"
    assert (run.status_reason or "").startswith(QUOTA_REASON_PREFIX)
    assert run.wake_at is not None
    assert run.wake_at == next_reset(datetime.now(UTC))
