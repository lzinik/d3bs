"""Per-tenant webhook ingress: HTTP-level matrix with fakes."""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from httpx import ASGITransport

from d3bs.api import webhooks_tenant
from d3bs.core import telemetry
from d3bs.core.workflow.store_protocol import TenantLookup, WebhookBinding
from d3bs.core.workflow.work_queue import QueueEvent

SECRET = "fake-webhook-secret-0123456789"


@pytest.fixture(autouse=True)
def _clean_telemetry() -> Iterator[None]:
    telemetry.reset_for_test()
    yield
    telemetry.reset_for_test()


class _FakeMetricsBackend:
    def __init__(self) -> None:
        self.counters: list[tuple[str, float, dict[str, str]]] = []

    def counter_add(self, name: str, amount: float, labels: dict[str, str]) -> None:
        self.counters.append((name, amount, dict(labels)))

    def histogram_record(self, *a: Any, **k: Any) -> None:
        pass

    def gauge_set(self, *a: Any, **k: Any) -> None:
        pass

    def render(self) -> tuple[bytes, str]:
        return b"", "text/plain"


@pytest.fixture
def metrics() -> _FakeMetricsBackend:
    fake = _FakeMetricsBackend()
    telemetry.set_test_metrics_backend(fake)
    return fake


class FakeCredStore:
    def __init__(self, secrets: dict[tuple[str, str], str]) -> None:
        self._secrets = secrets
        self.resolves: list[tuple[str, str]] = []
        #: (tenant_id, key, accessor) — only ``audit_verified`` calls
        #: land here; ``resolve(..., audit=False)`` never does (M7).
        self.audited: list[tuple[str, str, str]] = []

    async def resolve(self, tenant_id: str, key: str, *, accessor: str,
                      run_id: str | None = None, audit: bool = True) -> str | None:
        self.resolves.append((tenant_id, key))
        return self._secrets.get((tenant_id, key))

    async def audit_verified(self, tenant_id: str, key: str, *, accessor: str,
                             run_id: str | None = None) -> None:
        self.audited.append((tenant_id, key, accessor))


class FakeQueue:
    def __init__(self) -> None:
        self.events: list[QueueEvent] = []
        self.seen: set[tuple[str, str]] = set()

    async def put(self, event: QueueEvent) -> bool:
        key = (event.tenant_id, event.event_id)
        if key in self.seen:
            return False
        self.seen.add(key)
        self.events.append(event)
        return True


class FakeDirectory:
    """Answers the two lookups the ingress makes through the
    TenantDirectory/ClaimableStore Protocols (PR 3.5): tenant-by-
    webhook-token + webhook bindings for a (tenant, provider) pair."""

    def __init__(self, tenants: dict[str, dict[str, Any]],
                 bindings: list[dict[str, Any]]) -> None:
        self._tenants = tenants
        self._bindings = bindings

    async def get_tenant_by_webhook_token(self, token: str) -> TenantLookup | None:
        row = self._tenants.get(token)
        if row is None:
            return None
        return TenantLookup(tenant_id=row["tenant_id"], status=row["status"])

    async def list_webhook_bindings(
        self, tenant_id: str, provider: str
    ) -> list[WebhookBinding]:
        return [
            WebhookBinding(
                workflow_name=b["workflow_name"], events=json.loads(b["events_json"])
            )
            for b in self._bindings
            if b["_tenant"] == tenant_id and b["_provider"] == provider
        ]


@pytest.fixture
def app() -> FastAPI:
    app = FastAPI()
    app.include_router(webhooks_tenant.router)
    app.state.mode = "serve"
    directory = FakeDirectory(
        tenants={
            "wt-acme": {"tenant_id": "acme", "status": "active"},
            "wt-frozen": {"tenant_id": "frozen", "status": "suspended"},
        },
        bindings=[
            {"_tenant": "acme", "_provider": "github",
             "workflow_name": "pr_triage",
             "events_json": json.dumps(["pull_request.opened"])},
            {"_tenant": "acme", "_provider": "github",
             "workflow_name": "audit_all", "events_json": "[]"},
            {"_tenant": "acme", "_provider": "jira",
             "workflow_name": "jira_flow", "events_json": "[]"},
        ],
    )
    app.state.base_store = directory
    app.state.tenant_directory = directory
    app.state.cred_store = FakeCredStore({
        ("acme", "webhook.github.secret"): SECRET,
        ("acme", "webhook.jira.secret"): SECRET,
    })
    app.state.queue = FakeQueue()
    return app


def _signed(body: dict[str, Any], secret: str = SECRET,
            delivery: str = "d-1") -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-GitHub-Event": "pull_request",
        "X-GitHub-Delivery": delivery,
        "Content-Type": "application/json",
    }


def _signed_jira(body: dict[str, Any], secret: str = SECRET) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-Atlassian-Webhook-Identifier": "jira-uuid-1",
        "Content-Type": "application/json",
    }


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


BODY = {"action": "opened", "pull_request": {"number": 7}}


def _body_hash(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


async def test_happy_path_enqueues_per_binding(app: FastAPI) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 200, resp.text
    assert sorted(resp.json()["workflows"]) == ["audit_all", "pr_triage"]
    queue: FakeQueue = app.state.queue
    # M6: the idempotency key is sha256(raw_body):{workflow}, not the
    # (unsigned) delivery-id header.
    h = _body_hash(raw)
    assert {e.event_id for e in queue.events} == {f"{h}:pr_triage", f"{h}:audit_all"}
    assert all(e.tenant_id == "acme" for e in queue.events)
    assert queue.events[0].payload["body"] == BODY
    # the delivery header survives as advisory metadata only
    assert queue.events[0].payload["delivery_id"] == "d-1"


async def test_duplicate_delivery_409(app: FastAPI) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        assert (
            await client.post("/webhooks/github/wt-acme", content=raw, headers=headers)
        ).status_code == 200
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 409


async def test_replay_with_different_delivery_header_still_dedups(app: FastAPI) -> None:
    """M6: a captured valid delivery replayed with a fresh
    X-GitHub-Delivery value must still dedup — the header is no longer
    part of the idempotency key."""
    raw, headers1 = _signed(BODY, delivery="d-original")
    _, headers2 = _signed(BODY, delivery="d-replayed")
    async with _client(app) as client:
        first = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers1
        )
        assert first.status_code == 200
        second = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers2
        )
    assert second.status_code == 409
    queue: FakeQueue = app.state.queue
    assert len(queue.events) == 2  # one per matched workflow, not per POST


async def test_event_filter_no_binding(app: FastAPI) -> None:
    body = {"action": "closed", "pull_request": {"number": 7}}
    raw, headers = _signed(body)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    # audit_all has no filter and still matches; drop it to test pure filtering
    assert resp.status_code == 200
    assert resp.json()["workflows"] == ["audit_all"]


async def test_bad_token_and_suspended_404(app: FastAPI) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        assert (
            await client.post("/webhooks/github/wt-ghost", content=raw, headers=headers)
        ).status_code == 404
        assert (
            await client.post("/webhooks/github/wt-frozen", content=raw, headers=headers)
        ).status_code == 404
        assert (
            await client.post("/webhooks/nope/wt-acme", content=raw, headers=headers)
        ).status_code == 404


async def test_wrong_signature_401(app: FastAPI) -> None:
    raw, headers = _signed(BODY, secret="the-wrong-secret-0123456789")  # gitleaks:allow
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 401


async def test_missing_secret_401_without_hmac(app: FastAPI) -> None:
    """Fail-secure: no stored secret → 401 BEFORE any HMAC computation
    (an empty secret must never silently verify)."""
    cred: FakeCredStore = app.state.cred_store
    cred._secrets.clear()
    raw, headers = _signed(BODY, secret="")
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 401
    assert "no webhook secret" in resp.json()["detail"]
    # the secret WAS looked up, but never audited (M7 — a miss on an
    # unauthenticated route writes nothing to credential_access_audit)
    assert ("acme", "webhook.github.secret") in cred.resolves
    assert cred.audited == []


async def test_audit_row_only_on_verified_success(app: FastAPI) -> None:
    """M7: the signature-secret resolve itself is unaudited; exactly
    one audit row is written, and only once verification succeeds."""
    cred: FakeCredStore = app.state.cred_store

    bad_raw, bad_headers = _signed(BODY, secret="wrong-secret-0123456789")  # gitleaks:allow
    async with _client(app) as client:
        bad = await client.post(
            "/webhooks/github/wt-acme", content=bad_raw, headers=bad_headers
        )
    assert bad.status_code == 401
    assert cred.audited == []

    good_raw, good_headers = _signed(BODY)
    async with _client(app) as client:
        good = await client.post(
            "/webhooks/github/wt-acme", content=good_raw, headers=good_headers
        )
    assert good.status_code == 200
    assert cred.audited == [("acme", "webhook.github.secret", "webhook")]


async def test_rate_limit_trips_after_repeated_failures(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("D3BS_WEBHOOK_RATE_LIMIT", "3")
    raw, headers = _signed(BODY, secret="wrong-secret-0123456789")  # gitleaks:allow
    async with _client(app) as client:
        statuses = [
            (await client.post(
                "/webhooks/github/wt-acme", content=raw, headers=headers
            )).status_code
            for _ in range(4)
        ]
    assert statuses == [401, 401, 401, 429]


async def test_rate_limit_clears_on_success(
    app: FastAPI, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("D3BS_WEBHOOK_RATE_LIMIT", "2")
    bad_raw, bad_headers = _signed(BODY, secret="wrong-secret-0123456789")  # gitleaks:allow
    good_raw, good_headers = _signed(BODY, delivery="d-clears")
    async with _client(app) as client:
        assert (await client.post(
            "/webhooks/github/wt-acme", content=bad_raw, headers=bad_headers
        )).status_code == 401
        # a success in between resets the failure counter
        assert (await client.post(
            "/webhooks/github/wt-acme", content=good_raw, headers=good_headers
        )).status_code == 200
        assert (await client.post(
            "/webhooks/github/wt-acme", content=bad_raw, headers=bad_headers
        )).status_code == 401
    # only 1 consecutive failure since the reset — must not be limited yet


async def test_jira_stale_timestamp_rejected(app: FastAPI) -> None:
    body = {
        "webhookEvent": "jira:issue_updated",
        "timestamp": int((time.time() - 1000) * 1000),  # ~16min old > 300s default
        "issue": {"key": "X-1", "fields": {"labels": []}},
    }
    raw, headers = _signed_jira(body)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/jira/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 400
    assert "stale" in resp.json()["detail"]


async def test_jira_fresh_timestamp_accepted(app: FastAPI) -> None:
    body = {
        "webhookEvent": "jira:issue_updated",
        "timestamp": int(time.time() * 1000),
        "issue": {"key": "X-1", "fields": {"labels": []}},
    }
    raw, headers = _signed_jira(body)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/jira/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 200
    assert resp.json()["workflows"] == ["jira_flow"]


async def test_jira_missing_timestamp_not_rejected(app: FastAPI) -> None:
    """No `timestamp` field at all (some Jira event shapes omit it) —
    nothing to check against, so it must pass through."""
    body = {"webhookEvent": "jira:issue_updated", "issue": {"key": "X-2", "fields": {"labels": []}}}
    raw, headers = _signed_jira(body)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/jira/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 200


# ---------------------------------------------------------------------------
#  d3bs_webhook_deliveries_total metric
# ---------------------------------------------------------------------------


def _deliveries(metrics: _FakeMetricsBackend) -> list[tuple[str, float, dict[str, str]]]:
    return [c for c in metrics.counters if c[0] == "d3bs_webhook_deliveries_total"]


async def test_metric_queued_on_success(
    app: FastAPI, metrics: _FakeMetricsBackend
) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 200, resp.text
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "github", "outcome": "queued"},
    ) in metrics.counters
    assert len(_deliveries(metrics)) == 1


async def test_metric_bad_signature(
    app: FastAPI, metrics: _FakeMetricsBackend
) -> None:
    raw, headers = _signed(BODY, secret="the-wrong-secret-0123456789")  # gitleaks:allow
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 401
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "github", "outcome": "bad_signature"},
    ) in metrics.counters
    assert len(_deliveries(metrics)) == 1


async def test_metric_unknown_provider_uses_bounded_label(
    app: FastAPI, metrics: _FakeMetricsBackend
) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/nope/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 404
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "unknown", "outcome": "unknown_provider"},
    ) in metrics.counters
    assert all(c[2].get("provider") != "nope" for c in _deliveries(metrics))
    assert len(_deliveries(metrics)) == 1


async def test_metric_duplicate(
    app: FastAPI, metrics: _FakeMetricsBackend
) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        first = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
        second = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert first.status_code == 200
    assert second.status_code == 409
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "github", "outcome": "queued"},
    ) in metrics.counters
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "github", "outcome": "duplicate"},
    ) in metrics.counters
    assert len(_deliveries(metrics)) == 2


async def test_metric_jira_stale(
    app: FastAPI, metrics: _FakeMetricsBackend
) -> None:
    body = {
        "webhookEvent": "jira:issue_updated",
        "timestamp": int((time.time() - 1000) * 1000),  # ~16min old > 300s default
        "issue": {"key": "X-1", "fields": {"labels": []}},
    }
    raw, headers = _signed_jira(body)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/jira/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 400
    assert (
        "d3bs_webhook_deliveries_total", 1,
        {"provider": "jira", "outcome": "stale"},
    ) in metrics.counters
    assert len(_deliveries(metrics)) == 1
