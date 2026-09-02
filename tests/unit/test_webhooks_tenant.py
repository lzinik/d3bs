"""Per-tenant webhook ingress: HTTP-level matrix with fakes."""

from __future__ import annotations

import hashlib
import hmac
import json
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from httpx import ASGITransport

from d3bs.api import webhooks_tenant
from d3bs.core.workflow.work_queue import QueueEvent

SECRET = "fake-webhook-secret-0123456789"


class FakeCredStore:
    def __init__(self, secrets: dict[tuple[str, str], str]) -> None:
        self._secrets = secrets
        self.resolves: list[tuple[str, str]] = []

    async def resolve(self, tenant_id: str, key: str, *, accessor: str,
                      run_id: str | None = None) -> str | None:
        self.resolves.append((tenant_id, key))
        return self._secrets.get((tenant_id, key))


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


class FakePool:
    """Answers the two queries the ingress makes: tenant lookup + bindings."""

    def __init__(self, tenants: dict[str, dict[str, Any]],
                 bindings: list[dict[str, Any]]) -> None:
        self._tenants = tenants
        self._bindings = bindings

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        assert "FROM tenants" in sql
        return self._tenants.get(args[0])

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        assert "FROM webhook_bindings" in sql
        return [
            b for b in self._bindings
            if b["_tenant"] == args[0] and b["_provider"] == args[1]
        ]


class FakeBaseStore:
    def __init__(self, pool: FakePool) -> None:
        self._p = pool

    async def _pool(self) -> FakePool:
        return self._p


@pytest.fixture
def app() -> FastAPI:
    app = FastAPI()
    app.include_router(webhooks_tenant.router)
    app.state.mode = "serve"
    pool = FakePool(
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
        ],
    )
    app.state.base_store = FakeBaseStore(pool)
    app.state.cred_store = FakeCredStore({("acme", "webhook.github.secret"): SECRET})
    app.state.queue = FakeQueue()
    return app


def _signed(body: dict[str, Any], secret: str = SECRET) -> tuple[bytes, dict[str, str]]:
    raw = json.dumps(body).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return raw, {
        "X-Hub-Signature-256": f"sha256={sig}",
        "X-GitHub-Event": "pull_request",
        "X-GitHub-Delivery": "d-1",
        "Content-Type": "application/json",
    }


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


BODY = {"action": "opened", "pull_request": {"number": 7}}


async def test_happy_path_enqueues_per_binding(app: FastAPI) -> None:
    raw, headers = _signed(BODY)
    async with _client(app) as client:
        resp = await client.post(
            "/webhooks/github/wt-acme", content=raw, headers=headers
        )
    assert resp.status_code == 200, resp.text
    assert sorted(resp.json()["workflows"]) == ["audit_all", "pr_triage"]
    queue: FakeQueue = app.state.queue
    assert {e.event_id for e in queue.events} == {"d-1:pr_triage", "d-1:audit_all"}
    assert all(e.tenant_id == "acme" for e in queue.events)
    assert queue.events[0].payload["body"] == BODY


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
    # the secret WAS looked up (audited), the signature never checked
    assert ("acme", "webhook.github.secret") in cred.resolves
