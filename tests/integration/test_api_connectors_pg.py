"""Serve-mode connectors: the tenant-isolation regression suite.

Covers the two bugs this redesign fixes: GET /api/connectors 500ing on
runtime=None, and PUT/DELETE writing the host OS keyring instead of the
authenticated tenant's encrypted credential store.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres

SECRET = "fake-serve-connector-secret-0123456789"


@pytest.fixture(autouse=True)
def _keyring_tripwire(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Any OS-keyring write during serve-mode connector ops is the old
    misdirection bug — trip immediately."""
    calls: list[str] = []

    def boom(*args: object, **kwargs: object) -> None:
        calls.append("set")
        raise AssertionError("serve mode must never touch the OS keyring")

    monkeypatch.setattr("d3bs.core.credentials.keyring.set_password", boom)
    monkeypatch.setattr("d3bs.core.credentials.keyring.delete_password", boom)
    return calls


async def test_get_returns_200_in_serve_mode(serve_app: Any, two_tenants: dict[str, str]) -> None:
    """Regression: this endpoint 500'd on app.state.runtime being None."""
    async with _client(serve_app) as client:
        resp = await client.get("/api/connectors", headers=_auth(two_tenants["acme"]))
        assert resp.status_code == 200
        body = resp.json()
        assert body == {"mode": "serve", "restart_required": False, "configured": []}

        catalog = (await client.get(
            "/api/connectors/catalog", headers=_auth(two_tenants["acme"])
        )).json()
        ids = [e["id"] for e in catalog["connectors"]]
        assert "webhook.github" in ids and "github" in ids
        by_id = {e["id"]: e for e in catalog["connectors"]}
        assert by_id["github"]["available"] is True  # settable in serve
        assert {f["key"] for f in by_id["llm"]["fields"]} == {
            "provider", "model", "api_key", "base_url",
        }


async def test_writes_land_in_the_tenants_cred_store_only(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    acme, globex = two_tenants["acme"], two_tenants["globex"]
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/connectors/github", headers=_auth(acme), json={"values": {"token": SECRET}}
        )
        assert resp.status_code == 200, resp.text
        assert resp.json() == {"restart_required": False, "applies": "next_run"}

        resp = await client.put(
            "/api/connectors/webhook.github",
            headers=_auth(acme),
            json={"values": {"secret": SECRET}},
        )
        assert resp.status_code == 200

        # acme sees its rows; globex sees nothing
        a = (await client.get("/api/connectors", headers=_auth(acme))).json()
        g = (await client.get("/api/connectors", headers=_auth(globex))).json()
        by_id = {c["id"]: c for c in a["configured"]}
        assert by_id["github"]["details"] == {"keys": ["github.token"]}
        assert by_id["webhook.github"]["details"] == {"keys": ["webhook.github.secret"]}
        assert g["configured"] == []
        assert SECRET not in json.dumps(a)

        # the cred store itself agrees (and the tenant column is right)
        keys = await serve_app.state.cred_store.list_keys("acme")
        assert keys == ["github.token", "webhook.github.secret"]
        assert await serve_app.state.cred_store.list_keys("globex") == []

        # delete removes the prefix set
        resp = await client.delete("/api/connectors/github", headers=_auth(acme))
        assert resp.json() == {"restart_required": False, "removed": ["github.token"]}
        assert await serve_app.state.cred_store.list_keys("acme") == [
            "webhook.github.secret"
        ]


async def test_anthropic_refused_and_validation(
    serve_app: Any, two_tenants: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    acme = two_tenants["acme"]
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/connectors/llm",
            headers=_auth(acme),
            json={"values": {"provider": "anthropic", "api_key": SECRET}},
        )
        assert resp.status_code == 422 and "anthropic" in resp.json()["detail"]

        # H4: a bare tenant-supplied http://localhost base_url is now
        # rejected by the outbound URL policy at write time — it would
        # point the WORKER's outbound request at its own loopback, not
        # at the tenant's machine (exactly the SSRF this fix closes).
        resp = await client.put(
            "/api/connectors/llm",
            headers=_auth(acme),
            json={"values": {"base_url": "http://localhost:11434/v1",
                             "model": "qwen2.5:3b"}},
        )
        assert resp.status_code == 422, resp.text
        assert "llm.base_url" in resp.json()["detail"]

        # An operator who deliberately allowlists the host (a deployment
        # env var, never tenant-settable) can still make the keyless
        # Ollama case work — this is the supported path now.
        monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "localhost")
        resp = await client.put(
            "/api/connectors/llm",
            headers=_auth(acme),
            json={"values": {"base_url": "http://localhost:11434/v1",
                             "model": "qwen2.5:3b"}},
        )
        assert resp.status_code == 200, resp.text
        keys = await serve_app.state.cred_store.list_keys("acme")
        assert keys == ["llm.base_url", "llm.model"]


async def test_webhook_secret_unlocks_workflow_fail_secure(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """The connector write feeds the same key the workflow-save guard
    resolves — set through the new endpoint, then a webhook-bound doc
    saves."""
    acme = two_tenants["acme"]
    hook_yaml = """\
workflow: hooked
trigger:
  type: webhook
  provider: github
  map:
    mr_id: $payload.n
  inputs:
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: $trigger.mr_id
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""
    async with _client(serve_app) as client:
        # without the secret: registration fail-secure 422
        resp = await client.put(
            "/api/workflows/hooked", headers=_auth(acme), json={"yaml": hook_yaml}
        )
        assert resp.status_code == 422
        assert "webhook.github.secret" in json.dumps(resp.json())

        resp = await client.put(
            "/api/connectors/webhook.github",
            headers=_auth(acme),
            json={"values": {"secret": SECRET}},
        )
        assert resp.status_code == 200
        resp = await client.put(
            "/api/workflows/hooked", headers=_auth(acme), json={"yaml": hook_yaml}
        )
        assert resp.status_code == 200, resp.text
