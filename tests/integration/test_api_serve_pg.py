"""create_app(mode='serve') against a real Postgres: tenant auth,
cross-tenant isolation via scoped stores, env policy, trigger/resume
intent rows."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from httpx import ASGITransport

from d3bs.api import create_app
from d3bs.hosted import tenants as hosted_tenants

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


@pytest.fixture
async def serve_app(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    app = create_app(mode="serve", db_url=pg_dsn)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def two_tenants(serve_app: Any) -> dict[str, str]:
    pool = await serve_app.state.base_store._pool()
    _, acme_key = await hosted_tenants.create_tenant(pool, "acme", "Acme Corp")
    _, globex_key = await hosted_tenants.create_tenant(pool, "globex", "Globex")
    return {"acme": acme_key.token, "globex": globex_key.token}


def _client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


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
