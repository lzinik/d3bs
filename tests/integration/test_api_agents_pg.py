"""Serve-mode /api/agents: per-tenant isolation over Postgres (B2)."""

from __future__ import annotations

from typing import Any

import pytest

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres

PUT_BODY = {
    "description": "acme's analyst",
    "prompt_template": "Acme-only view of {{ check }}.",
    "model": None,
    "tools": [],
    "max_iterations": 3,
    "timeout_seconds": 60,
}


async def test_agents_tenant_isolation(serve_app: Any, two_tenants: dict[str, str]) -> None:
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    async with _client(serve_app) as client:
        # acme customizes a builtin; globex must keep seeing the builtin
        resp = await client.put(
            "/api/agents/ci_failure_analyst", headers=acme, json=PUT_BODY
        )
        assert resp.status_code == 200
        assert resp.json()["source"] == "stored"

        got_acme = (
            await client.get("/api/agents/ci_failure_analyst", headers=acme)
        ).json()
        got_globex = (
            await client.get("/api/agents/ci_failure_analyst", headers=globex)
        ).json()
        assert got_acme["source"] == "stored" and got_acme["parameters"] == ["check"]
        assert got_globex["source"] == "builtin"

        # a purely custom agent is invisible across the fence
        resp = await client.put(
            "/api/agents/acme_only",
            headers=acme,
            json=dict(PUT_BODY, description="private"),
        )
        assert resp.status_code == 200
        assert (
            await client.get("/api/agents/acme_only", headers=globex)
        ).status_code == 404
        globex_names = {
            a["name"]
            for a in (await client.get("/api/agents", headers=globex)).json()["agents"]
        }
        assert "acme_only" not in globex_names

        # globex cannot delete acme's shadow: for globex the name is a
        # pure builtin → 403, and acme's row survives
        resp = await client.delete("/api/agents/ci_failure_analyst", headers=globex)
        assert resp.status_code == 403
        still = (
            await client.get("/api/agents/ci_failure_analyst", headers=acme)
        ).json()
        assert still["source"] == "stored"

        # acme reverts; both tenants now see the builtin
        resp = await client.delete("/api/agents/ci_failure_analyst", headers=acme)
        assert resp.status_code == 204
        assert (
            await client.get("/api/agents/ci_failure_analyst", headers=acme)
        ).json()["source"] == "builtin"


async def test_actions_catalog_in_serve_mode(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    async with _client(serve_app) as client:
        body = (
            await client.get("/api/actions", headers=_auth(two_tenants["acme"]))
        ).json()
        names = {a["name"] for a in body["actions"]}
        assert "workspace.setup" in names  # builtin registry, no runtime object


async def test_stats_agents_tenant_scoped(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """The /api/stats agents count is the calling tenant's roster only
    (delta-asserted so residue from sibling tests cannot skew it)."""
    from d3bs.agents import BUILTIN_AGENTS

    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    async with _client(serve_app) as client:
        before_acme = (await client.get("/api/stats", headers=acme)).json()["agents"]
        before_globex = (await client.get("/api/stats", headers=globex)).json()["agents"]
        assert before_acme >= len(BUILTIN_AGENTS)  # builtins ground every roster

        resp = await client.put(
            "/api/agents/stats_counter_probe", headers=acme, json=PUT_BODY
        )
        assert resp.status_code == 200
        after_acme = (await client.get("/api/stats", headers=acme)).json()["agents"]
        after_globex = (await client.get("/api/stats", headers=globex)).json()["agents"]
    assert after_acme == before_acme + 1
    assert after_globex == before_globex  # invisible across the fence
