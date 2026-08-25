"""Serve-mode /api/context: CRUD, search, cross-tenant isolation."""

from __future__ import annotations

from typing import Any

import pytest

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres


async def test_context_crud_and_isolation(serve_app: Any, two_tenants: dict[str, str]) -> None:
    acme, globex = two_tenants["acme"], two_tenants["globex"]
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/context/runbook",
            headers=_auth(acme),
            json={"title": "Deploy", "body": "Roll the deployment then check CI."},
        )
        assert resp.status_code == 200 and resp.json()["created"] is True
        # upsert → created False
        resp = await client.put(
            "/api/context/runbook",
            headers=_auth(acme),
            json={"title": "Deploy", "body": "Roll the deployment carefully."},
        )
        assert resp.json()["created"] is False

        listing = (await client.get("/api/context", headers=_auth(acme))).json()
        assert listing["total"] == 1 and listing["documents"][0]["doc_id"] == "runbook"

        search = (await client.get(
            "/api/context/search?q=deployment", headers=_auth(acme)
        )).json()
        assert search["results"][0]["doc_id"] == "runbook"

        # globex sees none of acme's docs
        assert (await client.get("/api/context/runbook", headers=_auth(globex))).status_code == 404
        assert (await client.get("/api/context", headers=_auth(globex))).json()["total"] == 0
        assert (await client.get(
            "/api/context/search?q=deployment", headers=_auth(globex)
        )).json()["results"] == []

        # validation
        assert (await client.put(
            "/api/context/bad id!", headers=_auth(acme),
            json={"title": "t", "body": "b"},
        )).status_code == 422
        assert (await client.put(
            "/api/context/empty", headers=_auth(acme), json={"title": "", "body": "b"},
        )).status_code == 422

        assert (await client.delete("/api/context/runbook", headers=_auth(acme))).status_code == 204
        assert (await client.delete("/api/context/runbook", headers=_auth(acme))).status_code == 404
