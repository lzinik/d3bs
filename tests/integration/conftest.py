"""Shared serve-mode fixtures for the hosted integration suite."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from cryptography.fernet import Fernet
from httpx import ASGITransport

from d3bs.api import create_app
from d3bs.hosted import tenants as hosted_tenants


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
