"""Web API auth: token bootstrap + bearer enforcement."""

from __future__ import annotations

import stat
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from httpx import ASGITransport

from d3bs.api import create_app
from d3bs.api.auth import (
    Principal,
    _cache_key,
    invalidate_principal_cache,
    load_or_create_token,
    token_path,
)
from d3bs.core.config import DevflowConfig
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.workflow_runtime import build_runtime

from .test_workflow_engine import ScriptedRunner

TOKEN = "test-token-abc"


@pytest.fixture(autouse=True)
def _state_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("D3BS_STATE_DIR", str(tmp_path / "state"))


def make_runtime_builder(tmp_path: Path, *, registry: ActionRegistry | None = None,
                         runner: Any | None = None) -> Any:
    def _build() -> Any:
        return build_runtime(
            DevflowConfig(),
            db_path=tmp_path / "wf.db",
            providers={},
            stage_runner=runner or ScriptedRunner(),
            sandbox_factory=lambda: MagicMock(),
            registry=registry or ActionRegistry(),
        )

    return _build


def make_client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


def test_token_created_0600_and_stable() -> None:
    first = load_or_create_token()
    assert len(first) > 30
    mode = stat.S_IMODE(token_path().stat().st_mode)
    assert mode == 0o600
    assert load_or_create_token() == first


async def test_bearer_enforced(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # health is open
        resp = await client.get("/api/health")
        assert resp.status_code == 200
        assert resp.json()["scheduler"] == "running"
        # everything else requires the exact token
        assert (await client.get("/api/runs")).status_code == 401
        assert (
            await client.get("/api/runs", headers={"Authorization": "Bearer nope"})
        ).status_code == 401
        assert (
            await client.get("/api/runs", headers={"Authorization": f"Basic {TOKEN}"})
        ).status_code == 401
        ok = await client.get(
            "/api/me", headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert ok.status_code == 200
        assert ok.json() == {
            "ok": True,
            "tenant": {"id": "default", "name": "default"},
        }


async def test_token_falls_back_to_state_file(tmp_path: Path) -> None:
    # No explicit token → the app loads/creates the state-dir token.
    app = create_app(runtime_builder=make_runtime_builder(tmp_path))
    async with app.router.lifespan_context(app):
        stored = token_path().read_text().strip()
        async with make_client(app) as client:
            resp = await client.get(
                "/api/me", headers={"Authorization": f"Bearer {stored}"}
            )
            assert resp.status_code == 200


# ---------------------------------------------------------------------------
# L6: serve-mode principal cache — keyed by sha256(token), invalidatable
# in-process. Exercised directly against the cache dict + helpers rather
# than through `_verify_serve_token` (which lazily imports
# `d3bs.hosted.tenants` — tests/unit must not pull that in; CI's unit leg
# has no postgres extra). See tests/integration for the end-to-end path.
# ---------------------------------------------------------------------------

def test_principal_cache_keyed_by_hash_not_plaintext() -> None:
    token = "d3bs_abc123_supersecrettoken"  # gitleaks:allow — fixture value
    principal = Principal(tenant_id="acme", tenant_name="Acme", key_id="abc123")
    cache: dict[str, tuple[Principal, float]] = {
        _cache_key(token): (principal, time.monotonic() + 30)
    }

    assert token not in cache  # the plaintext token is never a key
    assert _cache_key(token) in cache
    assert cache[_cache_key(token)][0] == principal


def test_invalidate_principal_cache_drops_entry() -> None:
    class _State:
        pass

    token = "d3bs_abc123_supersecrettoken"  # gitleaks:allow — fixture value
    principal = Principal(tenant_id="acme", tenant_name="Acme", key_id="abc123")
    state = _State()
    state.principal_cache = {_cache_key(token): (principal, time.monotonic() + 30)}  # type: ignore[attr-defined]

    invalidate_principal_cache(state, token)

    assert state.principal_cache == {}  # type: ignore[attr-defined]


def test_invalidate_principal_cache_leaves_other_entries(tmp_path: Path) -> None:
    class _State:
        pass

    keep_token, drop_token = "keep-me-0123456789", "drop-me-0123456789"
    principal = Principal(tenant_id="acme", tenant_name="Acme", key_id="k")
    state = _State()
    state.principal_cache = {  # type: ignore[attr-defined]
        _cache_key(keep_token): (principal, time.monotonic() + 30),
        _cache_key(drop_token): (principal, time.monotonic() + 30),
    }

    invalidate_principal_cache(state, drop_token)

    assert set(state.principal_cache) == {_cache_key(keep_token)}  # type: ignore[attr-defined]


def test_invalidate_principal_cache_noop_without_cache_attr() -> None:
    class _State:
        pass

    invalidate_principal_cache(_State(), "whatever")  # must not raise


# ---------------------------------------------------------------------------
# L5: OpenAPI/Swagger/ReDoc — off by default in serve mode, unchanged
# (on) in web mode. `create_app(mode="serve", ...)` builds fine without a
# real Postgres connection as long as the lifespan is never entered —
# these routes are static schema/doc pages, resolved before any DB call.
# ---------------------------------------------------------------------------

async def test_openapi_disabled_in_serve_mode() -> None:
    app = create_app(mode="serve", db_url="postgresql://unused/db")
    async with make_client(app) as client:
        assert (await client.get("/openapi.json")).status_code == 404
        assert (await client.get("/docs")).status_code == 404
        assert (await client.get("/redoc")).status_code == 404


async def test_openapi_enabled_in_web_mode(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with make_client(app) as client:
        resp = await client.get("/openapi.json")
    assert resp.status_code == 200
