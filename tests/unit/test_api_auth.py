"""Web API auth: token bootstrap + bearer enforcement."""

from __future__ import annotations

import stat
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from httpx import ASGITransport

from d3bs.api import create_app
from d3bs.api.auth import load_or_create_token, token_path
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
