"""Web API export endpoint: zip contents per format."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH
from .test_api_workflows import WF_YAML, _app


def _names(payload: bytes) -> set[str]:
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        return set(zf.namelist())


async def test_export_builtin_zip(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.get("/api/workflows/ci_babysitter/export", headers=AUTH)
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "application/zip"
        assert 'filename="ci_babysitter-pack.zip"' in resp.headers["content-disposition"]
        names = _names(resp.content)
        assert names == {
            "runbook.md",
            "agents/ci_failure_analyst.md",
            "workflow.json",
            ".mcp.json",
            "mcp.generic.json",
            "README.md",
        }

        resp = await client.get(
            "/api/workflows/ci_babysitter/export?formats=generic", headers=AUTH
        )
        names = _names(resp.content)
        assert "mcp.generic.json" in names and ".mcp.json" not in names

        resp = await client.get(
            "/api/workflows/ci_babysitter/export?formats=bogus", headers=AUTH
        )
        assert resp.status_code == 422
        assert "codex" in resp.json()["detail"]  # 422 lists the grown set

        # codex+gemini produce their files
        resp = await client.get(
            "/api/workflows/ci_babysitter/export?formats=codex,gemini", headers=AUTH
        )
        names = _names(resp.content)
        assert "AGENTS.md" in names and "gemini-extension.json" in names
        assert ".mcp.json" not in names

        resp = await client.get("/api/workflows/ghost/export", headers=AUTH)
        assert resp.status_code == 404


async def test_export_stored_doc(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/workflows/my_watch", headers=AUTH, json={"yaml": WF_YAML}
        )
        assert resp.status_code == 200
        resp = await client.get("/api/workflows/my_watch/export", headers=AUTH)
        assert resp.status_code == 200
        names = _names(resp.content)
        assert "runbook.md" in names and "workflow.json" in names
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            runbook = zf.read("runbook.md").decode()
        assert "my_watch" in runbook
