"""Web API connector endpoints: status without secrets, keyring writes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH
from .test_api_workflows import _app

_FAKE_STORE: dict[str, dict[str, str]] = {}


@pytest.fixture(autouse=True)
def _mock_keyring(monkeypatch: pytest.MonkeyPatch) -> None:
    """In-memory keyring (same pattern as test_auth.py)."""
    _FAKE_STORE.clear()

    def fake_set(service: str, key: str, value: str) -> None:
        _FAKE_STORE.setdefault(service, {})[key] = value

    def fake_get(service: str, key: str) -> str | None:
        return _FAKE_STORE.get(service, {}).get(key)

    def fake_delete(service: str, key: str) -> None:
        store = _FAKE_STORE.get(service, {})
        if key not in store:
            import keyring.errors

            raise keyring.errors.PasswordDeleteError(key)
        del store[key]

    monkeypatch.setattr("d3bs.core.credentials.keyring.set_password", fake_set)
    monkeypatch.setattr("d3bs.core.credentials.keyring.get_password", fake_get)
    monkeypatch.setattr("d3bs.core.credentials.keyring.delete_password", fake_delete)


async def test_connector_lifecycle_never_leaks_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    secret = "fake-jira-connector-secret-0123456789"
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert body["providers"] == {}
        assert body["github"] == {"configured": False, "source": "environment"}
        assert body["llm"]["provider"] == "anthropic"
        assert body["llm"]["key_configured"] is False
        assert "api_key" not in body["llm"]

        resp = await client.put(
            "/api/connectors/jira",
            headers=AUTH,
            json={"url": "https://jira.example.com", "token": secret, "email": "a@b.c"},
        )
        assert resp.json() == {"restart_required": True}
        resp = await client.put(
            "/api/connectors/gitlab",
            headers=AUTH,
            json={"url": "https://gitlab.example.com", "token": secret},
        )
        assert resp.json() == {"restart_required": True}
        resp = await client.put(
            "/api/connectors/llm", headers=AUTH, json={"api_key": secret}
        )
        assert resp.json() == {"restart_required": True}

        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert body["providers"]["jira"]["has_token"] is True
        assert body["providers"]["jira"]["auth_type"] == "basic"
        assert body["providers"]["gitlab"]["has_token"] is True
        assert body["llm"]["key_configured"] is True
        # the secret value never appears anywhere in any GET body
        assert secret not in json.dumps(body)

        resp = await client.delete("/api/connectors/jira", headers=AUTH)
        assert resp.json() == {"restart_required": True}
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert "jira" not in body["providers"]
        assert (
            await client.delete("/api/connectors/nope", headers=AUTH)
        ).status_code == 404


async def test_github_env_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "fake-github-env-secret-0123456789")
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert body["github"]["configured"] is True
        assert "fake-github-env-secret-0123456789" not in json.dumps(body)
