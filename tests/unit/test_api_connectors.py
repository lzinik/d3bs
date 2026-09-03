"""Web-mode connectors: catalog, keyring lifecycle, no-secret invariant."""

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


async def test_catalog_web_mode(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/connectors/catalog", headers=AUTH)).json()
        assert body["mode"] == "web"
        by_id = {e["id"]: e for e in body["connectors"]}
        # github is env-only in web mode; webhook entries are serve-only
        assert by_id["github"]["available"] is False
        assert "GITHUB_TOKEN" in by_id["github"]["notes"]
        assert not any(i.startswith("webhook.") for i in by_id)
        # llm in web mode = key only
        assert [f["key"] for f in by_id["llm"]["fields"]] == ["api_key"]
        jira_fields = {f["key"]: f for f in by_id["jira"]["fields"]}
        assert jira_fields["token"]["required"] is True
        assert jira_fields["email"]["required"] is False


async def test_connector_lifecycle_never_leaks_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    secret = "fake-jira-connector-secret-0123456789"
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert body["mode"] == "web" and body["restart_required"] is True
        assert [c["id"] for c in body["configured"]] == ["llm"]  # server config row
        assert body["configured"][0]["configured"] is False

        resp = await client.put(
            "/api/connectors/jira",
            headers=AUTH,
            json={"values": {"url": "https://jira.example.com", "token": secret,
                             "email": "a@b.c"}},
        )
        assert resp.json() == {"restart_required": True}
        resp = await client.put(
            "/api/connectors/gitlab",
            headers=AUTH,
            json={"values": {"url": "https://gitlab.example.com", "token": secret}},
        )
        assert resp.json() == {"restart_required": True}
        resp = await client.put(
            "/api/connectors/llm", headers=AUTH, json={"values": {"api_key": secret}}
        )
        assert resp.json() == {"restart_required": True}

        body = (await client.get("/api/connectors", headers=AUTH)).json()
        by_id = {c["id"]: c for c in body["configured"]}
        assert by_id["jira"]["details"]["auth_type"] == "basic"
        assert by_id["llm"]["configured"] is True
        # the secret value never appears anywhere in any GET body
        assert secret not in json.dumps(body)
        catalog = (await client.get("/api/connectors/catalog", headers=AUTH)).json()
        assert secret not in json.dumps(catalog)

        resp = await client.delete("/api/connectors/jira", headers=AUTH)
        assert resp.json() == {"restart_required": True}
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        assert "jira" not in {c["id"] for c in body["configured"]}


async def test_put_validation(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # unknown connector → 404
        assert (
            await client.put("/api/connectors/nope", headers=AUTH, json={"values": {}})
        ).status_code == 404
        # unknown field → 422
        resp = await client.put(
            "/api/connectors/gitlab", headers=AUTH,
            json={"values": {"url": "https://x", "token": "t" * 12, "bogus": "y"}},
        )
        assert resp.status_code == 422 and "bogus" in resp.json()["detail"]
        # missing required → 422
        resp = await client.put(
            "/api/connectors/gitlab", headers=AUTH, json={"values": {"url": "https://x"}}
        )
        assert resp.status_code == 422 and "token" in resp.json()["detail"]
        # github not settable in web mode → 422 with the env note
        resp = await client.put(
            "/api/connectors/github", headers=AUTH, json={"values": {}}
        )
        assert resp.status_code == 422 and "GITHUB_TOKEN" in resp.json()["detail"]
        # github not removable in web mode either
        assert (
            await client.delete("/api/connectors/github", headers=AUTH)
        ).status_code == 422


async def test_put_rejects_ssrf_url(tmp_path: Path) -> None:
    """H4: a `url`-typed field is validated by the outbound URL policy
    at write time. Web mode is treated as operator-trusted (see
    core/urlpolicy.py / docs/hosted.md), so the loopback/RFC1918 checks
    are skipped here — but the structural checks (scheme, query
    string) still apply regardless of trust tier."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/connectors/jira",
            headers=AUTH,
            json={
                "values": {
                    "url": "https://jira.example.com/?",
                    "token": "t" * 12,
                }
            },
        )
        assert resp.status_code == 422
        assert "jira.url" in resp.json()["detail"]

        resp = await client.put(
            "/api/connectors/gitlab",
            headers=AUTH,
            json={"values": {"url": "not-a-url", "token": "t" * 12}},
        )
        assert resp.status_code == 422
        assert "gitlab.url" in resp.json()["detail"]


async def test_put_web_mode_url_stays_operator_trusted(tmp_path: Path) -> None:
    """Self-hosted GitLab/Jira on an internal address must keep working
    from web mode (single operator, already has host access) — only
    the hosted `serve` mode's connector writes get the strict,
    untrusted loopback/RFC1918 rejection (see test_api_connectors_pg.py)."""
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/connectors/gitlab",
            headers=AUTH,
            json={"values": {"url": "http://gitlab.internal.corp", "token": "t" * 12}},
        )
        assert resp.status_code == 200, resp.text


async def test_github_env_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "fake-github-env-secret-0123456789")
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        body = (await client.get("/api/connectors", headers=AUTH)).json()
        by_id = {c["id"]: c for c in body["configured"]}
        assert by_id["github"]["details"] == {"source": "environment"}
        assert "fake-github-env-secret-0123456789" not in json.dumps(body)
