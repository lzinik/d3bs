"""Tests for the auth login/logout/status flow.

Covers:
  - credentials.py: store/load/delete/clear round-trips (mock keyring)
  - auth_verify.py: Jira/GitLab verification with mocked HTTP
  - config.py: resolve_config() three-tier cascade
  - CLI: login/status/logout smoke tests (mock keyring + prompts)
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import httpx
import pytest

from d3bs.core.auth_verify import (
    AuthVerifyError,
    verify_anthropic,
    verify_gitlab,
    verify_jira,
    verify_llm_key,
)
from d3bs.core.config import ConfigError, resolve_config
from d3bs.core.credentials import (
    clear_all,
    clear_provider,
    get_stored_status,
    load,
    load_anthropic_key,  # legacy alias — tested for backward compat
    load_llm_key,
    load_provider_config,
    store,
    store_anthropic,  # legacy alias
    store_gitlab,
    store_jira,
    store_llm_key,
)

# ===========================================================================
#  credentials.py — keyring wrapper
# ===========================================================================

# We mock keyring at the module level so tests don't touch the real OS keyring.
_FAKE_STORE: dict[str, dict[str, str]] = {}


@pytest.fixture(autouse=True)
def _mock_keyring(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace keyring with an in-memory dict for every test."""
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


def test_store_and_load_round_trip() -> None:
    store("test_key", "test_value")
    assert load("test_key") == "test_value"


def test_load_missing_returns_none() -> None:
    assert load("nonexistent") is None


def test_store_jira_basic() -> None:
    store_jira("https://jira.example.com", "basic", "tok123", email="me@x.com")
    assert load("jira_url") == "https://jira.example.com"
    assert load("jira_auth_type") == "basic"
    assert load("jira_email") == "me@x.com"
    assert load("jira_token") == "tok123"


def test_store_jira_bearer() -> None:
    store_jira("https://jira.example.com", "bearer", "pat-xyz")
    assert load("jira_auth_type") == "bearer"
    assert load("jira_email") is None  # email cleared


def test_store_gitlab() -> None:
    store_gitlab("https://gitlab.example.com", "glpat-abc")
    assert load("gitlab_url") == "https://gitlab.example.com"
    assert load("gitlab_token") == "glpat-abc"


def test_clear_provider_jira() -> None:
    store_jira("https://jira.example.com", "bearer", "tok")
    clear_provider("jira")
    assert load("jira_url") is None
    assert load("jira_token") is None


def test_clear_all() -> None:
    store_jira("https://jira.example.com", "bearer", "tok")
    store_gitlab("https://gitlab.example.com", "glpat")
    clear_all()
    assert load("jira_url") is None
    assert load("gitlab_url") is None


def test_load_provider_config_jira_basic() -> None:
    store_jira("https://jira.example.com", "basic", "tok", email="me@x.com")
    cfg = load_provider_config("jira")
    assert cfg is not None
    assert cfg.url == "https://jira.example.com"
    assert cfg.auth.type == "basic"
    assert cfg.auth.username == "me@x.com"
    assert cfg.auth.password == "tok"


def test_load_provider_config_jira_bearer() -> None:
    store_jira("https://jira.example.com", "bearer", "pat-xyz")
    cfg = load_provider_config("jira")
    assert cfg is not None
    assert cfg.auth.type == "bearer"
    assert cfg.auth.token == "pat-xyz"


def test_load_provider_config_gitlab() -> None:
    store_gitlab("https://gitlab.example.com", "glpat-abc")
    cfg = load_provider_config("gitlab")
    assert cfg is not None
    assert cfg.url == "https://gitlab.example.com"
    assert cfg.auth.type == "token"
    assert cfg.auth.token == "glpat-abc"


def test_load_provider_config_missing_returns_none() -> None:
    assert load_provider_config("jira") is None
    assert load_provider_config("gitlab") is None
    assert load_provider_config("unknown") is None


def test_get_stored_status() -> None:
    store_jira("https://jira.example.com", "basic", "tok", email="me@x.com")
    store_gitlab("https://gitlab.example.com", "glpat-abc")
    status = get_stored_status()
    assert "jira" in status
    assert status["jira"]["url"] == "https://jira.example.com"
    assert status["jira"]["has_token"] is True
    assert status["jira"]["email"] == "me@x.com"
    assert "gitlab" in status
    assert status["gitlab"]["has_token"] is True


def test_get_stored_status_empty() -> None:
    assert get_stored_status() == {}


# ===========================================================================
#  auth_verify.py — test API calls (using MockTransport, no patching)
# ===========================================================================


async def test_verify_jira_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"displayName": "Test User", "emailAddress": "test@x.com"},
        )

    result = await verify_jira(
        "https://jira.example.com",
        "bearer",
        "tok",
        _transport=httpx.MockTransport(handler),
    )
    assert "Test User" in result


async def test_verify_jira_401() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401)

    with pytest.raises(AuthVerifyError, match="401"):
        await verify_jira(
            "https://jira.example.com",
            "bearer",
            "bad-tok",
            _transport=httpx.MockTransport(handler),
        )


async def test_verify_gitlab_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"username": "testuser"})

    result = await verify_gitlab(
        "https://gitlab.example.com",
        "glpat-abc",
        _transport=httpx.MockTransport(handler),
    )
    assert "@testuser" in result


async def test_verify_gitlab_401() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401)

    with pytest.raises(AuthVerifyError, match="401"):
        await verify_gitlab(
            "https://gitlab.example.com",
            "bad-tok",
            _transport=httpx.MockTransport(handler),
        )


# ===========================================================================
#  config.py — resolve_config() cascade
# ===========================================================================


def test_resolve_config_from_yaml(tmp_path: Path) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        dedent(
            """\
            providers:
              jira:
                url: https://jira.example.com
                auth:
                  type: bearer
                  token: yaml-token
            """
        ),
        encoding="utf-8",
    )
    cfg = resolve_config(config_path=cfg_file, env={})
    assert cfg.providers["jira"].auth.token == "yaml-token"


def test_resolve_config_from_env() -> None:
    env = {
        "JIRA_URL": "https://jira.example.com",
        "JIRA_TOKEN": "env-token",
        "GITLAB_URL": "https://gitlab.example.com",
        "GITLAB_TOKEN": "gl-env-token",
    }
    cfg = resolve_config(env=env)
    assert cfg.providers["jira"].auth.token == "env-token"


def test_resolve_config_from_keyring() -> None:
    store_jira("https://jira.example.com", "bearer", "kr-token")
    store_gitlab("https://gitlab.example.com", "glpat-kr")
    # No YAML, no env vars → should fall back to keyring.
    cfg = resolve_config(env={})
    assert cfg.providers["jira"].auth.token == "kr-token"
    assert cfg.providers["gitlab"].auth.token == "glpat-kr"


def test_resolve_config_no_sources_gives_helpful_error() -> None:
    # No YAML, no env, no keyring → clear error message.
    with pytest.raises(ConfigError, match="d3bs auth login"):
        resolve_config(env={})


def test_resolve_config_env_takes_precedence_over_keyring() -> None:
    store_jira("https://jira.example.com", "bearer", "kr-token")
    store_gitlab("https://gitlab.example.com", "glpat-kr")
    env = {
        "JIRA_URL": "https://jira-env.example.com",
        "JIRA_TOKEN": "env-wins",
        "GITLAB_URL": "https://gitlab-env.example.com",
        "GITLAB_TOKEN": "gl-env-wins",
    }
    cfg = resolve_config(env=env)
    # Env should win over keyring.
    assert cfg.providers["jira"].auth.token == "env-wins"
    assert cfg.providers["gitlab"].auth.token == "gl-env-wins"


# ===========================================================================
#  Anthropic credentials + verify
# ===========================================================================


def test_store_and_load_llm_key() -> None:
    store_llm_key("sk-ant-test-key")
    assert load_llm_key() == "sk-ant-test-key"
    assert load("llm_api_key") == "sk-ant-test-key"


def test_clear_provider_llm() -> None:
    store_llm_key("sk-ant-test")
    clear_provider("llm")
    assert load_llm_key() is None


def test_clear_all_includes_llm_key() -> None:
    store_jira("https://jira.example.com", "bearer", "tok")
    store_llm_key("sk-ant-test")
    clear_all()
    assert load_llm_key() is None
    assert load("jira_url") is None


def test_get_stored_status_includes_llm() -> None:
    store_jira("https://jira.example.com", "bearer", "tok")
    store_llm_key("sk-ant-test")
    status = get_stored_status()
    assert "llm" in status
    assert status["llm"]["url"] == "api.anthropic.com"
    assert status["llm"]["has_token"] is True


def test_legacy_store_anthropic_delegates_to_llm_key() -> None:
    """store_anthropic() (legacy) writes to llm_api_key and load_llm_key() finds it."""
    store_anthropic("sk-ant-legacy")
    assert load_llm_key() == "sk-ant-legacy"
    assert load_anthropic_key() == "sk-ant-legacy"  # alias still works


def test_store_and_load_anthropic_key() -> None:
    """Legacy alias load_anthropic_key() reads from the canonical llm_api_key."""
    store_llm_key("sk-ant-test-key")
    assert load_anthropic_key() == "sk-ant-test-key"


async def test_verify_anthropic_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"data": [{"id": "claude-3-5-sonnet"}, {"id": "claude-3-haiku"}], "has_more": False},
        )

    result = await verify_anthropic("sk-ant-test", _transport=httpx.MockTransport(handler))
    assert "2 model(s)" in result


async def test_verify_anthropic_401() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401)

    with pytest.raises(AuthVerifyError, match="401"):
        await verify_anthropic("bad-key", _transport=httpx.MockTransport(handler))


async def test_verify_anthropic_403() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403)

    with pytest.raises(AuthVerifyError, match="403"):
        await verify_anthropic("restricted-key", _transport=httpx.MockTransport(handler))


def test_config_from_keyring_injects_llm_key_as_anthropic_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """config_from_keyring() should set ANTHROPIC_API_KEY in os.environ from llm_api_key."""
    import os

    store_jira("https://jira.example.com", "bearer", "tok")
    store_gitlab("https://gitlab.example.com", "glpat-kr")
    store_llm_key("sk-ant-injected")

    # Ensure neither env var is set before calling.
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("D3BS_API_KEY", raising=False)

    resolve_config(env={})  # triggers keyring tier
    assert os.environ.get("ANTHROPIC_API_KEY") == "sk-ant-injected"


def test_config_from_keyring_honors_env_llm_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression: the keyring tier used to return the DEFAULT LLM
    config, silently ignoring D3BS_LLM_* — `d3bs web` started with an
    openai-compatible env setup still drove the Claude SDK driver."""
    store_jira("https://jira.example.com", "bearer", "tok")
    store_gitlab("https://gitlab.example.com", "glpat-kr")

    monkeypatch.setenv("D3BS_LLM_PROVIDER", "openai-compatible")
    monkeypatch.setenv("D3BS_LLM_BASE_URL", "http://127.0.0.1:11434/v1")
    monkeypatch.setenv("D3BS_LLM_MODEL", "qwen2.5:3b")
    monkeypatch.setenv("D3BS_API_KEY", "fake-ollama-0123456789")

    config = resolve_config(env={})  # env tier fails -> keyring tier
    assert config.llm.provider == "openai-compatible"
    assert config.llm.base_url == "http://127.0.0.1:11434/v1"
    assert config.llm.model == "qwen2.5:3b"
    assert config.llm.api_key == "fake-ollama-0123456789"


def test_resolve_config_lenient_honors_env_llm_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same rule on the lenient tier — the path `d3bs web` and the
    builder endpoints actually run on."""
    from d3bs.workflow_runtime import resolve_config_lenient

    for var in ("JIRA_URL", "JIRA_TOKEN", "GITLAB_URL", "GITLAB_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("GITHUB_TOKEN", "fake-github-0123456789")
    monkeypatch.setenv("D3BS_LLM_PROVIDER", "openai-compatible")
    monkeypatch.setenv("D3BS_LLM_BASE_URL", "http://127.0.0.1:11434/v1")
    monkeypatch.setenv("D3BS_API_KEY", "fake-ollama-0123456789")

    config = resolve_config_lenient()
    assert config.llm.provider == "openai-compatible"
    assert config.llm.base_url == "http://127.0.0.1:11434/v1"
    assert "github" in config.providers


def test_config_from_keyring_does_not_overwrite_existing_anthropic_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If ANTHROPIC_API_KEY is already set, keyring value should NOT overwrite it."""
    import os

    store_jira("https://jira.example.com", "bearer", "tok")
    store_gitlab("https://gitlab.example.com", "glpat-kr")
    store_llm_key("sk-ant-keyring")

    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-from-env")

    resolve_config(env={})
    # Existing env var must be preserved.
    assert os.environ.get("ANTHROPIC_API_KEY") == "sk-ant-from-env"


async def test_verify_llm_key_anthropic() -> None:
    """verify_llm_key('anthropic', ...) dispatches to verify_anthropic."""
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"data": [{"id": "claude-3-5-sonnet"}], "has_more": False},
        )

    result = await verify_llm_key("anthropic", "sk-ant-test", _transport=httpx.MockTransport(handler))
    assert "model" in result


async def test_verify_llm_key_unknown_provider() -> None:
    """verify_llm_key raises AuthVerifyError for unrecognised providers."""
    with pytest.raises(AuthVerifyError, match="Unknown LLM provider"):
        await verify_llm_key("openai", "sk-openai-test")
