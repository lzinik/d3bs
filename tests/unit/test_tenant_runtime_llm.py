"""Managed-fallback resolution matrix (the platform-key exfiltration
guard lives here)."""

from __future__ import annotations

from pathlib import Path

import pytest

from d3bs.tenant_runtime import resolve_tenant_config


class MemoryCredStore:
    def __init__(self, values: dict[str, str]) -> None:
        self._values = values

    async def resolve(self, tenant_id: str, key: str, *, accessor: str,
                      run_id: str | None = None) -> str | None:
        return self._values.get(key)


@pytest.fixture(autouse=True)
def _isolated_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("D3BS_TENANT_RUN_ROOT", str(tmp_path))
    for var in ("D3BS_PLATFORM_LLM_BASE_URL", "D3BS_PLATFORM_LLM_API_KEY",
                "D3BS_PLATFORM_LLM_MODEL"):
        monkeypatch.delenv(var, raising=False)


async def _resolve(creds: dict[str, str]):  # type: ignore[no-untyped-def]
    return await resolve_tenant_config(
        "acme", MemoryCredStore(creds), accessor="test"
    )


async def test_byo_key_wins_over_platform(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://platform:1/v1")
    monkeypatch.setenv("D3BS_PLATFORM_LLM_API_KEY", "fake-platform-key-0123456789")
    config, managed = await _resolve({"llm.api_key": "fake-tenant-key-0123456789"})
    assert managed is False
    assert config.llm.api_key == "fake-tenant-key-0123456789"
    assert config.llm.base_url is None  # tenant's own default chain, not platform


async def test_byo_base_url_alone_is_byo(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keyless self-hosted endpoints (Ollama) count as BYO — and the
    platform key must NEVER be combined with a tenant base_url."""
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://platform:1/v1")
    monkeypatch.setenv("D3BS_PLATFORM_LLM_API_KEY", "fake-platform-key-0123456789")
    config, managed = await _resolve({"llm.base_url": "http://tenant-box:11434/v1"})
    assert managed is False
    assert config.llm.base_url == "http://tenant-box:11434/v1"
    assert config.llm.api_key is None  # exfiltration guard: no platform key


async def test_platform_fallback_flags_managed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://localhost:11434/v1")
    monkeypatch.setenv("D3BS_PLATFORM_LLM_MODEL", "qwen2.5:3b")
    config, managed = await _resolve({})
    assert managed is True
    assert config.llm.base_url == "http://localhost:11434/v1"
    assert config.llm.model == "qwen2.5:3b"
    assert config.llm.api_key is None  # keyless platform endpoint is legal


async def test_tenant_model_honored_under_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://localhost:11434/v1")
    monkeypatch.setenv("D3BS_PLATFORM_LLM_MODEL", "platform-model")
    config, managed = await _resolve({"llm.model": "tenant-model"})
    assert managed is True and config.llm.model == "tenant-model"


async def test_no_platform_env_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    config, managed = await _resolve({})
    assert managed is False
    assert config.llm.api_key is None and config.llm.base_url is None


async def test_anthropic_guard_intact() -> None:
    with pytest.raises(RuntimeError, match="anthropic"):
        await _resolve({"llm.provider": "anthropic"})


async def test_claude_code_alias_also_blocked() -> None:
    """PR 3.4: 'claude-code' is the explicit name for the same SDK
    harness 'anthropic' aliases — the hosted refusal must catch both
    (CLAUDE_CODE_PROVIDER_ALIASES), not just the legacy string."""
    with pytest.raises(RuntimeError, match="claude-code"):
        await _resolve({"llm.provider": "claude-code"})


async def test_anthropic_messages_byo_accepted() -> None:
    """PR 3.4 item 4: anthropic-messages is generic HTTP like
    openai-compatible — BYO tenants may select it, no process-global
    key involved."""
    config, managed = await _resolve({
        "llm.provider": "anthropic-messages",
        "llm.api_key": "fake-tenant-anthropic-key-0123456789",
    })
    assert managed is False
    assert config.llm.provider == "anthropic-messages"
    assert config.llm.api_key == "fake-tenant-anthropic-key-0123456789"


async def test_anthropic_messages_without_creds_falls_back_to_openai_compatible() -> None:
    """No tenant key/base_url at all -> the existing openai-compatible
    default path, regardless of the stored llm.provider hint (matches
    the pre-3.4 behaviour for a bare 'llm.provider' with no credential)."""
    config, managed = await _resolve({"llm.provider": "anthropic-messages"})
    assert managed is False
    assert config.llm.provider == "openai-compatible"
