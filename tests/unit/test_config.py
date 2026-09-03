"""Unit tests for d3bs.core.config."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest
from pydantic import ValidationError

from d3bs.core.config import (
    MAX_YAML_BYTES,
    WF_ENV_PREFIX,
    AuthConfig,
    ConfigError,
    ProviderConfig,
    SandboxConfig,
    _expand_env,
    _is_allowed_wf_env_name,
    _read_yaml_bounded,
    load_config,
)

# ------------- _expand_env unit tests --------------------------------------


def test_expand_basic() -> None:
    assert _expand_env("${FOO}", {"FOO": "bar"}) == "bar"


def test_expand_unset_raises() -> None:
    with pytest.raises(ConfigError, match="FOO"):
        _expand_env("${FOO}", {})


def test_expand_with_default() -> None:
    assert _expand_env("${FOO:-qux}", {}) == "qux"
    assert _expand_env("${FOO:-qux}", {"FOO": "bar"}) == "bar"


def test_expand_with_empty_default() -> None:
    assert _expand_env("${FOO:-}", {}) == ""


def test_expand_multiple_in_one_string() -> None:
    out = _expand_env("${A}/${B}", {"A": "x", "B": "y"})
    assert out == "x/y"


def test_expand_no_env_refs_passes_through() -> None:
    assert _expand_env("plain text", {}) == "plain text"


# ------------- H5: web-mode workflow-document env allowlist ----------------


def test_wf_env_prefix_is_d3bs_wf() -> None:
    assert WF_ENV_PREFIX == "D3BS_WF_"


def test_is_allowed_wf_env_name() -> None:
    assert _is_allowed_wf_env_name("D3BS_WF_TOKEN")
    assert _is_allowed_wf_env_name("D3BS_WF_")
    assert not _is_allowed_wf_env_name("D3BS_MASTER_KEY")
    assert not _is_allowed_wf_env_name("AWS_SECRET_ACCESS_KEY")
    assert not _is_allowed_wf_env_name("D3BS_WF")  # no trailing underscore


# ------------- load_config integration tests -------------------------------


def _write(path: Path, text: str) -> Path:
    path.write_text(dedent(text).lstrip())
    return path


def test_load_minimal(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        default_model: claude-sonnet-5
        """,
    )
    cfg = load_config(cfg_file, env={})
    assert cfg.default_model == "claude-sonnet-5"
    assert cfg.log_level == "INFO"
    assert cfg.sandbox.image == "python:3.12-slim"


def test_load_with_provider_env_expansion(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        providers:
          jira:
            url: https://jira.example.com
            auth:
              type: bearer
              token: ${JIRA_TOKEN}
        """,
    )
    cfg = load_config(cfg_file, env={"JIRA_TOKEN": "secret-abc"})
    assert cfg.providers["jira"].auth.token == "secret-abc"


def test_load_missing_required_env_fails_loudly(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        providers:
          jira:
            url: https://jira.example.com
            auth:
              type: bearer
              token: ${JIRA_TOKEN}
        """,
    )
    with pytest.raises(ConfigError, match="JIRA_TOKEN"):
        load_config(cfg_file, env={})


def test_load_missing_file_raises() -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_config("/nonexistent/config.yaml", env={})


def test_load_invalid_yaml_raises(tmp_path: Path) -> None:
    cfg_file = _write(tmp_path / "config.yaml", "not: [valid: yaml")
    with pytest.raises(ConfigError, match="Invalid YAML"):
        load_config(cfg_file, env={})


def test_load_invalid_schema_raises(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        providers:
          jira:
            url: https://jira.example.com
            auth:
              type: not_a_valid_auth_type
              token: xyz
        """,
    )
    with pytest.raises(ConfigError, match="validation failed"):
        load_config(cfg_file, env={})


def test_resolve_relative_path(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        agents_dir: agents
        pipelines_dir: /abs/pipelines
        """,
    )
    cfg = load_config(cfg_file, env={})
    # Relative path → resolved against config dir.
    assert cfg.resolve("agents_dir") == tmp_path / "agents"
    # Absolute path → passed through unchanged.
    assert cfg.resolve("pipelines_dir") == Path("/abs/pipelines")


# ---------------------------------------------------------------------------
#  Phase 2: LLM provider becomes a validated, live field
# ---------------------------------------------------------------------------


def test_llm_provider_literal_accepts_known_values() -> None:
    from d3bs.core.config import LLMConfig

    assert LLMConfig(provider="anthropic").provider == "anthropic"
    assert LLMConfig(provider="openai-compatible").provider == "openai-compatible"


def test_llm_provider_rejects_unknown_value() -> None:
    import pytest
    from pydantic import ValidationError

    from d3bs.core.config import LLMConfig

    with pytest.raises(ValidationError):
        LLMConfig(provider="typo-provider")  # type: ignore[arg-type]


def test_config_from_env_bad_provider_is_config_error() -> None:
    import pytest

    from d3bs.core.config import ConfigError, config_from_env

    env = {
        "JIRA_URL": "https://j.example.com",
        "JIRA_TOKEN": "jt",
        "GITLAB_URL": "https://gl.example.com",
        "GITLAB_TOKEN": "glt",
        "D3BS_LLM_PROVIDER": "typo-provider",
    }
    with pytest.raises(ConfigError, match="Invalid LLM configuration"):
        config_from_env(env=env)


def test_config_from_env_openai_compatible_round_trip() -> None:
    from d3bs.core.config import config_from_env

    env = {
        "JIRA_URL": "https://j.example.com",
        "JIRA_TOKEN": "jt",
        "GITLAB_URL": "https://gl.example.com",
        "GITLAB_TOKEN": "glt",
        "D3BS_LLM_PROVIDER": "openai-compatible",
        "D3BS_LLM_MODEL": "qwen2.5:3b",
        "D3BS_LLM_BASE_URL": "http://localhost:11434/v1",
        "D3BS_API_KEY": "dummy",
    }
    cfg = config_from_env(env=env)
    assert cfg.llm.provider == "openai-compatible"
    assert cfg.llm.model == "qwen2.5:3b"
    assert cfg.llm.base_url == "http://localhost:11434/v1"
    assert cfg.llm.api_key == "dummy"


def test_env_and_keyring_tiers_produce_identical_llm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parity: whichever tier supplies the providers, the `.llm` block
    is built from the same environment by llm_config_from_env."""
    from d3bs.core.config import llm_config_from_env

    e = {
        "D3BS_LLM_PROVIDER": "openai-compatible",
        "D3BS_LLM_BASE_URL": "http://llm.example/v1",
        "D3BS_LLM_MODEL": "test-model",
        "D3BS_API_KEY": "fake-key-0123456789",
    }
    llm = llm_config_from_env(e)
    assert (llm.provider, llm.model, llm.base_url, llm.api_key) == (
        "openai-compatible",
        "test-model",
        "http://llm.example/v1",
        "fake-key-0123456789",
    )
    # defaults path
    llm = llm_config_from_env({})
    assert llm.provider == "anthropic" and llm.model == "claude-sonnet-5"
    # invalid provider is a ConfigError, same as the env tier
    import pytest as _pytest

    from d3bs.core.config import ConfigError

    with _pytest.raises(ConfigError):
        llm_config_from_env({"D3BS_LLM_PROVIDER": "not-a-provider"})


# ===========================================================================
#  H14 — sandbox hardening defaults / env wiring
# ===========================================================================

_BASE_ENV = {
    "JIRA_URL": "https://j.example.com",
    "JIRA_TOKEN": "jt",
    "GITLAB_URL": "https://gl.example.com",
    "GITLAB_TOKEN": "glt",
}


def test_sandbox_config_defaults_are_hardened() -> None:
    from d3bs.core.config import SandboxConfig

    cfg = SandboxConfig()
    assert cfg.network_mode == "none"
    assert cfg.tmpfs_size == "512m"
    assert cfg.readonly_rootfs is False
    assert cfg.max_output_bytes == 1_048_576
    assert cfg.orphan_max_age_hours == 6.0


def test_config_from_env_sandbox_defaults_to_none_network() -> None:
    from d3bs.core.config import config_from_env

    cfg = config_from_env(env=dict(_BASE_ENV))
    assert cfg.sandbox.network_mode == "none"
    assert cfg.sandbox.readonly_rootfs is False


def test_config_from_env_sandbox_network_override() -> None:
    from d3bs.core.config import config_from_env

    env = {**_BASE_ENV, "D3BS_SANDBOX_NETWORK": "bridge"}
    cfg = config_from_env(env=env)
    assert cfg.sandbox.network_mode == "bridge"


def test_config_from_env_sandbox_readonly_rootfs_opt_in() -> None:
    from d3bs.core.config import config_from_env

    for truthy in ("1", "true", "True", "yes", "on"):
        env = {**_BASE_ENV, "D3BS_SANDBOX_READONLY_ROOTFS": truthy}
        cfg = config_from_env(env=env)
        assert cfg.sandbox.readonly_rootfs is True, truthy

    env = {**_BASE_ENV, "D3BS_SANDBOX_READONLY_ROOTFS": "0"}
    assert config_from_env(env=env).sandbox.readonly_rootfs is False


def test_config_from_env_sandbox_output_and_gc_overrides() -> None:
    from d3bs.core.config import config_from_env

    env = {
        **_BASE_ENV,
        "D3BS_SANDBOX_MAX_OUTPUT_BYTES": "2048",
        "D3BS_SANDBOX_ORPHAN_MAX_AGE": "1.5",
    }
    cfg = config_from_env(env=env)
    assert cfg.sandbox.max_output_bytes == 2048
    assert cfg.sandbox.orphan_max_age_hours == 1.5


def test_sandbox_config_run_as_host_user_platform_default() -> None:
    import sys

    from d3bs.core.config import SandboxConfig

    cfg = SandboxConfig()
    assert cfg.run_as_host_user == (sys.platform == "linux")


def test_sandbox_config_max_output_bytes_must_be_positive() -> None:
    import pytest as _pytest
    from pydantic import ValidationError

    from d3bs.core.config import SandboxConfig

    with _pytest.raises(ValidationError):
        SandboxConfig(max_output_bytes=0)


def test_resolve_master_keys_multi_newest_first() -> None:
    from d3bs.core.config import resolve_master_keys

    keys = resolve_master_keys({"D3BS_MASTER_KEYS": "new-key, old-key ,  older-key"})
    assert keys == ["new-key", "old-key", "older-key"]


def test_resolve_master_keys_single_env_fallback() -> None:
    from d3bs.core.config import resolve_master_keys

    assert resolve_master_keys({"D3BS_MASTER_KEY": "solo-key"}) == ["solo-key"]


def test_resolve_master_keys_multi_takes_precedence_over_single() -> None:
    from d3bs.core.config import resolve_master_keys

    keys = resolve_master_keys({"D3BS_MASTER_KEYS": "a,b", "D3BS_MASTER_KEY": "ignored"})
    assert keys == ["a", "b"]


def test_resolve_master_keys_empty_when_unset() -> None:
    from d3bs.core.config import resolve_master_keys

    assert resolve_master_keys({}) == []


# ===========================================================================
#  M1 (round 4) — SandboxConfig.image_digest enforces `sha256:<64 hex>`
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_m1_digest_validator_accepts_well_formed_sha256() -> None:
    cfg = SandboxConfig(image_digest="sha256:" + "a" * 64)
    assert cfg.image_digest == "sha256:" + "a" * 64


def test_m1_digest_validator_rejects_short_hex() -> None:
    with pytest.raises(ValidationError, match="image_digest must be"):
        SandboxConfig(image_digest="sha256:abcdef")


def test_m1_digest_validator_rejects_wrong_algo() -> None:
    with pytest.raises(ValidationError, match="image_digest must be"):
        SandboxConfig(image_digest="md5:" + "a" * 32)


def test_m1_digest_none_is_allowed() -> None:
    cfg = SandboxConfig()
    assert cfg.image_digest is None


# ===========================================================================
#  M2 (round 4) — ProviderConfig.url rejects non-http(s) schemes
#  (folded from test_round4_medium.py)
# ===========================================================================


def test_m2_url_accepts_https() -> None:
    p = ProviderConfig(
        url="https://gitlab.example.com",
        auth=AuthConfig(type="token", token="t"),
    )
    assert p.url == "https://gitlab.example.com"


def test_m2_url_accepts_http() -> None:
    p = ProviderConfig(
        url="http://jira.internal",
        auth=AuthConfig(type="bearer", token="t"),
    )
    assert p.url == "http://jira.internal"


def test_m2_url_rejects_file_scheme() -> None:
    with pytest.raises(ValidationError, match="http:// or https://"):
        ProviderConfig(url="file:///etc/passwd", auth=AuthConfig(type="token", token="t"))


def test_m2_url_rejects_bare_hostname() -> None:
    with pytest.raises(ValidationError, match="http:// or https://"):
        ProviderConfig(url="jira.example.com", auth=AuthConfig(type="token", token="t"))


def test_m2_url_rejects_empty_string() -> None:
    with pytest.raises(ValidationError):
        ProviderConfig(url="", auth=AuthConfig(type="token", token="t"))


# ===========================================================================
#  M3 (round 4) — YAML loaders refuse files > 1 MB (DoS ceiling)
#  (folded from test_round4_medium.py)
# ===========================================================================


def test_m3_bounded_reader_accepts_small_file(tmp_path: Path) -> None:
    f = tmp_path / "ok.yaml"
    f.write_text("key: value\n", encoding="utf-8")
    assert _read_yaml_bounded(f) == "key: value\n"


def test_m3_bounded_reader_rejects_oversized_file(tmp_path: Path) -> None:
    f = tmp_path / "big.yaml"
    # 1 byte over the cap.
    f.write_text("x" * (MAX_YAML_BYTES + 1), encoding="utf-8")
    with pytest.raises(ConfigError, match="max allowed"):
        _read_yaml_bounded(f)


def test_m3_load_config_refuses_giant_file(tmp_path: Path) -> None:
    f = tmp_path / "huge.yaml"
    f.write_text("x" * (MAX_YAML_BYTES + 100), encoding="utf-8")
    with pytest.raises(ConfigError, match="max allowed"):
        load_config(f, env={})


# ===========================================================================
#  SandboxConfig.network_mode (round-2 audit)
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold.
#  The "default is none" case is NOT here — it's a true duplicate of
#  test_sandbox_config_defaults_are_hardened above, which already asserts
#  it as part of the full hardened-defaults set; removed rather than moved.
#  DockerSandbox threading the value through is in test_sandbox_docker.py.)
# ===========================================================================


def test_network_mode_none_accepted() -> None:
    cfg = SandboxConfig(network_mode="none")
    assert cfg.network_mode == "none"


def test_network_mode_named_network_accepted() -> None:
    cfg = SandboxConfig(network_mode="my-isolated-net")
    assert cfg.network_mode == "my-isolated-net"


def test_network_mode_rejects_leading_dash() -> None:
    with pytest.raises(ValidationError):
        SandboxConfig(network_mode="-rm")


def test_network_mode_rejects_whitespace() -> None:
    with pytest.raises(ValidationError):
        SandboxConfig(network_mode="bridge attacker")


def test_network_mode_rejects_empty() -> None:
    with pytest.raises(ValidationError):
        SandboxConfig(network_mode="")
