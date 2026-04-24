"""Unit tests for d3bs.core.config."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from d3bs.core.config import ConfigError, _expand_env, load_config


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


# ------------- load_config integration tests -------------------------------


def _write(path: Path, text: str) -> Path:
    path.write_text(dedent(text).lstrip())
    return path


def test_load_minimal(tmp_path: Path) -> None:
    cfg_file = _write(
        tmp_path / "config.yaml",
        """
        default_model: claude-sonnet-4-5
        """,
    )
    cfg = load_config(cfg_file, env={})
    assert cfg.default_model == "claude-sonnet-4-5"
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
