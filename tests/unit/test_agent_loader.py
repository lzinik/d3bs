"""Unit tests for d3bs.core.agent_loader."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from d3bs.core.agent_loader import (
    AgentSpec,
    HookRef,
    load_agent_dir,
    load_agent_spec,
)
from d3bs.core.config import ConfigError


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(text).lstrip())
    return path


# -------------- happy path -------------------------------------------------


def test_load_inline_prompt(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "implementer.yaml",
        """
        name: implementer
        description: "writes code"
        model: claude-sonnet-4-5
        prompt: |
          Fix ticket {{ ticket.id }}: {{ ticket.title }}
        tools:
          - Read
          - Edit
          - Bash
        max_iterations: 10
        parameters:
          - ticket
        """,
    )
    spec = load_agent_spec(
        yml,
        parameters={"ticket": {"id": "PROJ-1", "title": "Fix login"}},
        env={},
    )
    assert isinstance(spec, AgentSpec)
    assert spec.name == "implementer"
    assert spec.model == "claude-sonnet-4-5"
    assert "Fix ticket PROJ-1: Fix login" in spec.prompt
    assert spec.tools == ["Read", "Edit", "Bash"]
    assert spec.max_iterations == 10


def test_load_prompt_file(tmp_path: Path) -> None:
    _write(
        tmp_path / "prompts" / "impl.md",
        "Implementer prompt for {{ ticket.id }}.\nBe concise.",
    )
    yml = _write(
        tmp_path / "implementer.yaml",
        """
        name: implementer
        description: "writes code"
        prompt_file: prompts/impl.md
        """,
    )
    spec = load_agent_spec(yml, parameters={"ticket": {"id": "PROJ-7"}}, env={})
    assert "Implementer prompt for PROJ-7" in spec.prompt


def test_env_interpolation_in_non_prompt_fields(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "${AGENT_DESC}"
        model: ${AGENT_MODEL:-claude-sonnet-4-5}
        prompt: "hi"
        """,
    )
    spec = load_agent_spec(
        yml,
        parameters={},
        env={"AGENT_DESC": "from env"},
    )
    assert spec.description == "from env"
    # Default applied when unset.
    assert spec.model == "claude-sonnet-4-5"


def test_hooks_loaded_as_refs(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "writes code"
        prompt: "p"
        hooks:
          PreToolUse:
            - match: "Bash"
              handler: route_bash_to_sandbox
            - match: "Read|Write|Edit"
              handler: guard_file_tools_to_workspace
          PostToolUse:
            - match: ".*"
              handler: scrub_secrets
        """,
    )
    spec = load_agent_spec(yml, parameters={}, env={})
    assert "PreToolUse" in spec.hooks
    assert len(spec.hooks["PreToolUse"]) == 2
    assert spec.hooks["PreToolUse"][0] == HookRef(
        match="Bash", handler="route_bash_to_sandbox"
    )
    assert spec.hooks["PostToolUse"][0].handler == "scrub_secrets"


# -------------- error paths ------------------------------------------------


def test_missing_prompt_raises(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "writes code"
        """,
    )
    with pytest.raises(ConfigError, match="prompt"):
        load_agent_spec(yml, parameters={}, env={})


def test_both_prompt_and_file_raises(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "writes code"
        prompt: "inline"
        prompt_file: prompts/impl.md
        """,
    )
    with pytest.raises(ConfigError, match="both"):
        load_agent_spec(yml, parameters={}, env={})


def test_missing_prompt_file_raises(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "writes code"
        prompt_file: prompts/does_not_exist.md
        """,
    )
    with pytest.raises(ConfigError, match="prompt file"):
        load_agent_spec(yml, parameters={}, env={})


def test_unresolved_template_var_raises(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "writes code"
        prompt: "{{ ticket.id }}"
        """,
    )
    with pytest.raises(ConfigError, match="template"):
        # No `ticket` in parameters → StrictUndefined raises.
        load_agent_spec(yml, parameters={}, env={})


def test_missing_env_var_in_agent_yaml_raises(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "agent.yaml",
        """
        name: impl
        description: "${MISSING}"
        prompt: "p"
        """,
    )
    with pytest.raises(ConfigError, match="MISSING"):
        load_agent_spec(yml, parameters={}, env={})


def test_load_agent_dir_aggregates(tmp_path: Path) -> None:
    _write(
        tmp_path / "a.yaml",
        """
        name: agent_a
        description: "A"
        prompt: "p"
        """,
    )
    _write(
        tmp_path / "b.yaml",
        """
        name: agent_b
        description: "B"
        prompt: "p"
        """,
    )
    specs = load_agent_dir(tmp_path, parameters={}, env={})
    assert set(specs.keys()) == {"agent_a", "agent_b"}


def test_load_agent_dir_rejects_duplicate_names(tmp_path: Path) -> None:
    _write(
        tmp_path / "a.yaml",
        """
        name: dup
        description: "A"
        prompt: "p"
        """,
    )
    _write(
        tmp_path / "b.yaml",
        """
        name: dup
        description: "B"
        prompt: "p"
        """,
    )
    with pytest.raises(ConfigError, match="Duplicate agent name"):
        load_agent_dir(tmp_path, parameters={}, env={})
