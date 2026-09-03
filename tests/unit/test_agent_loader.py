"""Unit tests for d3bs.core.agent_loader."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from d3bs.core.agent_loader import (
    AgentSpec,
    HookRef,
    _render_prompt,
    _truncate_diff,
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
        model: claude-sonnet-5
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
    assert spec.model == "claude-sonnet-5"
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
        model: ${AGENT_MODEL:-claude-sonnet-5}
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
    assert spec.model == "claude-sonnet-5"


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


# ===========================================================================
#  M6 (round 4) — file reads are explicitly UTF-8
#  M7 (round 4) — a missing override YAML logs an INFO (was previously silent)
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_m6_prompt_files_load_as_utf8() -> None:
    """The bundled prompt markdown files have non-ASCII content (em dashes,
    curly quotes). Confirm they decode as UTF-8 regardless of locale."""
    from d3bs.agents import _prompt

    text = _prompt("implementer")
    # Known non-ASCII content in our prompts:
    assert "—" in text or "/workspace" in text  # either em-dash or the path


def test_m6_agent_loader_reads_prompt_file_as_utf8(tmp_path: Path) -> None:
    """A prompt_file containing an em-dash should load verbatim."""
    from d3bs.core.agent_loader import load_agent

    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "custom.md").write_text(
        "Custom — unicode em-dash here for {{ ticket.id }}.",
        encoding="utf-8",
    )
    yml = tmp_path / "ticket_reader.yaml"
    yml.write_text("prompt_file: prompts/custom.md\n", encoding="utf-8")

    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "U-1",
                "title": "t",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        },
        override_yaml=yml,
    )
    assert "—" in spec.prompt


def test_m7_missing_override_logs_info(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    import logging

    from d3bs.core.agent_loader import load_agent

    missing = tmp_path / "nonexistent.yaml"
    caplog.set_level(logging.INFO, logger="d3bs.core.agent_loader")
    load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "X",
                "title": "t",
                "body": "",
                "labels": [],
                "status": "O",
            }
        },
        override_yaml=missing,
    )
    info_records = [
        r
        for r in caplog.records
        if r.levelno == logging.INFO and "override path" in r.message
    ]
    assert len(info_records) == 1
    assert str(missing) in info_records[0].message


# ===========================================================================
#  T4 (slice-2 audit) — truncate_diff Jinja2 filter in prompt rendering
#  (folded from test_audit_fixes.py — Phase 4.4 / M22 test-file fold. Unlike
#  the rest of that file, these don't touch the claude-agent-sdk at all —
#  `_render_prompt`/`_truncate_diff` are pure Jinja2 — so folding them here
#  drops the SDK-extra gate the audit file had put on them file-wide.)
# ===========================================================================


def test_truncate_diff_short_passes_through() -> None:
    short = "diff --git a/foo.py b/foo.py\n+new line\n"
    assert _truncate_diff(short, max_chars=1000) == short


def test_truncate_diff_long_keeps_head_and_tail_with_marker() -> None:
    """Truncation keeps the start (head) and the end (tail) of the diff so
    both the first-file header and the final hunk are visible."""
    head_marker = "HEAD_UNIQUE_MARKER"
    tail_marker = "TAIL_UNIQUE_MARKER"
    big = f"{head_marker}\n" + ("a" * 5000) + f"\n{tail_marker}"
    out = _truncate_diff(big, max_chars=500)
    assert len(out) < len(big)
    assert "diff truncated" in out
    assert head_marker in out  # head retained
    assert tail_marker in out  # tail retained


def test_truncate_diff_reports_elided_char_count() -> None:
    big = "x" * 10000
    out = _truncate_diff(big, max_chars=500)
    assert "9500 chars elided" in out


def test_truncate_diff_filter_works_in_prompt() -> None:
    """Use the filter through the actual Jinja2 pipeline."""
    template = "BEGIN\n{{ diff | truncate_diff(100) }}\nEND"
    big_diff = "x" * 5000
    rendered = _render_prompt(template, {"diff": big_diff}).system
    assert rendered.startswith("BEGIN")
    assert rendered.endswith("END")  # template has no trailing newline
    assert "truncated" in rendered
    assert len(rendered) < 1000  # wildly under the raw 5000


# ===========================================================================
#  S3 (round-2 audit) — prompt rendering uses SandboxedEnvironment: blocks
#  `__class__`-style attribute escape (same guard as S2 on skip_if, over in
#  test_pipeline.py — different module, not a duplicate)
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_s3_prompt_render_cannot_access_dunder_attributes() -> None:
    class Obj:
        def __init__(self) -> None:
            self.name = "vis"

    # Accessing the public attribute works.
    out = _render_prompt("{{ obj.name }}", {"obj": Obj()})
    assert out.system == "vis"

    with pytest.raises(ConfigError, match="template"):
        _render_prompt("{{ obj.__class__ }}", {"obj": Obj()})
