"""Tests for the zero-config path and YAML overlay of built-in agents/pipelines.

These verify the user can run `load_agent("implementer", parameters={...})`
with no YAML on disk and get a working spec, and can override specific
fields by dropping a partial YAML file.
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from d3bs.agents import BUILTIN_AGENTS
from d3bs.core.agent_loader import load_agent
from d3bs.core.config import ConfigError
from d3bs.core.pipeline import load_pipeline
from d3bs.pipelines import BUILTIN_PIPELINES

# ---------- built-in agents: zero-config path -------------------------------


def test_builtin_registry_has_expected_agents() -> None:
    assert set(BUILTIN_AGENTS) == {
        "ticket_reader",
        "context_gatherer",
        "implementer",
        "mr_author",
        "comment_handler",
        "ci_failure_analyst",
    }


def test_load_agent_zero_config_ticket_reader() -> None:
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "PROJ-1",
                "title": "Fix login",
                "body": "Users see timeout",
                "labels": ["bug"],
                "status": "Open",
            }
        },
    )
    assert spec.name == "ticket_reader"
    # H6: the ticket id is trusted structural metadata and stays in the
    # system prompt; the title/body are untrusted Jira content and are
    # fenced into the user turn instead (see agent_loader.RenderedPrompt).
    assert "PROJ-1" in spec.prompt
    assert "Fix login" not in spec.prompt
    assert "Fix login" in spec.user_turn
    assert '<untrusted source="jira ticket" id="PROJ-1">' in spec.user_turn
    # Only the analysis tool is whitelisted — no code-editing.
    assert spec.tools == ["mcp__d3bs__record_ticket_analysis"]


def test_load_agent_zero_config_implementer() -> None:
    spec = load_agent(
        "implementer",
        parameters={
            "ticket": {"id": "PROJ-2", "title": "t", "body": "b", "url": None},
            "context": {
                "acceptance_criteria": ["must not timeout"],
                "proposed_approach": "Edit auth middleware.",
                "relevant_files": ["/workspace/src/auth.py"],
            },
            "workspace": "/workspace",
        },
    )
    # Implementer has code-editing tools AND the escalation path.
    assert "Edit" in spec.tools
    assert "Bash" in spec.tools
    assert "mcp__d3bs__run_tests" in spec.tools
    assert "mcp__d3bs__record_escalation_decision" in spec.tools
    # Sandbox hooks pre-wired.
    assert "PreToolUse" in spec.hooks
    matchers = [h.match for h in spec.hooks["PreToolUse"]]
    assert "Bash" in matchers


def test_load_agent_unknown_name_raises() -> None:
    with pytest.raises(ConfigError, match="No built-in agent"):
        load_agent("does_not_exist", parameters={})


def test_load_agent_missing_override_file_falls_back_to_defaults(tmp_path: Path) -> None:
    """A path that doesn't exist must NOT error — we just use defaults."""
    nope = tmp_path / "nothing.yaml"
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "PROJ-1",
                "title": "t",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        },
        override_yaml=nope,
    )
    assert spec.name == "ticket_reader"


# ---------- YAML overlay: replace scalar field -----------------------------


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(text).lstrip())
    return path


def test_overlay_replaces_model(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "implementer.yaml",
        """
        model: claude-haiku-4-5-20251001
        """,
    )
    spec = load_agent(
        "implementer",
        parameters={
            "ticket": {"id": "X", "title": "t", "body": "", "url": None},
            "context": {
                "acceptance_criteria": [],
                "proposed_approach": "",
                "relevant_files": [],
            },
            "workspace": "/workspace",
        },
        override_yaml=yml,
    )
    # Scalar override takes effect.
    assert spec.model == "claude-haiku-4-5-20251001"
    # Everything else inherited — tools still include Bash.
    assert "Bash" in spec.tools


def test_overlay_replaces_tools_list(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "ticket_reader.yaml",
        """
        tools:
          - mcp__d3bs__record_ticket_analysis
          - Read
        """,
    )
    spec = load_agent(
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
        override_yaml=yml,
    )
    # List is REPLACED, not merged. User wrote both tools; both are in output.
    assert spec.tools == ["mcp__d3bs__record_ticket_analysis", "Read"]


def test_overlay_inline_prompt_wins(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "ticket_reader.yaml",
        """
        prompt: "Custom prompt for {{ ticket.id }}."
        """,
    )
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "OVR-1",
                "title": "x",
                "body": "",
                "labels": [],
                "status": "O",
            }
        },
        override_yaml=yml,
    )
    assert spec.prompt == "Custom prompt for OVR-1."


def test_overlay_prompt_file_resolves_relative_to_yaml(tmp_path: Path) -> None:
    _write(tmp_path / "prompts" / "custom.md", "Custom body for {{ ticket.id }}.")
    yml = _write(
        tmp_path / "ticket_reader.yaml",
        """
        prompt_file: prompts/custom.md
        """,
    )
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "PF-1",
                "title": "x",
                "body": "",
                "labels": [],
                "status": "O",
            }
        },
        override_yaml=yml,
    )
    assert spec.prompt == "Custom body for PF-1."


def test_overlay_with_both_prompt_and_file_is_rejected(tmp_path: Path) -> None:
    _write(tmp_path / "prompts" / "x.md", "x")
    yml = _write(
        tmp_path / "ticket_reader.yaml",
        """
        prompt: "inline"
        prompt_file: prompts/x.md
        """,
    )
    with pytest.raises(ConfigError, match="both"):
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
            override_yaml=yml,
        )


def test_hooks_overlay_merges_per_event(tmp_path: Path) -> None:
    """Hooks merge per-event — override's PreToolUse replaces built-in's only for that event."""
    yml = _write(
        tmp_path / "implementer.yaml",
        """
        hooks:
          PostToolUse:
            - match: ".*"
              handler: scrub_secrets
        """,
    )
    spec = load_agent(
        "implementer",
        parameters={
            "ticket": {"id": "X", "title": "t", "body": "", "url": None},
            "context": {
                "acceptance_criteria": [],
                "proposed_approach": "",
                "relevant_files": [],
            },
            "workspace": "/workspace",
        },
        override_yaml=yml,
    )
    # Built-in PreToolUse hooks retained.
    assert "PreToolUse" in spec.hooks
    # New PostToolUse event added.
    assert "PostToolUse" in spec.hooks
    assert spec.hooks["PostToolUse"][0].handler == "scrub_secrets"


# ---------- built-in pipelines ---------------------------------------------


def test_builtin_pipelines_registry_has_solve_ticket() -> None:
    assert "solve_ticket" in BUILTIN_PIPELINES


def test_load_pipeline_zero_config() -> None:
    spec = load_pipeline("solve_ticket")
    assert spec.name == "solve_ticket"
    stage_ids = [s.id for s in spec.stages]
    # Order is important. `diff_capture` was added between `implementer`
    # and `validator` so mr_author has a real diff to reason about; see
    # src/d3bs/core/runners/diff_capture.py for the rationale.
    assert stage_ids == [
        "ticket_reader",
        "context_gatherer",
        "implementer",
        "diff_capture",
        "validator",
        "mr_author",
    ]
    # Every stage that inspects the working tree needs the sandbox.
    by_id = {s.id: s for s in spec.stages}
    assert by_id["implementer"].needs_sandbox is True
    assert by_id["context_gatherer"].needs_sandbox is True
    assert by_id["diff_capture"].needs_sandbox is True
    assert by_id["validator"].needs_sandbox is True


def test_load_pipeline_unknown_name_raises() -> None:
    with pytest.raises(ConfigError, match="No built-in pipeline"):
        load_pipeline("nope")


def test_load_pipeline_yaml_override_replaces_stages(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "solve_ticket.yaml",
        """
        stages:
          - id: only_reader
            agent: ticket_reader
            inputs:
              ticket: $event.ticket
            outputs: [summary]
        """,
    )
    spec = load_pipeline("solve_ticket", override_yaml=yml)
    assert [s.id for s in spec.stages] == ["only_reader"]


def test_load_pipeline_missing_override_falls_back_to_default(tmp_path: Path) -> None:
    nope = tmp_path / "nothing.yaml"
    spec = load_pipeline("solve_ticket", override_yaml=nope)
    # Default pipeline: ticket_reader, context_gatherer, implementer,
    # diff_capture, validator, mr_author — six stages. See
    # `test_load_pipeline_zero_config` above for the authoritative list.
    assert len(spec.stages) == 6
