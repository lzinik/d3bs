"""Per-stage prompt re-render tests.

Proves the load-bearing behavior: each LLM stage runs with a prompt that
reflects its live stage inputs (including upstream stages' outputs) —
not the placeholder values the orchestrator used for the initial render.
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from typing import Any

import pytest

from d3bs.core import stage_runner as sr
from d3bs.core.agent_loader import load_agent
from d3bs.core.pipeline import StageSpec
from d3bs.core.stage_runner import DefaultStageRunner
from d3bs.core.tool_server import ToolCallCapture, build_tool_server


def _result_msg() -> Any:
    from claude_agent_sdk import ResultMessage

    return ResultMessage(
        subtype="end_turn",
        duration_ms=1,
        duration_api_ms=1,
        is_error=False,
        num_turns=1,
        session_id="t",
        stop_reason="end_turn",
        total_cost_usd=0.0,
        usage=None,
        result=None,
        structured_output=None,
        model_usage=None,
        permission_denials=None,
        errors=None,
        uuid=None,
    )


# ---------- AgentSpec.render_with -----------------------------------------


def test_load_agent_populates_prompt_template() -> None:
    """After load_agent returns, the AgentSpec carries both a rendered prompt
    AND the original template so re-renders are possible."""
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "PROJ-1",
                "title": "initial",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        },
    )
    assert spec.prompt_template is not None
    assert "{{ ticket" in spec.prompt_template  # raw template
    assert "{{" not in spec.prompt  # rendered — no template markers remain
    # The rendered version used our initial parameters.
    assert "initial" in spec.prompt


def test_render_with_returns_fresh_spec_with_new_prompt() -> None:
    initial = {
        "ticket": {
            "id": "PROJ-1",
            "title": "initial",
            "body": "",
            "labels": [],
            "status": "Open",
        }
    }
    spec = load_agent("ticket_reader", parameters=initial)
    new = spec.render_with(
        {
            "ticket": {
                "id": "PROJ-1",
                "title": "NEW TITLE",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        }
    )
    # Original spec untouched.
    assert "initial" in spec.prompt
    assert "NEW TITLE" not in spec.prompt
    # New spec has re-rendered prompt.
    assert "NEW TITLE" in new.prompt
    # Template preserved on the new spec too.
    assert new.prompt_template == spec.prompt_template


def test_render_with_raises_on_missing_parameter() -> None:
    from d3bs.core.config import ConfigError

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
    )
    with pytest.raises(ConfigError, match="template"):
        # render_with is strict too — StrictUndefined catches typos.
        spec.render_with({})


# ---------- Stage runner uses live inputs, not placeholders ---------------


async def test_stage_runner_rerenders_with_live_inputs(monkeypatch) -> None:
    """The whole point of this feature: the prompt seen by the SDK reflects
    the stage's `inputs` dict, not whatever params the orchestrator passed
    to the initial `load_agent` call."""
    seen_prompts: list[str] = []

    async def fake_query(*, prompt, options) -> Any:  # noqa: ARG001
        seen_prompts.append(options.system_prompt)
        yield _result_msg()

    captured_ref: dict[str, ToolCallCapture] = {}

    def intercept_build(capture, sandbox, *, allowed_tools=None, **kw):
        captured_ref["cap"] = capture
        return build_tool_server(capture, sandbox, allowed_tools=allowed_tools, **kw)

    monkeypatch.setattr(sr, "build_tool_server", intercept_build)

    # Initial spec is rendered with stale data — the placeholder scenario.
    stale_params = {
        "ticket": {
            "id": "STALE",
            "title": "placeholder title",
            "body": "",
            "labels": [],
            "status": "Open",
        }
    }
    spec = load_agent("ticket_reader", parameters=stale_params)
    assert "placeholder title" in spec.prompt  # initial render used stale data

    # The runner is handed `inputs` with the REAL ticket (e.g. after
    # orchestrator fetched it). The prompt sent to the SDK must reflect this,
    # not the stale one.
    live_inputs = {
        "ticket": {
            "id": "REAL-1",
            "title": "actually fix login",
            "body": "real body",
            "labels": [],
            "status": "Open",
        }
    }
    runner = DefaultStageRunner(sdk_query=fake_query)
    await runner(
        StageSpec(id="ticket_reader", agent="ticket_reader"),
        spec,
        inputs=live_inputs,
        sandbox=None,
    )

    assert len(seen_prompts) == 1
    final_prompt = seen_prompts[0]
    # Live data is in the prompt the SDK saw.
    assert "REAL-1" in final_prompt
    assert "actually fix login" in final_prompt
    # Stale data is NOT there.
    assert "STALE" not in final_prompt
    assert "placeholder title" not in final_prompt


async def test_stage_runner_re_render_failure_is_graceful(monkeypatch) -> None:
    """If the caller's stage inputs don't cover the template's variables, we
    fail cleanly with a `failed` StageResult rather than raising."""
    async def fake_query(*, prompt, options):  # noqa: ARG001 — not reached
        yield _result_msg()
        return

    # implementer template references `ticket`, `context`, `workspace`.
    spec = load_agent(
        "implementer",
        parameters={
            "ticket": {"id": "X", "title": "t", "body": "", "url": None},
            "context": {
                "acceptance_criteria": [],
                "proposed_approach": "",
                "relevant_files": [],
            },
            "workspace": "/tmp/ws",
        },
    )

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(
        StageSpec(id="implementer", agent="implementer"),
        spec,
        inputs={},  # nothing — will fail StrictUndefined
        sandbox=None,
    )
    assert result.status == "failed"
    assert "re-render failed" in result.error
