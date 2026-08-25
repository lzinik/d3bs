"""Unit tests for DefaultStageRunner.

These inject a fake `sdk_query` so nothing touches the real Claude SDK
runtime, no network, no tokens consumed. The `build_tool_server` call is
intercepted so tests can observe (and mutate) the per-stage capture and
simulate what the LLM would do via tool calls.
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from typing import Any

from claude_agent_sdk import ResultMessage

from d3bs.core import stage_runner as sr
from d3bs.core.agent_loader import AgentSpec, HookRef
from d3bs.core.pipeline import StageSpec
from d3bs.core.stage_runner import DefaultStageRunner
from d3bs.core.tool_server import ToolCallCapture, build_tool_server


def _result_msg(is_error: bool = False) -> ResultMessage:
    return ResultMessage(
        subtype="end_turn",
        duration_ms=100,
        duration_api_ms=50,
        is_error=is_error,
        num_turns=1,
        session_id="test-session",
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


def _stage_spec(stage_id: str = "s") -> StageSpec:
    return StageSpec(id=stage_id, agent="a")


def _agent_spec(hooks: dict | None = None) -> AgentSpec:
    return AgentSpec(
        name="a",
        description="t",
        prompt="You are an agent.",
        tools=["Read"],
        hooks=hooks or {},  # type: ignore[arg-type]
    )


# ---------- happy path + error paths ---------------------------------------


async def test_success_path_returns_ok_with_empty_outputs() -> None:
    async def fake_query(*, prompt: str, options) -> Any:  # noqa: ARG001
        yield _result_msg(is_error=False)

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)

    assert result.status == "ok"
    # By default, outputs is clean (no assistant_text bloat). The stage
    # hasn't called any tools, so the dict is empty.
    assert result.outputs == {}


async def test_assistant_text_is_opt_in() -> None:
    """include_assistant_text=True must surface the LLM's free-form text."""

    async def fake_query(*, prompt, options):  # noqa: ARG001
        from claude_agent_sdk import AssistantMessage, TextBlock

        yield AssistantMessage(
            content=[TextBlock(text="thinking about it...")], model="x"
        )
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query, include_assistant_text=True)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)
    assert "thinking about it" in result.outputs["assistant_text"]


async def test_timeout_from_agent_spec_fails_cleanly() -> None:
    """spec.timeout_seconds triggers asyncio timeout → StageResult.failed."""
    import asyncio

    spec = AgentSpec(
        name="slow",
        description="t",
        prompt="p",
        tools=[],
        timeout_seconds=0.05,  # 50ms
    )

    async def slow_query(*, prompt, options):  # noqa: ARG001
        await asyncio.sleep(1.0)  # way past the timeout
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=slow_query)
    result = await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert result.status == "failed"
    assert "timeout_seconds" in result.error


async def test_no_agent_spec_returns_failed() -> None:
    async def fake_query(*, prompt, options):  # noqa: ARG001
        yield _result_msg()
        return

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), None, inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "no agent" in result.error.lower()


async def test_sdk_query_raises_is_captured_as_failure() -> None:
    async def raising_query(*, prompt, options):  # noqa: ARG001
        raise RuntimeError("SDK exploded")
        yield  # pragma: no cover — unreachable, but makes it a generator

    runner = DefaultStageRunner(sdk_query=raising_query)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "SDK exploded" in result.error


async def test_is_error_result_propagates_as_failure() -> None:
    async def fake_query(*, prompt, options):  # noqa: ARG001
        yield _result_msg(is_error=True)

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "SDK reported error" in result.error


async def test_hook_binding_error_without_sandbox_returns_failed() -> None:
    """An agent spec with a sandbox-required hook, but no sandbox, must fail
    cleanly at hook-binding time (not crash)."""
    spec = _agent_spec(
        hooks={
            "PreToolUse": [HookRef(match="Bash", handler="route_bash_to_sandbox")]
        }
    )

    async def fake_query(*, prompt, options):  # noqa: ARG001 — not reached
        yield _result_msg()
        return

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), spec, inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "hook binding failed" in result.error
    # Handler factory's error message is embedded in the wrapper.
    assert "requires a sandbox" in result.error


async def test_unknown_handler_name_is_rejected() -> None:
    spec = _agent_spec(
        hooks={"PreToolUse": [HookRef(match="X", handler="not_in_registry")]}
    )

    async def fake_query(*, prompt, options):  # noqa: ARG001
        yield _result_msg()
        return

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), spec, inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "Unknown hook handler" in result.error


# ---------- capture integration (the load-bearing behavior) ----------------


async def test_tool_call_capture_flows_into_stage_result(monkeypatch) -> None:
    """When the LLM calls a record_* tool, its output shows up in StageResult."""
    captured_ref: dict[str, ToolCallCapture] = {}

    def intercept_build(capture, sandbox, *, allowed_tools=None, **kw):
        captured_ref["cap"] = capture
        return build_tool_server(capture, sandbox, allowed_tools=allowed_tools, **kw)

    monkeypatch.setattr(sr, "build_tool_server", intercept_build)

    async def fake_query(*, prompt, options):  # noqa: ARG001
        # Simulate the LLM having just called record_ticket_analysis — the
        # SDK would normally route that through our tool server; here we
        # write directly into the capture the runner made.
        cap = captured_ref["cap"]
        cap.outputs.update(
            {
                "summary": "fixed",
                "acceptance_criteria": ["tests pass"],
                "entities": [],
                "requires_human": False,
                "requires_human_reason": "",
            }
        )
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)

    assert result.status == "ok"
    assert result.outputs["summary"] == "fixed"
    assert result.outputs["acceptance_criteria"] == ["tests pass"]


async def test_escalation_captured_terminates_stage_as_escalated(monkeypatch) -> None:
    """record_escalation_decision → StageResult(status='escalated')."""
    from d3bs.core.tools import EscalationArgs

    captured_ref: dict[str, ToolCallCapture] = {}

    def intercept_build(capture, sandbox, *, allowed_tools=None, **kw):
        captured_ref["cap"] = capture
        return build_tool_server(capture, sandbox, allowed_tools=allowed_tools, **kw)

    monkeypatch.setattr(sr, "build_tool_server", intercept_build)

    async def fake_query(*, prompt, options):  # noqa: ARG001
        cap = captured_ref["cap"]
        cap.escalation = EscalationArgs(
            reason="asked to disable auth — refusing", severity="high"
        )
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), _agent_spec(), inputs={}, sandbox=None)

    assert result.status == "escalated"
    assert "disable auth" in result.outputs["escalation_reason"]
    assert result.outputs["escalation_severity"] == "high"


# ---------- options translation -------------------------------------------


async def test_options_pass_through_agent_spec_fields(monkeypatch) -> None:
    """Verify we actually pass through the fields we think we do."""
    seen_options: dict[str, Any] = {}

    async def fake_query(*, prompt: str, options) -> Any:  # noqa: ARG001
        seen_options["prompt"] = prompt
        seen_options["system_prompt"] = options.system_prompt
        seen_options["allowed_tools"] = options.allowed_tools
        seen_options["model"] = options.model
        seen_options["max_turns"] = options.max_turns
        seen_options["permission_mode"] = options.permission_mode
        yield _result_msg()

    spec = AgentSpec(
        name="a",
        description="t",
        prompt="You are specialized.",
        tools=["Read", "Grep"],
        model="claude-haiku-4-5-20251001",
        max_iterations=7,
        hooks={},
    )

    runner = DefaultStageRunner(
        sdk_query=fake_query,
        default_model="claude-sonnet-5",  # NOT used because spec has a model
    )
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)

    assert seen_options["system_prompt"] == "You are specialized."
    assert seen_options["allowed_tools"] == ["Read", "Grep"]
    assert seen_options["model"] == "claude-haiku-4-5-20251001"
    assert seen_options["max_turns"] == 7
    assert seen_options["permission_mode"] == "bypassPermissions"


async def test_default_model_used_when_spec_has_none(monkeypatch) -> None:
    seen_model: dict[str, Any] = {}

    async def fake_query(*, prompt, options) -> Any:  # noqa: ARG001
        seen_model["model"] = options.model
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=[], model=None
    )

    runner = DefaultStageRunner(sdk_query=fake_query, default_model="opus-x")
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert seen_model["model"] == "opus-x"
