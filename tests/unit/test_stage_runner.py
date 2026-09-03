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
from d3bs.core.sandbox import ExecResult, Sandbox
from d3bs.core.stage_runner import SDK_BUILTIN_TOOLS, DefaultStageRunner
from d3bs.core.tool_server import ToolCallCapture, build_tool_server


class _StubSandbox(Sandbox):
    """Minimal `Sandbox` double — enough to satisfy the guard-hook factories
    and `cwd=sandbox.workspace_path()`. Never actually execs anything since
    `sdk_query` is faked in every test."""

    async def start(self) -> str:
        return "cid"

    async def exec(self, command: str, timeout: float = 60.0, env=None) -> ExecResult:
        return ExecResult(0, "", "")

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "cid"

    async def destroy(self) -> None:
        pass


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


def _agent_spec(hooks: dict | None = None, tools: list[str] | None = None) -> AgentSpec:
    return AgentSpec(
        name="a",
        description="t",
        prompt="You are an agent.",
        tools=["Read"] if tools is None else tools,
        hooks=hooks or {},  # type: ignore[arg-type]
    )


# ---------- happy path + error paths ---------------------------------------


async def test_success_path_returns_ok_with_empty_outputs() -> None:
    async def fake_query(*, prompt: str, options) -> Any:
        yield _result_msg(is_error=False)

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

    assert result.status == "ok"
    # By default, outputs is clean (no assistant_text bloat). The stage
    # hasn't called any tools, so the dict is empty.
    assert result.outputs == {}


async def test_assistant_text_is_opt_in() -> None:
    """include_assistant_text=True must surface the LLM's free-form text."""

    async def fake_query(*, prompt, options):
        from claude_agent_sdk import AssistantMessage, TextBlock

        yield AssistantMessage(
            content=[TextBlock(text="thinking about it...")], model="x"
        )
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query, include_assistant_text=True)
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )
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

    async def slow_query(*, prompt, options):
        await asyncio.sleep(1.0)  # way past the timeout
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=slow_query)
    result = await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert result.status == "failed"
    assert "timeout_seconds" in result.error


async def test_no_agent_spec_returns_failed() -> None:
    async def fake_query(*, prompt, options):
        yield _result_msg()
        return

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), None, inputs={}, sandbox=None)

    assert result.status == "failed"
    assert "no agent" in result.error.lower()


async def test_sdk_query_raises_is_captured_as_failure() -> None:
    async def raising_query(*, prompt, options):
        raise RuntimeError("SDK exploded")
        yield  # pragma: no cover — unreachable, but makes it a generator

    runner = DefaultStageRunner(sdk_query=raising_query)
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

    assert result.status == "failed"
    assert "SDK exploded" in result.error


async def test_is_error_result_propagates_as_failure() -> None:
    async def fake_query(*, prompt, options):
        yield _result_msg(is_error=True)

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

    assert result.status == "failed"
    assert "SDK reported error" in result.error


async def test_hook_binding_error_without_sandbox_returns_failed() -> None:
    """An agent spec with a sandbox-required hook, but no sandbox, must fail
    cleanly at hook-binding time (not crash). Uses an empty tool list so
    the new sandbox-refusal check (item 4) doesn't preempt this path —
    the point here is specifically the declared-hook factory error."""
    spec = _agent_spec(
        hooks={
            "PreToolUse": [HookRef(match="Bash", handler="route_bash_to_sandbox")]
        },
        tools=[],
    )

    async def fake_query(*, prompt, options):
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
        hooks={"PreToolUse": [HookRef(match="X", handler="not_in_registry")]},
        tools=[],
    )

    async def fake_query(*, prompt, options):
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

    async def fake_query(*, prompt, options):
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
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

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

    async def fake_query(*, prompt, options):
        cap = captured_ref["cap"]
        cap.escalation = EscalationArgs(
            reason="asked to disable auth — refusing", severity="high"
        )
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

    assert result.status == "escalated"
    assert "disable auth" in result.outputs["escalation_reason"]
    assert result.outputs["escalation_severity"] == "high"


# ---------- options translation -------------------------------------------


async def test_options_pass_through_agent_spec_fields(monkeypatch) -> None:
    """Verify we actually pass through the fields we think we do."""
    seen_options: dict[str, Any] = {}

    async def fake_query(*, prompt: str, options) -> Any:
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
    await runner(_stage_spec(), spec, inputs={}, sandbox=_StubSandbox())

    assert seen_options["system_prompt"] == "You are specialized."
    assert seen_options["allowed_tools"] == ["Read", "Grep"]
    assert seen_options["model"] == "claude-haiku-4-5-20251001"
    assert seen_options["max_turns"] == 7
    # C2: "default" is the new baseline — bypassPermissions is no longer
    # the implicit permission model.
    assert seen_options["permission_mode"] == "default"


async def test_max_turns_defaults_when_agent_omits_max_iterations() -> None:
    """M3: max_turns=None used to mean genuinely unbounded — an agent
    that doesn't set max_iterations now gets the driver's default."""
    seen_options: dict[str, Any] = {}

    async def fake_query(*, prompt: str, options) -> Any:
        seen_options["max_turns"] = options.max_turns
        yield _result_msg()

    spec = AgentSpec(name="a", description="t", prompt="p", tools=[])
    runner = DefaultStageRunner(sdk_query=fake_query, default_max_turns=17)
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert seen_options["max_turns"] == 17


async def test_per_node_request_budget_clamps_max_turns() -> None:
    """A harder ceiling on top of max_iterations — the SDK gives this
    driver no lower-level attempt count to enforce directly, so it
    clamps the only lever available."""
    seen_options: dict[str, Any] = {}

    async def fake_query(*, prompt: str, options) -> Any:
        seen_options["max_turns"] = options.max_turns
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=[], max_iterations=100
    )
    runner = DefaultStageRunner(sdk_query=fake_query, per_node_request_budget=9)
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert seen_options["max_turns"] == 9


async def test_requests_made_reported_in_token_usage() -> None:
    """M3/17: even with no usage block, requests_made (the SDK's own
    turn count) is always reported."""

    async def fake_query(*, prompt, options):
        yield _result_msg()  # usage=None, num_turns=1

    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(
        _stage_spec(), _agent_spec(tools=[]), inputs={}, sandbox=None
    )
    assert result.status == "ok"
    assert result.token_usage == {"requests_made": 1}


async def test_deadline_already_passed_fails_without_querying() -> None:
    import time

    queried = False

    async def fake_query(*, prompt, options):
        nonlocal queried
        queried = True
        yield _result_msg()

    spec = AgentSpec(name="a", description="t", prompt="p", tools=[])
    runner = DefaultStageRunner(sdk_query=fake_query)
    inputs = {"__deadline__": time.time() - 10}
    result = await runner(_stage_spec(), spec, inputs=inputs, sandbox=None)
    assert result.status == "failed"
    assert "wall-clock deadline" in result.error
    assert queried is False


async def test_deadline_clamps_the_effective_timeout() -> None:
    import asyncio
    import time

    async def slow_query(*, prompt, options):
        await asyncio.sleep(1.0)
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=[], timeout_seconds=30.0
    )
    runner = DefaultStageRunner(sdk_query=slow_query)
    inputs = {"__deadline__": time.time() + 0.05}
    result = await runner(_stage_spec(), spec, inputs=inputs, sandbox=None)
    assert result.status == "failed"
    assert "timeout_seconds=" in result.error


async def test_default_model_used_when_spec_has_none(monkeypatch) -> None:
    seen_model: dict[str, Any] = {}

    async def fake_query(*, prompt, options) -> Any:
        seen_model["model"] = options.model
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=[], model=None
    )

    runner = DefaultStageRunner(sdk_query=fake_query, default_model="opus-x")
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)
    assert seen_model["model"] == "opus-x"


# ---------- C2: deny-by-default permission model ----------------------------


async def test_disallowed_tools_is_builtins_minus_whitelist() -> None:
    """`disallowed_tools` must be every known SDK builtin the agent did NOT
    whitelist — the primary C2 enforcement point."""
    seen: dict[str, Any] = {}

    async def fake_query(*, prompt, options):
        seen["disallowed_tools"] = options.disallowed_tools
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=["Read", "Grep"], hooks={}
    )
    runner = DefaultStageRunner(sdk_query=fake_query)
    await runner(_stage_spec(), spec, inputs={}, sandbox=_StubSandbox())

    assert set(seen["disallowed_tools"]) == SDK_BUILTIN_TOOLS - {"Read", "Grep"}
    # Never disallows a tool that was never a builtin in the first place.
    assert "Bash" in seen["disallowed_tools"]
    assert "Read" not in seen["disallowed_tools"]


async def test_default_permission_mode_is_default() -> None:
    seen: dict[str, Any] = {}

    async def fake_query(*, prompt, options):
        seen["permission_mode"] = options.permission_mode
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query)
    spec = AgentSpec(name="a", description="t", prompt="p", tools=[])
    await runner(_stage_spec(), spec, inputs={}, sandbox=None)

    assert seen["permission_mode"] == "default"


async def test_can_use_tool_allows_whitelisted_denies_others() -> None:
    """`can_use_tool` must allow a whitelisted tool call and deny one that
    isn't whitelisted (e.g. WebFetch, which the agent never listed)."""
    from claude_agent_sdk import PermissionResultAllow, PermissionResultDeny

    seen: dict[str, Any] = {}

    async def fake_query(*, prompt, options):
        seen["can_use_tool"] = options.can_use_tool
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=["Read", "Grep"], hooks={}
    )
    runner = DefaultStageRunner(sdk_query=fake_query)
    await runner(_stage_spec(), spec, inputs={}, sandbox=_StubSandbox())

    can_use_tool = seen["can_use_tool"]
    allow = await can_use_tool("Read", {"file_path": "/tmp/ws/x"}, object())
    assert isinstance(allow, PermissionResultAllow)

    deny = await can_use_tool("WebFetch", {"url": "https://evil.example"}, object())
    assert isinstance(deny, PermissionResultDeny)
    assert "WebFetch" in deny.message


async def test_notebook_edit_is_denied_unless_whitelisted() -> None:
    """NotebookEdit must be in `disallowed_tools` (and denied by
    `can_use_tool`) when the agent doesn't whitelist it — one of the
    finding's named unguarded tools."""
    seen: dict[str, Any] = {}

    async def fake_query(*, prompt, options):
        seen["disallowed_tools"] = options.disallowed_tools
        seen["can_use_tool"] = options.can_use_tool
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=["Read"], hooks={}
    )
    runner = DefaultStageRunner(sdk_query=fake_query)
    await runner(_stage_spec(), spec, inputs={}, sandbox=_StubSandbox())

    assert "NotebookEdit" in seen["disallowed_tools"]
    from claude_agent_sdk import PermissionResultDeny

    deny = await seen["can_use_tool"]("NotebookEdit", {}, object())
    assert isinstance(deny, PermissionResultDeny)


async def test_structural_hooks_injected_for_bash_with_empty_declared_hooks() -> None:
    """An agent whitelisting Bash with `hooks: {}` (exactly what
    `PUT /api/agents` stores for a UI-edited agent) must still get
    `route_bash_to_sandbox` / `guard_file_tools_to_workspace` /
    `scrub_secrets` injected structurally."""
    seen: dict[str, Any] = {}

    async def fake_query(*, prompt, options):
        seen["hooks"] = options.hooks
        yield _result_msg()

    spec = AgentSpec(
        name="a", description="t", prompt="p", tools=["Bash"], hooks={}
    )
    runner = DefaultStageRunner(sdk_query=fake_query)
    await runner(_stage_spec(), spec, inputs={}, sandbox=_StubSandbox())

    hooks = seen["hooks"]
    pre_tool_use_matchers = hooks.get("PreToolUse", [])
    assert any(m.matcher == "Bash" for m in pre_tool_use_matchers)
    post_tool_use_matchers = hooks.get("PostToolUse", [])
    assert len(post_tool_use_matchers) >= 1  # scrub_secrets, always present


async def test_bash_without_sandbox_refuses_before_starting_sdk() -> None:
    """An agent whitelisting Bash but given no sandbox must fail cleanly
    WITHOUT ever invoking `sdk_query` — the SDK never starts."""
    called = False

    async def fake_query(*, prompt, options):
        nonlocal called
        called = True
        yield _result_msg()  # pragma: no cover — must not run

    spec = AgentSpec(
        name="danger", description="t", prompt="p", tools=["Bash"], hooks={}
    )
    runner = DefaultStageRunner(sdk_query=fake_query)
    result = await runner(_stage_spec(), spec, inputs={}, sandbox=None)

    assert called is False
    assert result.status == "failed"
    assert "danger" in result.error
    assert "workspace sandbox" in result.error
    assert "Bash" in result.error


# ===========================================================================
#  T2 (round-2 audit) — assistant_text is genuinely omitted (not just
#  empty) when a stage opts out, even when the LLM did emit reasoning text
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


async def test_t2_assistant_texts_not_collected_when_opt_out() -> None:
    async def fake_query(*, prompt, options):
        from claude_agent_sdk import AssistantMessage, TextBlock

        yield AssistantMessage(content=[TextBlock(text="hidden")], model="x")
        yield _result_msg()

    runner = DefaultStageRunner(sdk_query=fake_query, include_assistant_text=False)
    result = await runner(
        _stage_spec(), _agent_spec(tools=[]), inputs={}, sandbox=None
    )
    assert "assistant_text" not in result.outputs
