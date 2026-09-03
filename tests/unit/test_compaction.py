"""Tests for PreCompact + Stop hooks in ``d3bs.core.stage_runner``.

Coverage:
  1. test_precompact_hook_returns_continue         — decision is "continue"
  2. test_precompact_hook_implementer_instructions — stage "implementer" → file-path text
  3. test_precompact_hook_unknown_stage_uses_default — unknown stage → default text
  4. test_token_usage_propagated_in_stage_result   — ResultMessage.usage → StageResult
  5. test_stop_hook_does_not_raise                 — stop hook returns {} without error
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from typing import Any

import pytest
from claude_agent_sdk import ResultMessage

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.pipeline import StageSpec
from d3bs.core.sandbox import ExecResult, Sandbox
from d3bs.core.stage_runner import (
    DefaultStageRunner,
    _make_precompact_hook,
    _stop_hook,
)

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# Helpers shared with test_stage_runner.py
# ---------------------------------------------------------------------------


def _result_msg(usage: dict | None = None) -> ResultMessage:
    return ResultMessage(
        subtype="end_turn",
        duration_ms=100,
        duration_api_ms=50,
        is_error=False,
        num_turns=1,
        session_id="test-session",
        stop_reason="end_turn",
        total_cost_usd=0.0,
        usage=usage,
        result=None,
        structured_output=None,
        model_usage=None,
        permission_denials=None,
        errors=None,
        uuid=None,
    )


def _stage_spec(stage_id: str = "test_stage") -> StageSpec:
    return StageSpec(id=stage_id, agent="a")


def _agent_spec() -> AgentSpec:
    return AgentSpec(
        name="a",
        description="t",
        prompt="You are an agent.",
        tools=["Read"],
        hooks={},  # type: ignore[arg-type]
    )


class _StubSandbox(Sandbox):
    """`Read` in the agent's whitelist now requires a bound sandbox (C2:
    the driver refuses to start otherwise) — a minimal double suffices
    since `sdk_query` is faked in every test here."""

    async def start(self) -> str:
        return "cid"

    async def exec(self, command: str, timeout: float = 60.0, env=None) -> ExecResult:  # noqa: ARG002
        return ExecResult(0, "", "")

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "cid"

    async def destroy(self) -> None:
        pass


# ---------------------------------------------------------------------------
# 1. PreCompact hook returns "continue"
# ---------------------------------------------------------------------------


async def test_precompact_hook_returns_continue() -> None:
    hook = _make_precompact_hook("some_stage")
    result = await hook({"trigger": "auto"}, None, None)
    assert result["decision"] == "continue"


# ---------------------------------------------------------------------------
# 2. Implementer stage gets file-path-specific instructions
# ---------------------------------------------------------------------------


async def test_precompact_hook_implementer_instructions() -> None:
    hook = _make_precompact_hook("implementer")
    result = await hook({"trigger": "manual"}, None, None)
    instructions = result.get("custom_instructions", "")
    # The implementer instructions must mention file paths.
    assert "file" in instructions.lower() or "path" in instructions.lower()
    # Should be specific enough to say "modified" or "modified files".
    assert "modif" in instructions.lower() or "modif" in instructions


# ---------------------------------------------------------------------------
# 3. Unknown stage falls back to default instructions
# ---------------------------------------------------------------------------


async def test_precompact_hook_unknown_stage_uses_default() -> None:
    hook = _make_precompact_hook("totally_unknown_stage_xyz")
    result = await hook({"trigger": "auto"}, None, None)
    instructions = result.get("custom_instructions", "")
    # Default text should mention "work" or "completed" generically.
    assert instructions  # non-empty
    assert result["decision"] == "continue"
    # Must NOT contain implementer-specific or context_gatherer-specific text.
    assert "full path" not in instructions.lower()


# ---------------------------------------------------------------------------
# 4. token_usage is propagated from ResultMessage.usage into StageResult
# ---------------------------------------------------------------------------


async def test_token_usage_propagated_in_stage_result() -> None:
    usage = {"input_tokens": 1234, "output_tokens": 567}

    async def fake_query(*, prompt: str, options: Any) -> Any:  # noqa: ARG001
        yield _result_msg(usage=usage)

    runner = DefaultStageRunner(sdk_query=fake_query)
    stage_result = await runner(
        _stage_spec(), _agent_spec(), inputs={}, sandbox=_StubSandbox()
    )

    assert stage_result.status == "ok"
    # M3/17: requests_made (the SDK's own turn count) is always added
    # alongside whatever usage the SDK reported.
    assert stage_result.token_usage == {**usage, "requests_made": 1}


# ---------------------------------------------------------------------------
# 5. Stop hook returns empty dict without raising
# ---------------------------------------------------------------------------


async def test_stop_hook_does_not_raise() -> None:
    result = await _stop_hook({"stop_hook_active": False}, None, None)
    assert result == {}
