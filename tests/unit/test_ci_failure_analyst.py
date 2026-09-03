"""ci_failure_analyst builtin agent + its record_ci_diagnosis recorder."""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

import pytest
from pydantic import ValidationError

from d3bs.core.agent_loader import load_agent
from d3bs.core.tool_server import ToolCallCapture, build_tool_server
from d3bs.core.tools import CI_DIAGNOSIS_TOOL_NAME, CIDiagnosisArgs


def test_agent_loads_and_renders_check_payload() -> None:
    spec = load_agent(
        "ci_failure_analyst",
        parameters={
            "repo_path": "lzinik/d3bs",
            "mr_id": "7",
            "check": {"ci_status": "failed", "has_conflicts": True},
        },
    )
    assert spec.tools == [CI_DIAGNOSIS_TOOL_NAME]
    assert spec.hooks == {}  # zero-workspace agent: no sandbox hooks
    assert "lzinik/d3bs" in spec.prompt
    assert "has_conflicts" in spec.prompt
    assert spec.max_iterations == 8


def test_diagnosis_schema_rules() -> None:
    ok = CIDiagnosisArgs(
        summary="CI is red on this MR because the branch has merge conflicts.",
        likely_cause="merge conflicts",
        suggested_commands=["git rebase origin/main"],
        confidence="high",
    )
    assert ok.confidence == "high"
    with pytest.raises(ValidationError):
        CIDiagnosisArgs(summary="too short")
    with pytest.raises(ValidationError):
        CIDiagnosisArgs(summary="x" * 40, confidence="certain")  # type: ignore[arg-type]


async def test_recorder_registers_and_captures() -> None:
    capture = ToolCallCapture()
    mcp_servers, _ = build_tool_server(
        capture, sandbox=None, allowed_tools=[CI_DIAGNOSIS_TOOL_NAME]
    )
    from tests.unit.test_tool_server import _server_tool_names

    assert await _server_tool_names(mcp_servers) == ["record_ci_diagnosis"]
