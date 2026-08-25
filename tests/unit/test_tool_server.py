"""Unit tests for tool_server's ToolCallCapture and tool factories.

These exercise the tool functions directly (bypassing the SDK MCP server
wrapper). What matters for correctness: (a) Pydantic validates tool args,
(b) the capture object accumulates the right outputs, (c) escalation
terminates cleanly, (d) run_tests routes into the sandbox.
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from typing import Any

from d3bs.core.sandbox import ExecResult, Sandbox
from d3bs.core.tool_server import (
    ToolCallCapture,
    _make_comment_decision_tool,
    _make_context_tool,
    _make_escalation_tool,
    _make_mr_metadata_tool,
    _make_run_tests_tool,
    _make_ticket_analysis_tool,
)


async def _invoke(sdk_tool: Any, args: dict[str, Any]) -> dict[str, Any]:
    """Invoke an SdkMcpTool directly.

    The SDK's `@tool` decorator returns an `SdkMcpTool`; tests don't need
    the full MCP wire format, so we call its handler directly via its
    `handler` attr (or `.invoke`, whichever the SDK exposes).
    """
    # The SDK stores the handler; invoke whichever attribute exists.
    for attr in ("handler", "invoke", "func", "_handler"):
        if hasattr(sdk_tool, attr):
            candidate = getattr(sdk_tool, attr)
            if callable(candidate):
                return await candidate(args)
    raise AssertionError(
        "SdkMcpTool has no recognized invoke attribute: "
        f"{dir(sdk_tool)}"
    )


# ---------- ticket_analysis ------------------------------------------------


async def test_ticket_analysis_captures_outputs() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_ticket_analysis_tool(cap)
    resp = await _invoke(
        tool_fn,
        {
            "summary": "Fix login timeout",
            "acceptance_criteria": ["tests pass", "users don't see timeout"],
            "entities": ["auth_middleware.py"],
            "requires_human": False,
            "requires_human_reason": "",
        },
    )
    assert resp.get("is_error", False) is False
    assert cap.outputs["summary"] == "Fix login timeout"
    assert cap.outputs["acceptance_criteria"] == [
        "tests pass",
        "users don't see timeout",
    ]
    assert cap.outputs["entities"] == ["auth_middleware.py"]
    assert cap.outputs["requires_human"] is False
    # Audit log records the call.
    assert len(cap.tool_calls) == 1
    assert cap.tool_calls[0]["tool"] == "record_ticket_analysis"


async def test_ticket_analysis_validation_error() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_ticket_analysis_tool(cap)
    resp = await _invoke(
        tool_fn,
        {
            # missing required `summary` field
            "acceptance_criteria": [],
            "entities": [],
            "requires_human": False,
            "requires_human_reason": "",
        },
    )
    assert resp.get("is_error") is True
    # Nothing captured because validation failed.
    assert cap.outputs == {}


# ---------- context --------------------------------------------------------


async def test_context_captures_outputs() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_context_tool(cap)
    await _invoke(
        tool_fn,
        {
            "relevant_files": ["/workspace/a.py", "/workspace/b.py"],
            "repo_map_excerpt": "auth → middleware",
            "proposed_approach": "Edit a.py to fix the timeout.",
            "enriched_description": (
                "x" * 250
            ),  # satisfies the 200-char minimum validator
            "architectural_pattern": "Middleware registered in app.py:42",
            "in_scope": [
                {"task": "Edit a.py to fix timeout", "reason": "", "suggested_owner": ""}
            ],
            "out_of_scope": [],
            "requires_human": False,
            "requires_human_reason": "",
        },
    )
    assert cap.outputs["relevant_files"] == ["/workspace/a.py", "/workspace/b.py"]
    assert cap.outputs["proposed_approach"].startswith("Edit a.py")
    assert len(cap.outputs["in_scope"]) == 1


async def test_context_tool_rejects_plan_without_scope_split() -> None:
    """Validator should reject a proposed_approach without in_scope/out_of_scope."""
    cap = ToolCallCapture()
    tool_fn = _make_context_tool(cap)
    resp = await _invoke(
        tool_fn,
        {
            "relevant_files": [],
            "repo_map_excerpt": "",
            "proposed_approach": "Edit a.py",  # non-empty plan
            "enriched_description": "",
            "in_scope": [],  # but no scope split
            "out_of_scope": [],
            "requires_human": False,
            "requires_human_reason": "",
        },
    )
    # Validation error payload, not a happy path.
    assert resp.get("is_error") is True
    # The agent should see the corrective message.
    text = resp["content"][0]["text"]
    assert "in_scope" in text or "out_of_scope" in text


async def test_context_tool_rejects_requires_human_with_nonempty_in_scope() -> None:
    """requires_human=true must come with empty in_scope."""
    cap = ToolCallCapture()
    tool_fn = _make_context_tool(cap)
    resp = await _invoke(
        tool_fn,
        {
            "relevant_files": [],
            "repo_map_excerpt": "",
            "proposed_approach": "",
            "enriched_description": "",
            "in_scope": [{"task": "doable thing"}],
            "out_of_scope": [],
            "requires_human": True,
            "requires_human_reason": "too hard",
        },
    )
    assert resp.get("is_error") is True
    assert "requires_human" in resp["content"][0]["text"]


# ---------- mr_metadata ----------------------------------------------------


async def test_mr_metadata_captures_outputs() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_mr_metadata_tool(cap)
    # `branch_name` and `commit_message` are now required on MRMetadataArgs
    # (mr_author-owned-branch refactor — see MRMetadataArgs docstring).
    # Both are regex-validated; we supply values that satisfy the
    # Conventional-Commits rules and the `d3bs/` branch-prefix rule.
    await _invoke(
        tool_fn,
        {
            "title": "Fix login timeout",
            "body": "## Summary\nFoo.\n",
            "branch_name": "d3bs/fix-proj-1-login-timeout",
            "commit_message": "fix(proj-1): restore 30s login timeout",
            "labels": ["d3bs", "bug"],
            "draft": False,
        },
    )
    assert cap.outputs["title"] == "Fix login timeout"
    assert cap.outputs["branch_name"] == "d3bs/fix-proj-1-login-timeout"
    assert cap.outputs["commit_message"] == "fix(proj-1): restore 30s login timeout"
    assert cap.outputs["draft"] is False
    assert "d3bs" in cap.outputs["labels"]


async def test_mr_metadata_rejects_bad_branch_name() -> None:
    """The regex on MRMetadataArgs.branch_name should reject inputs that
    don't start with `d3bs/` or contain invalid characters. The tool
    must surface a bullet-list validation error to the LLM so it can
    correct and retry.
    """
    cap = ToolCallCapture()
    tool_fn = _make_mr_metadata_tool(cap)
    result = await _invoke(
        tool_fn,
        {
            "title": "Fix",
            "body": "…",
            "branch_name": "feature/abc-928-add-thing",  # missing d3bs/
            "commit_message": "fix(abc-928): add thing",
            "labels": ["d3bs"],
            "draft": False,
        },
    )
    # Tool returns a CallToolResult-shaped dict with is_error=True on
    # validation failures (see `_err` in tool_server.py). cap.outputs must
    # NOT have been populated.
    assert "branch_name" not in cap.outputs
    assert result.get("is_error") is True


async def test_mr_metadata_rejects_bad_commit_message() -> None:
    """The Conventional Commits regex must reject plain English subjects,
    past-tense verbs that don't match any known type, and subjects >72 chars.
    """
    cap = ToolCallCapture()
    tool_fn = _make_mr_metadata_tool(cap)
    result = await _invoke(
        tool_fn,
        {
            "title": "Fix",
            "body": "…",
            "branch_name": "d3bs/fix-proj-1-login",
            "commit_message": "Fix login bug",  # no type prefix
            "labels": ["d3bs"],
            "draft": False,
        },
    )
    assert "commit_message" not in cap.outputs
    assert result.get("is_error") is True


# ---------- comment_decision (multiple allowed) ------------------------------


async def test_comment_decision_accumulates_decisions() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_comment_decision_tool(cap)

    await _invoke(
        tool_fn,
        {
            "comment_id": "100",
            "classification": "code_change",
            "reply_body": "",
            "code_change_summary": "Rename variable `foo` to `bar`.",
        },
    )
    await _invoke(
        tool_fn,
        {
            "comment_id": "101",
            "classification": "question",
            "reply_body": "Yes, this intentionally runs after X.",
            "code_change_summary": "",
        },
    )

    decisions = cap.outputs["decisions"]
    assert len(decisions) == 2
    assert decisions[0]["classification"] == "code_change"
    assert decisions[1]["classification"] == "question"


async def test_comment_decision_rejects_invalid_classification() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_comment_decision_tool(cap)
    resp = await _invoke(
        tool_fn,
        {
            "comment_id": "1",
            "classification": "totally_bogus",
            "reply_body": "",
            "code_change_summary": "",
        },
    )
    assert resp.get("is_error") is True
    assert "decisions" not in cap.outputs


# ---------- escalation -----------------------------------------------------


async def test_escalation_sets_capture_field() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_escalation_tool(cap)
    await _invoke(
        tool_fn,
        {
            "reason": "safety: asked to disable auth",
            "severity": "high",
        },
    )
    assert cap.escalation is not None
    assert cap.escalation.reason.startswith("safety")
    assert cap.escalation.severity == "high"


async def test_escalation_bad_severity_rejected() -> None:
    cap = ToolCallCapture()
    tool_fn = _make_escalation_tool(cap)
    resp = await _invoke(
        tool_fn, {"reason": "oops", "severity": "catastrophic"}
    )
    assert resp.get("is_error") is True
    assert cap.escalation is None


# ---------- run_tests ------------------------------------------------------


class _FakeSandbox(Sandbox):
    """Minimum Sandbox that records exec calls."""

    def __init__(
        self, *, default_output: ExecResult | None = None
    ) -> None:
        self.calls: list[str] = []
        self._default = default_output or ExecResult(0, "all tests passed\n", "")

    async def start(self) -> str:
        return "cid"

    async def exec(self, command: str, timeout: float = 60.0, env=None) -> ExecResult:  # noqa: ARG002
        self.calls.append(command)
        # Simple routing: `ls ...` returns blank (nothing detected) so the
        # fallback `pytest -q` kicks in; the actual test command then returns
        # the default.
        if command.startswith("ls ") or command.startswith("grep "):
            return ExecResult(0, "", "")
        return self._default

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "cid"

    async def destroy(self) -> None:
        pass


async def test_run_tests_uses_override_command() -> None:
    ToolCallCapture()  # unused but required by signature
    sandbox = _FakeSandbox()
    tool_fn = _make_run_tests_tool(sandbox)
    await _invoke(tool_fn, {"command": "pytest tests/foo", "timeout_seconds": 30.0})
    # The override must be the exact command the sandbox saw.
    assert sandbox.calls[-1] == "pytest tests/foo"


async def test_run_tests_auto_detects_pytest_default() -> None:
    cap = ToolCallCapture()  # noqa: F841 — unused in this path
    sandbox = _FakeSandbox()
    tool_fn = _make_run_tests_tool(sandbox)
    await _invoke(tool_fn, {"command": "", "timeout_seconds": 30.0})
    # First call is the `ls ...` detection; subsequent is the test command.
    # With empty stdout from detection, fallback is `pytest -q`.
    assert any("pytest" in c for c in sandbox.calls)


async def test_run_tests_reports_failure() -> None:
    cap = ToolCallCapture()  # noqa: F841
    sandbox = _FakeSandbox(default_output=ExecResult(1, "", "FAILED test.py::foo"))
    tool_fn = _make_run_tests_tool(sandbox)
    resp = await _invoke(tool_fn, {"command": "pytest", "timeout_seconds": 10.0})
    # The SDK tool wraps structured data in the content text as JSON.
    import json

    text = resp["content"][0]["text"]
    payload = json.loads(text)
    assert payload["passed"] is False
    assert payload["exit_code"] == 1
    assert "FAILED" in payload["stderr_tail"]
