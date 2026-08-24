"""SDK MCP tool server for d3bs.

This module assembles the six tools every agent in d3bs relies on and
exposes them as an in-process SDK MCP server (`mcp__d3bs__*`). The
tools come in two flavours:

  1. **Structured-return recorders** — `record_ticket_analysis`,
     `record_context`, `record_mr_metadata`, `record_comment_decision`,
     `record_escalation_decision`. These do NOT perform any side effects
     (no network, no file writes). They validate the LLM's output against
     a Pydantic schema and store it in a per-stage `ToolCallCapture`.
     The stage runner reads `captured.outputs` after `query()` returns and
     uses that as the stage's structured output. This keeps network effects
     in deterministic code, never under LLM control.

  2. **Executor** — `run_tests`. The only tool that performs real work.
     It executes a command inside the bound `Sandbox` and returns the
     structured outcome.

The server is built fresh per stage (via `build_tool_server(capture, sandbox)`)
so each call's tool functions close over their own capture / sandbox. This
keeps concurrent pipeline runs isolated without any global state.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from claude_agent_sdk import create_sdk_mcp_server, tool
from pydantic import BaseModel, ValidationError

from .sandbox import Sandbox
from .tools import (
    CI_DIAGNOSIS_TOOL_NAME,
    COMMENT_DECISION_TOOL_NAME,
    CONTEXT_TOOL_NAME,
    ESCALATION_TOOL_NAME,
    MR_METADATA_TOOL_NAME,
    RUN_TESTS_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
    CIDiagnosisArgs,
    CommentDecisionArgs,
    ContextArgs,
    EscalationArgs,
    MRMetadataArgs,
    RunTestsArgs,
    TicketAnalysisArgs,
)

_log = logging.getLogger(__name__)


# ----------------------------------------------------------------------------
#  Per-stage capture state
# ----------------------------------------------------------------------------


@dataclass
class ToolCallCapture:
    """Accumulates structured output from recorder tools during one stage run.

    Attributes:
      outputs: Merged dict of all structured fields the LLM set via recorder
        tools. Keys match the tool's argument names, so a stage listing
        `outputs: [summary, acceptance_criteria]` in its spec gets the
        corresponding fields here.
      escalation: Populated iff `record_escalation_decision` fires. The
        pipeline treats a non-None escalation as a terminal signal.
      tool_calls: Audit log of every recorder invocation with its raw args,
        useful for debugging and metrics.
    """

    outputs: dict[str, Any] = field(default_factory=dict)
    escalation: EscalationArgs | None = None
    tool_calls: list[dict[str, Any]] = field(default_factory=list)

    def record(self, tool_name: str, validated: BaseModel) -> None:
        """Merge a validated tool call into `outputs` and the audit log."""
        payload = validated.model_dump()
        self.outputs.update(payload)
        self.tool_calls.append({"tool": tool_name, "args": payload})


# ----------------------------------------------------------------------------
#  Tool response helpers
# ----------------------------------------------------------------------------


def _ok(message: str) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": message}]}


def _err(message: str) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": message}], "is_error": True}


def _validate(
    model: type[BaseModel], args: dict[str, Any]
) -> BaseModel | dict[str, Any]:
    """Validate args against `model`; return the model on success or an
    error-payload dict on failure.

    Errors are formatted as a bulleted list of `field: message` lines so the
    LLM can map each problem to the exact field it needs to fix. The raw
    Pydantic error dump was too noisy for the agent to parse reliably.
    """
    try:
        return model.model_validate(args)
    except ValidationError as e:
        lines: list[str] = []
        for err in e.errors(include_url=False)[:8]:
            loc = ".".join(str(x) for x in err.get("loc", ()))
            msg = err.get("msg", "")
            lines.append(f"- {loc}: {msg}" if loc else f"- {msg}")
        bullets = "\n".join(lines)
        return _err(
            "Invalid arguments — fix these and retry:\n"
            f"{bullets}\n\n"
            "Do NOT call with the same arguments again."
        )


# ----------------------------------------------------------------------------
#  Tool factories (one per tool, all close over `capture` and/or `sandbox`)
# ----------------------------------------------------------------------------


def _make_ticket_analysis_tool(capture: ToolCallCapture):
    @tool(
        "record_ticket_analysis",
        "Record the structured analysis of the ticket. Call exactly once and stop.",
        {
            "summary": str,
            "acceptance_criteria": list,
            "entities": list,
            "requires_human": bool,
            "requires_human_reason": str,
        },
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(TicketAnalysisArgs, args)
        if isinstance(result, dict):
            return result  # validation error payload
        capture.record("record_ticket_analysis", result)
        return _ok("Analysis recorded.")

    return impl


def _make_context_tool(capture: ToolCallCapture):
    # NOTE on the schema below: the `@tool` SDK helper declares the argument
    # SHAPE to the LLM — i.e. what fields may be passed. The detailed
    # VALIDATION rules (type_task Literal enum, regex on branch names, 200+
    # char minimum on enriched_description, scope-split discipline, etc.)
    # live on the Pydantic model (`ContextArgs`) and fire inside `_validate`.
    # Keeping the split here means:
    #   - The SDK schema stays small (fewer tokens in the tool-spec prompt).
    #   - All semantic rules are one place (the model) and are covered by
    #     unit tests against the model directly.
    @tool(
        "record_context",
        (
            "Record the gathered repo context. Call exactly once and stop. "
            "See the system prompt for field-by-field guidance; this schema "
            "shows only what the tool accepts."
        ),
        {
            # `task_type` feeds the branch prefix + commit subject; keep it
            # accurate. Defaults to 'chore' if omitted, but the prompt pushes
            # hard against defaulting.
            "task_type": str,
            "relevant_files": list,
            "architectural_pattern": str,
            "enriched_description": str,
            "repo_map_excerpt": str,
            "proposed_approach": str,
            "in_scope": list,
            "out_of_scope": list,
            "requires_human": bool,
            "requires_human_reason": str,
        },
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(ContextArgs, args)
        if isinstance(result, dict):
            return result
        capture.record("record_context", result)
        return _ok("Context recorded.")

    return impl


def _make_mr_metadata_tool(capture: ToolCallCapture):
    # As with record_context above, the SDK `@tool` schema lists the FIELDS
    # only. Structural rules live on `MRMetadataArgs`:
    #   - branch_name must match `^d3bs/[a-z0-9][a-z0-9._/-]{0,79}$`
    #   - commit_message must match the Conventional Commits regex and be
    #     ≤72 chars, single line
    #   - title ≤140 chars, body is free-form Markdown
    # Validation errors are formatted as a bulleted list and returned to the
    # LLM so it can correct and retry without guessing.
    @tool(
        "record_mr_metadata",
        (
            "Record the MR's title, body, branch_name, commit_message, "
            "labels, draft flag, and optional follow_up_comment. Call once "
            "and stop. See the system prompt for the required format of "
            "`branch_name` (d3bs/... prefix) and `commit_message` "
            "(Conventional Commits, ≤72 chars)."
        ),
        {
            "title": str,
            "body": str,
            "branch_name": str,
            "commit_message": str,
            "labels": list,
            "draft": bool,
            "follow_up_comment": str,
        },
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(MRMetadataArgs, args)
        if isinstance(result, dict):
            return result
        capture.record("record_mr_metadata", result)
        return _ok("MR metadata recorded.")

    return impl


def _make_comment_decision_tool(capture: ToolCallCapture):
    @tool(
        "record_comment_decision",
        (
            "Record your decision for one review comment: classification + reply "
            "text or code_change summary. Call once per comment."
        ),
        {
            "comment_id": str,
            "classification": str,  # Literal enforced by Pydantic
            "reply_body": str,
            "code_change_summary": str,
        },
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(CommentDecisionArgs, args)
        if isinstance(result, dict):
            return result
        # _validate returns the validated CommentDecisionArgs instance; this
        # assert narrows the BaseModel return to the specific subclass so
        # mypy permits attribute access below.
        assert isinstance(result, CommentDecisionArgs)
        # Multiple reply decisions can stack; keep them as a list under `decisions`.
        decisions = capture.outputs.setdefault("decisions", [])
        decisions.append(result.model_dump())
        capture.tool_calls.append(
            {"tool": "record_comment_decision", "args": result.model_dump()}
        )
        return _ok(f"Decision recorded for comment {result.comment_id}.")

    return impl


def _make_escalation_tool(capture: ToolCallCapture):
    @tool(
        "record_escalation_decision",
        (
            "Pause the pipeline and escalate to a human. Use ONLY when you "
            "cannot safely proceed (see the system prompt for criteria). Stops "
            "the current stage immediately."
        ),
        {"reason": str, "severity": str},
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(EscalationArgs, args)
        if isinstance(result, dict):
            return result
        # Narrow BaseModel to EscalationArgs for typed attribute access.
        assert isinstance(result, EscalationArgs)
        capture.escalation = result
        capture.tool_calls.append(
            {"tool": "record_escalation_decision", "args": result.model_dump()}
        )
        return _ok(
            f"Escalation recorded (severity={result.severity}). Stop tool use now."
        )

    return impl


# S5: `run_tests.command` must start with one of these tokens. Anything else
# is rejected — the implementer already has `Bash` for arbitrary shell work,
# so `run_tests` stays scoped to its semantic purpose and reduces the attack
# surface of a stage whose promise is "run THE project's tests".
_ALLOWED_TEST_COMMAND_PREFIXES: tuple[str, ...] = (
    "pytest",
    "python -m pytest",
    "python3 -m pytest",
    "npm test",
    "npm run test",
    "yarn test",
    "pnpm test",
    "cargo test",
    "go test",
    "mvn test",
    "gradle test",
    "./gradlew test",
    "make test",
)


def _is_allowed_test_command(cmd: str) -> bool:
    normalized = cmd.strip()
    return any(
        normalized == prefix or normalized.startswith(prefix + " ")
        for prefix in _ALLOWED_TEST_COMMAND_PREFIXES
    )


def _make_ci_diagnosis_tool(capture: ToolCallCapture):
    @tool(
        "record_ci_diagnosis",
        (
            "Record the CI-failure diagnosis. Call exactly once and stop. "
            "`summary` is posted verbatim as the MR/PR comment."
        ),
        {
            "summary": str,
            "likely_cause": str,
            "suggested_commands": list,
            "confidence": str,
        },
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(CIDiagnosisArgs, args)
        if isinstance(result, dict):
            return result
        capture.record("record_ci_diagnosis", result)
        return _ok("Diagnosis recorded.")

    return impl


def _make_run_tests_tool(
    sandbox: Sandbox | None,
    *,
    preferred_test_command: str = "",
):
    # T4: cache the auto-detected test command per sandbox so we don't pay
    # ~5 sandbox `ls` round-trips every time the LLM calls run_tests.
    #
    # `preferred_test_command` (from the Tier-2 project-profile cache via
    # the orchestrator) pre-populates this dict for the bound sandbox.
    # Effect: the first `run_tests` call with an empty `command` field
    # uses the cached value directly, skipping the `ls`-based detection
    # round-trip entirely. Empty string (the default) = no seed — live
    # detection runs on first call, same as before.
    detected_cache: dict[str, str] = {}
    if preferred_test_command and sandbox is not None:
        detected_cache[sandbox.workspace_path()] = preferred_test_command

    @tool(
        "run_tests",
        (
            "Run the project's test suite inside the sandbox. Pass an optional "
            "`command` override (must start with a known test runner: pytest, "
            "npm test, cargo test, go test, mvn test, gradle test, make test); "
            "leave empty to auto-detect. Returns structured pass/fail with "
            "trimmed stdout/stderr."
        ),
        {"command": str, "timeout_seconds": float},
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        result = _validate(RunTestsArgs, args)
        if isinstance(result, dict):
            return result
        if sandbox is None:
            return _err("run_tests called with no sandbox bound.")

        # Narrow BaseModel to RunTestsArgs for typed attribute access.
        assert isinstance(result, RunTestsArgs)
        cmd = result.command.strip()
        if cmd:
            if not _is_allowed_test_command(cmd):
                return _err(
                    "run_tests only accepts recognised test-runner commands. "
                    f"Got {cmd!r}. Allowed prefixes: "
                    f"{list(_ALLOWED_TEST_COMMAND_PREFIXES)}. Use the Bash tool "
                    "for anything else."
                )
        else:
            cache_key = sandbox.workspace_path()
            if cache_key not in detected_cache:
                detected_cache[cache_key] = await _detect_test_command(sandbox)
            cmd = detected_cache[cache_key]
        exec_result = await sandbox.exec(cmd, timeout=result.timeout_seconds)
        # Adaptive tail: on pass, "it's green" is all the LLM needs, so return
        # a tiny tail. On failure, keep a large tail so the agent can diagnose.
        if exec_result.ok:
            stdout_cap, stderr_cap = 400, 200
        else:
            stdout_cap, stderr_cap = 4000, 2000
        response = {
            "passed": exec_result.ok,
            "exit_code": exec_result.exit_code,
            "command": cmd,
            "stdout_tail": _tail(exec_result.stdout, stdout_cap),
            "stderr_tail": _tail(exec_result.stderr, stderr_cap),
        }
        return _ok(json.dumps(response))

    return impl


def _tail(text: str, max_chars: int) -> str:
    """Return the last `max_chars` characters of `text`, with a marker."""
    if len(text) <= max_chars:
        return text
    return "... [truncated] ...\n" + text[-max_chars:]


async def _detect_test_command(sandbox: Sandbox) -> str:
    """Best-effort auto-detection of the project's test command.

    Consults the sandbox's workspace for manifest files. Falls back to
    `pytest -q` which is a reasonable default for Python projects.
    """
    ws = sandbox.workspace_path()

    # Cheap existence checks via one `ls` exec — avoids many round trips.
    check = await sandbox.exec(
        f"ls {ws}/package.json {ws}/Cargo.toml {ws}/go.mod "
        f"{ws}/pyproject.toml {ws}/pytest.ini {ws}/setup.cfg 2>/dev/null | sort -u",
        timeout=5.0,
    )
    present = set(check.stdout.split())
    if any(p.endswith("package.json") for p in present):
        return "npm test --silent"
    if any(p.endswith("Cargo.toml") for p in present):
        return "cargo test --quiet"
    if any(p.endswith("go.mod") for p in present):
        return "go test ./..."
    # Default / pytest
    return "pytest -q"


# ----------------------------------------------------------------------------
#  Server factory
# ----------------------------------------------------------------------------


# Factories keyed by their full SDK-exposed tool name (what agents whitelist).
# Each factory produces the @tool-decorated implementation given the live
# capture / sandbox. Keeping this map explicit lets `build_tool_server` filter
# down to only the tools an agent actually uses — important for:
#   - Security: minimal attack surface per agent.
#   - Tokens:  MCP tool schemas are sent to the LLM as part of the system
#              context. Five unused tools × ~40 tokens ≈ 200 wasted tokens
#              per stage, ~1000 per pipeline run.
_TOOL_FACTORIES: dict[str, Callable[..., Any]] = {
    TICKET_ANALYSIS_TOOL_NAME: lambda cap, _sb: _make_ticket_analysis_tool(cap),
    CONTEXT_TOOL_NAME: lambda cap, _sb: _make_context_tool(cap),
    MR_METADATA_TOOL_NAME: lambda cap, _sb: _make_mr_metadata_tool(cap),
    COMMENT_DECISION_TOOL_NAME: lambda cap, _sb: _make_comment_decision_tool(cap),
    ESCALATION_TOOL_NAME: lambda cap, _sb: _make_escalation_tool(cap),
    RUN_TESTS_TOOL_NAME: lambda _cap, sb: _make_run_tests_tool(sb),
    CI_DIAGNOSIS_TOOL_NAME: lambda cap, _sb: _make_ci_diagnosis_tool(cap),
}

# Sanity check at import time: constants and factories must agree.
for _expected_suffix, _name in (
    ("record_ticket_analysis", TICKET_ANALYSIS_TOOL_NAME),
    ("record_context", CONTEXT_TOOL_NAME),
    ("record_mr_metadata", MR_METADATA_TOOL_NAME),
    ("record_comment_decision", COMMENT_DECISION_TOOL_NAME),
    ("record_escalation_decision", ESCALATION_TOOL_NAME),
    ("run_tests", RUN_TESTS_TOOL_NAME),
    ("record_ci_diagnosis", CI_DIAGNOSIS_TOOL_NAME),
):
    assert _name.endswith(_expected_suffix), (
        f"Tool name constant {_name!r} does not end with expected suffix "
        f"{_expected_suffix!r}. Did the constant change without updating "
        f"the @tool decorator?"
    )


def build_tool_server(
    capture: ToolCallCapture,
    sandbox: Sandbox | None,
    *,
    allowed_tools: list[str] | None = None,
    preferred_test_command: str = "",
) -> tuple[dict[str, Any], Any]:
    """Create the `mcp__d3bs__*` SDK MCP server with only the tools we need.

    Parameters
    ----------
    capture:
        The per-stage `ToolCallCapture` that recorder tools write into.
    sandbox:
        Bound sandbox; required for `run_tests`. May be None for stages that
        don't need shell execution (ticket_reader, mr_author).
    preferred_test_command:
        Optional hint forwarded to `_make_run_tests_tool` to pre-seed the
        detection cache. When the Tier-2 project-profile cache knows the
        test command, the orchestrator threads it here so the first
        `run_tests` invocation skips sandbox-side detection. Empty string
        falls back to live detection (old behaviour).
    allowed_tools:
        The agent's full tool whitelist (`AgentSpec.tools`). Only
        `mcp__d3bs__*` entries in this list become registered tools.
        If None, registers ALL tools (legacy / test convenience).

    Returns
    -------
    A `(mcp_servers_dict, server_config)` pair. The dict is ready to drop
    into `ClaudeAgentOptions.mcp_servers`; `server_config` is kept separately
    for diagnostics.
    """
    if allowed_tools is None:
        selected_names = list(_TOOL_FACTORIES)
    else:
        selected_names = [name for name in allowed_tools if name in _TOOL_FACTORIES]

    # `run_tests` gets special treatment because it's the one tool whose
    # factory needs `preferred_test_command`; the recorder tools are pure
    # functions of `capture`. Rather than widening every factory signature
    # with an unused kwarg, we intercept `run_tests` here.
    tools = []
    for name in selected_names:
        if name == RUN_TESTS_TOOL_NAME:
            tools.append(
                _make_run_tests_tool(
                    sandbox, preferred_test_command=preferred_test_command
                )
            )
        else:
            tools.append(_TOOL_FACTORIES[name](capture, sandbox))
    server = create_sdk_mcp_server(name="d3bs", version="0.1.0", tools=tools)
    return {"d3bs": server}, server


__all__ = ["ToolCallCapture", "build_tool_server"]
