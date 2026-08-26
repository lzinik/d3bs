"""SDK-free core of the d3bs agent toolset.

Everything a *driver* needs to expose the recorder/`run_tests` tools to an
LLM lives here, with zero `claude_agent_sdk` involvement:

- the per-stage :class:`ToolCallCapture`
- the tool tables — schemas (shallow, deliberately), descriptions, and
  Pydantic validation models — one source of truth shared by the SDK MCP
  server (`tool_server.py`) and the generic OpenAI-compatible driver
- the execution logic for recorders and ``run_tests``

The schema-vs-validation split is deliberate and load-bearing: the shapes
handed to the LLM are shallow ``{field: python_type}`` maps (small token
footprint, no enums/regex), while every semantic rule lives on the
Pydantic models and fires in :func:`validate_tool_args`, whose error text
is returned to the model as an ordinary tool result to retry against.
Keeping both drivers on the same shallow shapes + the same validator
preserves the retry distribution across drivers.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel, ValidationError

from .sandbox import Sandbox
from .tools import (
    BUILDER_GRAPH_TOOL_NAME,
    BUILDER_INSTRUCTIONS_TOOL_NAME,
    BUILDER_PLAN_TOOL_NAME,
    CI_DIAGNOSIS_TOOL_NAME,
    COMMENT_DECISION_TOOL_NAME,
    CONTEXT_TOOL_NAME,
    ESCALATION_TOOL_NAME,
    MR_METADATA_TOOL_NAME,
    RUN_TESTS_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
    AgentInstructionsArgs,
    CIDiagnosisArgs,
    CommentDecisionArgs,
    ContextArgs,
    EscalationArgs,
    MRMetadataArgs,
    RunTestsArgs,
    TicketAnalysisArgs,
    WorkflowGraphArgs,
    WorkflowPlanArgs,
)

_log = logging.getLogger(__name__)

_MCP_PREFIX = "mcp__d3bs__"


def short_tool_name(full_name: str) -> str:
    """``mcp__d3bs__record_context`` -> ``record_context``."""
    return full_name.removeprefix(_MCP_PREFIX)


# ----------------------------------------------------------------------------
#  Per-stage capture state
# ----------------------------------------------------------------------------


@dataclass
class ToolCallCapture:
    """Accumulates structured output from recorder tools during one stage run.

    Attributes:
      outputs: Merged dict of all structured fields the LLM set via recorder
        tools (flat ``dict.update`` — later calls overwrite shared keys).
      escalation: Populated iff ``record_escalation_decision`` fires. The
        pipeline treats a non-None escalation as a terminal signal.
      tool_calls: Audit log of every recorder invocation with its raw args.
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
#  Tool response payloads (MCP text envelopes)
# ----------------------------------------------------------------------------


def ok_payload(message: str) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": message}]}


def err_payload(message: str) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": message}], "is_error": True}


def payload_text(payload: dict[str, Any]) -> str:
    """Extract the text a chat-completions driver puts in the tool message."""
    content = payload.get("content") or []
    return "".join(
        block.get("text", "") for block in content if block.get("type") == "text"
    )


def validate_tool_args(
    model: type[BaseModel], args: dict[str, Any]
) -> BaseModel | dict[str, Any]:
    """Validate args against `model`; return the model on success or an
    error-payload dict on failure.

    Errors are formatted as a bulleted list of `field: message` lines so the
    LLM can map each problem to the exact field it needs to fix.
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
        return err_payload(
            "Invalid arguments — fix these and retry:\n"
            f"{bullets}\n\n"
            "Do NOT call with the same arguments again."
        )


# ----------------------------------------------------------------------------
#  Caller-injected session tools (the copilot's canvas-editing seam)
# ----------------------------------------------------------------------------


@dataclass(frozen=True)
class SessionTool:
    """A per-drive, caller-owned tool: advertised alongside the shared
    tables but scoped to ONE runner instance (constructor injection —
    see ``extra_tools`` on the drivers). Deliberately NOT part of
    TOOL_MODELS/TOOL_SCHEMAS: session tools are never selectable by
    stored agents and never appear in the agents catalog.

    ``schema`` follows the shallow-shape doctrine ({field: python
    type}); ``execute`` receives the raw args dict, performs its own
    deep validation (reuse :func:`validate_tool_args` +
    :func:`payload_text`), and returns tool-result text — it must not
    raise."""

    name: str  # short name; drivers derive the full mcp__d3bs__ form
    description: str
    schema: dict[str, Any]
    execute: Callable[[dict[str, Any]], Awaitable[str]]


# ----------------------------------------------------------------------------
#  The tool tables — one source of truth for every driver
# ----------------------------------------------------------------------------

RecorderBehavior = Literal["record", "append_decisions", "escalate"]

TOOL_MODELS: dict[str, type[BaseModel]] = {
    TICKET_ANALYSIS_TOOL_NAME: TicketAnalysisArgs,
    CONTEXT_TOOL_NAME: ContextArgs,
    MR_METADATA_TOOL_NAME: MRMetadataArgs,
    COMMENT_DECISION_TOOL_NAME: CommentDecisionArgs,
    ESCALATION_TOOL_NAME: EscalationArgs,
    RUN_TESTS_TOOL_NAME: RunTestsArgs,
    CI_DIAGNOSIS_TOOL_NAME: CIDiagnosisArgs,
    BUILDER_PLAN_TOOL_NAME: WorkflowPlanArgs,
    BUILDER_GRAPH_TOOL_NAME: WorkflowGraphArgs,
    BUILDER_INSTRUCTIONS_TOOL_NAME: AgentInstructionsArgs,
}

#: How each recorder mutates the capture. `run_tests` is not a recorder.
RECORDER_BEHAVIOR: dict[str, RecorderBehavior] = {
    TICKET_ANALYSIS_TOOL_NAME: "record",
    CONTEXT_TOOL_NAME: "record",
    MR_METADATA_TOOL_NAME: "record",
    COMMENT_DECISION_TOOL_NAME: "append_decisions",
    ESCALATION_TOOL_NAME: "escalate",
    CI_DIAGNOSIS_TOOL_NAME: "record",
    BUILDER_PLAN_TOOL_NAME: "record",
    BUILDER_GRAPH_TOOL_NAME: "record",
    BUILDER_INSTRUCTIONS_TOOL_NAME: "record",
}

#: Shallow argument shapes shown to the LLM (see module docstring for why
#: these deliberately carry no enums/regex/bounds).
TOOL_SCHEMAS: dict[str, dict[str, type]] = {
    TICKET_ANALYSIS_TOOL_NAME: {
        "summary": str,
        "acceptance_criteria": list,
        "entities": list,
        "requires_human": bool,
        "requires_human_reason": str,
    },
    CONTEXT_TOOL_NAME: {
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
    MR_METADATA_TOOL_NAME: {
        "title": str,
        "body": str,
        "branch_name": str,
        "commit_message": str,
        "labels": list,
        "draft": bool,
        "follow_up_comment": str,
    },
    COMMENT_DECISION_TOOL_NAME: {
        "comment_id": str,
        "classification": str,  # Literal enforced by Pydantic
        "reply_body": str,
        "code_change_summary": str,
    },
    ESCALATION_TOOL_NAME: {"reason": str, "severity": str},
    RUN_TESTS_TOOL_NAME: {"command": str, "timeout_seconds": float},
    CI_DIAGNOSIS_TOOL_NAME: {
        "summary": str,
        "likely_cause": str,
        "suggested_commands": list,
        "confidence": str,
    },
    BUILDER_PLAN_TOOL_NAME: {
        "summary": str,
        "trigger_type": str,
        "trigger_provider": str,
        "steps": list,
        "assumptions": list,
        "clarifying_questions": list,
    },
    BUILDER_GRAPH_TOOL_NAME: {
        "name": str,
        "description": str,
        "trigger_type": str,
        "trigger_provider": str,
        "trigger_events": list,
        "trigger_inputs": dict,
        "trigger_map": dict,
        "nodes": list,
        "edges": list,
        "limits": dict,
    },
    BUILDER_INSTRUCTIONS_TOOL_NAME: {
        "instructions": str,
        "suggested_tools": list,
        "suggested_description": str,
    },
}

TOOL_DESCRIPTIONS: dict[str, str] = {
    TICKET_ANALYSIS_TOOL_NAME: (
        "Record the structured analysis of the ticket. Call exactly once and stop."
    ),
    CONTEXT_TOOL_NAME: (
        "Record the gathered repo context. Call exactly once and stop. "
        "See the system prompt for field-by-field guidance; this schema "
        "shows only what the tool accepts."
    ),
    MR_METADATA_TOOL_NAME: (
        "Record the MR's title, body, branch_name, commit_message, "
        "labels, draft flag, and optional follow_up_comment. Call once "
        "and stop. See the system prompt for the required format of "
        "`branch_name` (d3bs/... prefix) and `commit_message` "
        "(Conventional Commits, ≤72 chars)."
    ),
    COMMENT_DECISION_TOOL_NAME: (
        "Record your decision for one review comment: classification + reply "
        "text or code_change summary. Call once per comment."
    ),
    ESCALATION_TOOL_NAME: (
        "Pause the pipeline and escalate to a human. Use ONLY when you "
        "cannot safely proceed (see the system prompt for criteria). Stops "
        "the current stage immediately."
    ),
    RUN_TESTS_TOOL_NAME: (
        "Run the project's test suite inside the sandbox. Pass an optional "
        "`command` override (must start with a known test runner: pytest, "
        "npm test, cargo test, go test, mvn test, gradle test, make test); "
        "leave empty to auto-detect. Returns structured pass/fail with "
        "trimmed stdout/stderr."
    ),
    CI_DIAGNOSIS_TOOL_NAME: (
        "Record the CI-failure diagnosis. Call exactly once and stop. "
        "`summary` is posted verbatim as the MR/PR comment."
    ),
    BUILDER_PLAN_TOOL_NAME: (
        "Record the workflow plan for user approval. Call exactly once "
        "and stop. `steps` is an ordered list of "
        "{description, kind: agent|action|timer, agent?, action?}; use "
        "only agent/action names from the catalogs in the system prompt."
    ),
    BUILDER_GRAPH_TOOL_NAME: (
        "Record the complete workflow graph. Call exactly once and stop. "
        "The exact node/edge shape, the catalogs, and worked examples "
        "are in the system prompt; if you were given validation errors, "
        "re-record the FULL corrected graph."
    ),
    BUILDER_INSTRUCTIONS_TOOL_NAME: (
        "Record the drafted agent instructions (a Jinja2 template using "
        "{{ parameter }} variables). Call exactly once and stop."
    ),
}

# Table-consistency sanity check (import time, cheap):
if not (set(TOOL_MODELS) == set(TOOL_SCHEMAS) == set(TOOL_DESCRIPTIONS)):
    raise RuntimeError("toolcore tables out of sync")
if set(RECORDER_BEHAVIOR) != set(TOOL_MODELS) - {RUN_TESTS_TOOL_NAME}:
    raise RuntimeError("RECORDER_BEHAVIOR out of sync with TOOL_MODELS")


# ----------------------------------------------------------------------------
#  Recorder execution (shared by both drivers)
# ----------------------------------------------------------------------------


async def execute_recorder(
    full_name: str, capture: ToolCallCapture, args: dict[str, Any]
) -> dict[str, Any]:
    """Validate + apply one recorder call; returns the tool payload."""
    model = TOOL_MODELS[full_name]
    result = validate_tool_args(model, args)
    if isinstance(result, dict):
        return result  # validation error payload — the model retries
    behavior = RECORDER_BEHAVIOR[full_name]
    name = short_tool_name(full_name)
    if behavior == "record":
        capture.record(name, result)
        titles = {
            TICKET_ANALYSIS_TOOL_NAME: "Analysis recorded.",
            CONTEXT_TOOL_NAME: "Context recorded.",
            MR_METADATA_TOOL_NAME: "MR metadata recorded.",
            CI_DIAGNOSIS_TOOL_NAME: "Diagnosis recorded.",
            BUILDER_PLAN_TOOL_NAME: "Plan recorded.",
            BUILDER_GRAPH_TOOL_NAME: "Workflow graph recorded.",
            BUILDER_INSTRUCTIONS_TOOL_NAME: "Instructions recorded.",
        }
        return ok_payload(titles.get(full_name, "Recorded."))
    if behavior == "append_decisions":
        assert isinstance(result, CommentDecisionArgs)
        decisions = capture.outputs.setdefault("decisions", [])
        decisions.append(result.model_dump())
        capture.tool_calls.append({"tool": name, "args": result.model_dump()})
        return ok_payload(f"Decision recorded for comment {result.comment_id}.")
    # escalate
    assert isinstance(result, EscalationArgs)
    capture.escalation = result
    capture.tool_calls.append({"tool": name, "args": result.model_dump()})
    return ok_payload(
        f"Escalation recorded (severity={result.severity}). Stop tool use now."
    )


# ----------------------------------------------------------------------------
#  run_tests core
# ----------------------------------------------------------------------------

# S5: `run_tests.command` must start with one of these tokens. Anything else
# is rejected — the implementer already has `Bash` for arbitrary shell work.
ALLOWED_TEST_COMMAND_PREFIXES: tuple[str, ...] = (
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


def is_allowed_test_command(cmd: str) -> bool:
    normalized = cmd.strip()
    return any(
        normalized == prefix or normalized.startswith(prefix + " ")
        for prefix in ALLOWED_TEST_COMMAND_PREFIXES
    )


def tail(text: str, max_chars: int) -> str:
    """Return the last `max_chars` characters of `text`, with a marker."""
    if len(text) <= max_chars:
        return text
    return "... [truncated] ...\n" + text[-max_chars:]


async def detect_test_command(sandbox: Sandbox) -> str:
    """Best-effort auto-detection of the project's test command."""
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
    return "pytest -q"


def make_run_tests_cache(
    sandbox: Sandbox | None, preferred_test_command: str = ""
) -> dict[str, str]:
    """The detected-command cache, pre-seeded from the project profile."""
    cache: dict[str, str] = {}
    if preferred_test_command and sandbox is not None:
        cache[sandbox.workspace_path()] = preferred_test_command
    return cache


async def execute_run_tests(
    args: dict[str, Any],
    sandbox: Sandbox | None,
    detected_cache: dict[str, str],
) -> dict[str, Any]:
    """Validate + execute one `run_tests` call; returns the tool payload."""
    result = validate_tool_args(RunTestsArgs, args)
    if isinstance(result, dict):
        return result
    if sandbox is None:
        return err_payload("run_tests called with no sandbox bound.")
    assert isinstance(result, RunTestsArgs)
    cmd = result.command.strip()
    if cmd:
        if not is_allowed_test_command(cmd):
            return err_payload(
                "run_tests only accepts recognised test-runner commands. "
                f"Got {cmd!r}. Allowed prefixes: "
                f"{list(ALLOWED_TEST_COMMAND_PREFIXES)}. Use the Bash tool "
                "for anything else."
            )
    else:
        cache_key = sandbox.workspace_path()
        if cache_key not in detected_cache:
            detected_cache[cache_key] = await detect_test_command(sandbox)
        cmd = detected_cache[cache_key]
    exec_result = await sandbox.exec(cmd, timeout=result.timeout_seconds)
    # Adaptive tail: on pass, "it's green" is all the LLM needs; on failure,
    # keep a large tail so the agent can diagnose.
    if exec_result.ok:
        stdout_cap, stderr_cap = 400, 200
    else:
        stdout_cap, stderr_cap = 4000, 2000
    response = {
        "passed": exec_result.ok,
        "exit_code": exec_result.exit_code,
        "command": cmd,
        "stdout_tail": tail(exec_result.stdout, stdout_cap),
        "stderr_tail": tail(exec_result.stderr, stderr_cap),
    }
    return ok_payload(json.dumps(response))
