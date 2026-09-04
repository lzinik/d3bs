"""SDK MCP tool server for d3bs — the Claude-Agent-SDK layer over `toolcore`.

The tool logic itself (capture, validation, schemas, descriptions,
recorder behaviors, `run_tests` execution) is SDK-free and lives in
:mod:`d3bs.core.toolcore`, shared with the generic OpenAI-compatible
driver. This module only wraps those tables in `@tool` decorators and
assembles the in-process SDK MCP server (`mcp__d3bs__*`).

`claude_agent_sdk` is imported lazily so this module can be imported
without the `d3bs[claude]` extra installed; constructing the server
without it raises a clear install-hint error.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from .. import __version__

# Back-compat re-exports: tests and callers import these names from here.
from .sandbox import Sandbox
from .toolcore import (
    RECORDER_BEHAVIOR,
    TOOL_DESCRIPTIONS,
    TOOL_SCHEMAS,
    ToolCallCapture,
    execute_recorder,
    execute_run_tests,
    make_run_tests_cache,
    short_tool_name,
)
from .toolcore import (
    detect_test_command as _detect_test_command,  # noqa: F401  (compat)
)
from .toolcore import (
    err_payload as _err,  # noqa: F401  (compat)
)
from .toolcore import (
    is_allowed_test_command as _is_allowed_test_command,  # noqa: F401  (compat)
)
from .toolcore import (
    ok_payload as _ok,
)
from .toolcore import (
    tail as _tail,  # noqa: F401  (compat)
)
from .toolcore import (
    validate_tool_args as _validate,  # noqa: F401  (compat)
)
from .tools import (
    CI_DIAGNOSIS_TOOL_NAME,
    COMMENT_DECISION_TOOL_NAME,
    CONTEXT_TOOL_NAME,
    ESCALATION_TOOL_NAME,
    MR_METADATA_TOOL_NAME,
    RUN_TESTS_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
)


def _sdk() -> Any:
    """Lazy `claude_agent_sdk` accessor with a clear install hint."""
    from .drivers._sdk import require_claude_sdk

    return require_claude_sdk()


# ----------------------------------------------------------------------------
#  Tool factories (thin @tool wrappers over toolcore execution)
# ----------------------------------------------------------------------------


def _make_recorder_tool(full_name: str, capture: ToolCallCapture):
    sdk = _sdk()

    @sdk.tool(short_tool_name(full_name), TOOL_DESCRIPTIONS[full_name], TOOL_SCHEMAS[full_name])
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        return await execute_recorder(full_name, capture, args)

    return impl


def _make_run_tests_tool(
    sandbox: Sandbox | None,
    *,
    preferred_test_command: str = "",
):
    # T4: cache the auto-detected test command per sandbox so we don't pay
    # ~5 sandbox `ls` round-trips every time the LLM calls run_tests.
    # `preferred_test_command` (Tier-2 project profile) pre-seeds the cache.
    detected_cache = make_run_tests_cache(sandbox, preferred_test_command)
    sdk = _sdk()

    @sdk.tool(
        short_tool_name(RUN_TESTS_TOOL_NAME),
        TOOL_DESCRIPTIONS[RUN_TESTS_TOOL_NAME],
        TOOL_SCHEMAS[RUN_TESTS_TOOL_NAME],
    )
    async def impl(args: dict[str, Any]) -> dict[str, Any]:
        return await execute_run_tests(args, sandbox, detected_cache)

    return impl


# Named per-tool factories preserved for callers/tests that import them.
def _make_ticket_analysis_tool(capture: ToolCallCapture):
    return _make_recorder_tool(TICKET_ANALYSIS_TOOL_NAME, capture)


def _make_context_tool(capture: ToolCallCapture):
    return _make_recorder_tool(CONTEXT_TOOL_NAME, capture)


def _make_mr_metadata_tool(capture: ToolCallCapture):
    return _make_recorder_tool(MR_METADATA_TOOL_NAME, capture)


def _make_comment_decision_tool(capture: ToolCallCapture):
    return _make_recorder_tool(COMMENT_DECISION_TOOL_NAME, capture)


def _make_escalation_tool(capture: ToolCallCapture):
    return _make_recorder_tool(ESCALATION_TOOL_NAME, capture)


def _make_ci_diagnosis_tool(capture: ToolCallCapture):
    return _make_recorder_tool(CI_DIAGNOSIS_TOOL_NAME, capture)


# Factories keyed by the full SDK-exposed tool name (what agents whitelist).
_TOOL_FACTORIES: dict[str, Callable[..., Any]] = {
    **{
        name: (lambda cap, _sb, _n=name: _make_recorder_tool(_n, cap))
        for name in RECORDER_BEHAVIOR
    },
    RUN_TESTS_TOOL_NAME: lambda _cap, sb: _make_run_tests_tool(sb),
}


def _make_session_tool(sdk: Any, tool: Any) -> Any:
    """Wrap a caller-injected :class:`~d3bs.core.toolcore.SessionTool`
    as an SDK MCP tool. The executor returns tool-result text; wrap it
    in the standard payload envelope."""

    @sdk.tool(tool.name, tool.description, dict(tool.schema))
    async def _session_tool(args: dict[str, Any]) -> dict[str, Any]:
        return _ok(await tool.execute(args))

    return _session_tool


def build_tool_server(
    capture: ToolCallCapture,
    sandbox: Sandbox | None,
    *,
    allowed_tools: list[str] | None = None,
    preferred_test_command: str = "",
    extra_tools: list[Any] | None = None,
) -> tuple[dict[str, Any], Any]:
    """Create the `mcp__d3bs__*` SDK MCP server with only the tools we need.

    `allowed_tools` is the agent's full whitelist (`AgentSpec.tools`);
    only `mcp__d3bs__*` entries become registered tools. None registers
    ALL tools (legacy / test convenience). `preferred_test_command`
    pre-seeds `run_tests` auto-detection. `extra_tools` are
    caller-injected SessionTools (copilot canvas editing) — appended
    past the whitelist filter, since they are scoped to this drive by
    construction.
    """
    sdk = _sdk()
    if allowed_tools is None:
        selected_names = list(_TOOL_FACTORIES)
    else:
        selected_names = [name for name in allowed_tools if name in _TOOL_FACTORIES]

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
    for extra in extra_tools or []:
        tools.append(_make_session_tool(sdk, extra))
    server = sdk.create_sdk_mcp_server(name="d3bs", version=__version__, tools=tools)
    return {"d3bs": server}, server


__all__ = ["ToolCallCapture", "build_tool_server"]
