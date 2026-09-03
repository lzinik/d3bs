"""Tests for the security + token-efficiency fixes from the slice-2 audit.

Covers:
  - S1/T1: build_tool_server filters to only agent-whitelisted tools
  - S3: scrub_secrets no-op logs a warning (once)
  - T3: run_tests adaptive tail size
  - T4: truncate_diff Jinja2 filter in prompt rendering
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

import json

from d3bs.core.agent_loader import AgentSpec, HookRef, _render_prompt, _truncate_diff
from d3bs.core.handler_registry import (
    HANDLER_REGISTRY,
    RuntimeContext,
    build_hooks,
)
from d3bs.core.sandbox import ExecResult, Sandbox
from d3bs.core.tool_server import (
    CONTEXT_TOOL_NAME,
    MR_METADATA_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
    ToolCallCapture,
    _make_run_tests_tool,
    build_tool_server,
)

# ---------- S1/T1: per-agent tool filter ----------------------------------


async def _server_tool_names(mcp_servers: dict) -> list[str]:
    """Enumerate the actual tool names registered on the SDK MCP server.

    Invokes the server's `tools/list` request handler directly — the same
    call Claude makes over MCP. Supports both mcp 1.x (handlers keyed by
    request type, called with a request object) and mcp 2.x (handlers keyed
    by method string, called with (params, ctx)).
    """
    inst = mcp_servers["d3bs"]["instance"]
    if hasattr(inst, "get_request_handler"):  # mcp >= 2.0
        entry = inst.get_request_handler("tools/list")
        result = await entry.handler(None, None)
    else:  # mcp 1.x
        from mcp.types import ListToolsRequest

        handler = inst.request_handlers[ListToolsRequest]
        result = await handler(ListToolsRequest(method="tools/list", params=None))
    tools = result.root.tools if hasattr(result, "root") else result.tools
    return [t.name for t in tools]


async def test_tool_server_filters_to_whitelist() -> None:
    cap = ToolCallCapture()
    mcp_servers, _ = build_tool_server(
        cap, sandbox=None, allowed_tools=[TICKET_ANALYSIS_TOOL_NAME]
    )
    names = await _server_tool_names(mcp_servers)
    assert names == ["record_ticket_analysis"]


async def test_tool_server_with_none_registers_all() -> None:
    cap = ToolCallCapture()
    mcp_servers, _ = build_tool_server(cap, sandbox=None, allowed_tools=None)
    names = await _server_tool_names(mcp_servers)
    # 6 recorders + run_tests + the 3 builder recorders
    assert len(names) == 10
    assert "record_ticket_analysis" in names
    assert "run_tests" in names


async def test_tool_server_unknown_names_silently_dropped() -> None:
    """Native tool names in whitelist (e.g. `Read`) are ignored — they're not
    our SDK tools and shouldn't be registered here."""
    cap = ToolCallCapture()
    mcp_servers, _ = build_tool_server(
        cap,
        sandbox=None,
        allowed_tools=["Read", "Edit", CONTEXT_TOOL_NAME, MR_METADATA_TOOL_NAME],
    )
    names = await _server_tool_names(mcp_servers)
    assert sorted(names) == sorted(["record_context", "record_mr_metadata"])


# ---------- S3 (superseded by H1): scrub_secrets is now a real hook ------
# The real behaviour is exercised in tests/unit/test_round3_high.py.


# ---------- T3: run_tests adaptive tail -----------------------------------


class _SeedSandbox(Sandbox):
    def __init__(self, exec_output: ExecResult) -> None:
        self._output = exec_output
        self.exec_calls: list[str] = []

    async def start(self) -> str:
        return "cid"

    async def exec(self, command, timeout=60.0, env=None):  # noqa: ARG002
        self.exec_calls.append(command)
        if command.startswith("ls "):
            return ExecResult(0, "", "")
        return self._output

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "cid"

    async def destroy(self) -> None:
        pass


async def _invoke(sdk_tool, args):  # noqa: ANN001, ANN202
    for attr in ("handler", "invoke", "func", "_handler"):
        if hasattr(sdk_tool, attr) and callable(getattr(sdk_tool, attr)):
            return await getattr(sdk_tool, attr)(args)
    raise AssertionError("no handler")


async def test_run_tests_passing_uses_small_tail() -> None:
    big_stdout = "ok\n" * 2000  # ~6000 chars
    sandbox = _SeedSandbox(ExecResult(0, big_stdout, ""))
    tool_fn = _make_run_tests_tool(sandbox)
    resp = await _invoke(tool_fn, {"command": "pytest", "timeout_seconds": 10.0})
    payload = json.loads(resp["content"][0]["text"])
    # Small cap on success: ≤ 400 chars after truncation (or the marker).
    assert payload["passed"] is True
    assert len(payload["stdout_tail"]) <= 500  # small allowance for truncation marker


async def test_run_tests_failing_uses_large_tail() -> None:
    big_stderr = "FAIL\n" * 1500  # ~7500 chars
    sandbox = _SeedSandbox(ExecResult(1, "", big_stderr))
    tool_fn = _make_run_tests_tool(sandbox)
    resp = await _invoke(tool_fn, {"command": "pytest", "timeout_seconds": 10.0})
    payload = json.loads(resp["content"][0]["text"])
    assert payload["passed"] is False
    # Large cap on failure: ≥ 1000 chars returned (2000 allowed).
    assert len(payload["stderr_tail"]) >= 1000


# ---------- T4: diff truncation helper ------------------------------------


def test_truncate_diff_short_passes_through() -> None:
    short = "diff --git a/foo.py b/foo.py\n+new line\n"
    assert _truncate_diff(short, max_chars=1000) == short


def test_truncate_diff_long_keeps_head_and_tail_with_marker() -> None:
    """Truncation keeps the start (head) and the end (tail) of the diff so
    both the first-file header and the final hunk are visible."""
    head_marker = "HEAD_UNIQUE_MARKER"
    tail_marker = "TAIL_UNIQUE_MARKER"
    big = f"{head_marker}\n" + ("a" * 5000) + f"\n{tail_marker}"
    out = _truncate_diff(big, max_chars=500)
    assert len(out) < len(big)
    assert "diff truncated" in out
    assert head_marker in out  # head retained
    assert tail_marker in out  # tail retained


def test_truncate_diff_reports_elided_char_count() -> None:
    big = "x" * 10000
    out = _truncate_diff(big, max_chars=500)
    assert "9500 chars elided" in out


def test_truncate_diff_filter_works_in_prompt() -> None:
    """Use the filter through the actual Jinja2 pipeline."""
    template = "BEGIN\n{{ diff | truncate_diff(100) }}\nEND"
    big_diff = "x" * 5000
    rendered = _render_prompt(template, {"diff": big_diff}).system
    assert rendered.startswith("BEGIN")
    assert rendered.endswith("END")  # template has no trailing newline
    assert "truncated" in rendered
    assert len(rendered) < 1000  # wildly under the raw 5000


# ---------- Sanity: tool-name constants match registered tools ------------


def test_tool_name_constant_assertions_pass_at_import() -> None:
    """Just ensure importing tool_server didn't trip its own assertions."""
    import d3bs.core.tool_server  # noqa: F401


# ---------- Sanity: full BUILTIN_AGENTS hook whitelist still binds --------


def test_all_builtin_agents_reference_known_handlers() -> None:
    """Every handler referenced by a built-in agent must resolve.

    This catches the class of typo where a default prompt references a
    handler name we later renamed or removed.
    """
    from d3bs.agents import BUILTIN_AGENTS

    class _StubSandbox(Sandbox):
        async def start(self) -> str:
            return "cid"

        async def exec(self, command, timeout=60.0, env=None):  # noqa: ARG002
            return ExecResult(0, "", "")

        def workspace_path(self) -> str:
            return "/tmp/ws"

        @property
        def container_id(self) -> str | None:
            return "cid"

        async def destroy(self) -> None:
            pass

    sandbox = _StubSandbox()
    for name, defaults in BUILTIN_AGENTS.items():
        for event, refs in (defaults.get("hooks") or {}).items():
            for ref in refs:
                handler_name = ref["handler"] if isinstance(ref, dict) else ref.handler
                assert handler_name in HANDLER_REGISTRY, (
                    f"Built-in agent {name!r} references unknown handler "
                    f"{handler_name!r}"
                )
                # Also ensure factory binding works against a stub sandbox.
                build_hooks(
                    AgentSpec(
                        name=name,
                        description="t",
                        prompt="p",
                        tools=list(defaults.get("tools", [])),
                        hooks={event: [HookRef(**ref) if isinstance(ref, dict) else ref]},
                    ),
                    RuntimeContext(sandbox=sandbox),
                )
