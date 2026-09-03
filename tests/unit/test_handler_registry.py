"""Unit tests for handler_registry."""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

import pytest

from d3bs.core.agent_loader import AgentSpec, HookRef
from d3bs.core.config import ConfigError
from d3bs.core.handler_registry import (
    HANDLER_REGISTRY,
    RuntimeContext,
    build_hooks,
    build_structural_hooks,
)
from d3bs.core.sandbox import ExecResult, Sandbox


class _StubSandbox(Sandbox):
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


def _spec(hooks: dict) -> AgentSpec:
    return AgentSpec(
        name="test",
        description="t",
        prompt="p",
        tools=["Read"],
        hooks=hooks,  # type: ignore[arg-type]
    )


def test_registry_has_expected_handlers() -> None:
    assert set(HANDLER_REGISTRY) >= {
        "route_bash_to_sandbox",
        "guard_file_tools_to_workspace",
        "scrub_secrets",
    }


def test_build_hooks_empty_passes_through() -> None:
    spec = _spec({})
    result = build_hooks(spec, RuntimeContext())
    assert result == {}


def test_build_hooks_resolves_known_handler() -> None:
    spec = _spec(
        {
            "PreToolUse": [
                HookRef(match="Bash", handler="route_bash_to_sandbox"),
            ]
        }
    )
    result = build_hooks(spec, RuntimeContext(sandbox=_StubSandbox()))
    assert "PreToolUse" in result
    assert len(result["PreToolUse"]) == 1
    matcher = result["PreToolUse"][0]
    assert matcher.matcher == "Bash"
    assert len(matcher.hooks) == 1


def test_build_hooks_unknown_handler_raises() -> None:
    spec = _spec(
        {"PreToolUse": [HookRef(match="Bash", handler="evil_import_os")]}
    )
    with pytest.raises(ConfigError, match="Unknown hook handler"):
        build_hooks(spec, RuntimeContext(sandbox=_StubSandbox()))


def test_sandbox_required_handler_without_sandbox_raises() -> None:
    spec = _spec(
        {
            "PreToolUse": [
                HookRef(match="Bash", handler="route_bash_to_sandbox"),
            ]
        }
    )
    with pytest.raises(ConfigError, match="requires a sandbox"):
        build_hooks(spec, RuntimeContext(sandbox=None))


def test_scrub_secrets_handler_binds_without_sandbox() -> None:
    """scrub_secrets is a PostToolUse hook that redacts secrets from tool
    output. It doesn't need a sandbox — it runs purely on tool responses."""
    spec = _spec(
        {"PostToolUse": [HookRef(match=".*", handler="scrub_secrets")]}
    )
    result = build_hooks(spec, RuntimeContext(sandbox=None))
    assert "PostToolUse" in result
    assert len(result["PostToolUse"]) == 1


# ---------- PostToolUse scrubbing: updatedToolOutput vs block --------------


async def test_scrub_secrets_bash_returns_updated_tool_output_with_redaction() -> None:
    """Bash's `tool_response` has a documented shape
    (`stdout`/`stderr`/`interrupted`), so the scrub hook can redact via
    `updatedToolOutput` (SDK >=0.2.144) instead of blocking the whole call."""
    factory = HANDLER_REGISTRY["scrub_secrets"]
    hook = factory(RuntimeContext(known_secrets=["sk-supersecrettoken123"]))

    result = await hook(
        {
            "tool_name": "Bash",
            "tool_response": {
                "stdout": "token: sk-supersecrettoken123\n",
                "stderr": "",
                "interrupted": False,
            },
        },
        "tool-use-1",
        object(),
    )

    assert "decision" not in result
    hook_output = result["hookSpecificOutput"]
    assert hook_output["hookEventName"] == "PostToolUse"
    updated = hook_output["updatedToolOutput"]
    assert "sk-supersecrettoken123" not in updated["stdout"]
    assert updated["stderr"] == ""
    assert updated["interrupted"] is False


async def test_scrub_secrets_other_native_tool_still_blocks() -> None:
    """Read/Write/... have no documented `updatedToolOutput` schema — the
    hook keeps the old block-on-detection fallback for them rather than
    risk the SDK rejecting a mismatched shape and keeping the original
    (unredacted) output."""
    factory = HANDLER_REGISTRY["scrub_secrets"]
    hook = factory(RuntimeContext(known_secrets=["sk-supersecrettoken123"]))

    result = await hook(
        {"tool_name": "Read", "tool_response": "token: sk-supersecrettoken123"},
        "tool-use-2",
        object(),
    )
    assert result["decision"] == "block"


async def test_scrub_secrets_mcp_tool_uses_updated_mcp_tool_output() -> None:
    """Unchanged behaviour: MCP tools redact via `updatedMCPToolOutput`."""
    factory = HANDLER_REGISTRY["scrub_secrets"]
    hook = factory(RuntimeContext(known_secrets=["sk-supersecrettoken123"]))

    result = await hook(
        {
            "tool_name": "mcp__d3bs__record_context",
            "tool_response": {"note": "token sk-supersecrettoken123"},
        },
        "tool-use-3",
        object(),
    )
    hook_output = result["hookSpecificOutput"]
    assert "sk-supersecrettoken123" not in hook_output["updatedMCPToolOutput"]["note"]


# ---------- structural hooks (C2) -------------------------------------------


def test_structural_hooks_bash_adds_route_and_scrub() -> None:
    result = build_structural_hooks(["Bash"], RuntimeContext(sandbox=_StubSandbox()))
    assert len(result["PreToolUse"]) == 1
    assert result["PreToolUse"][0].matcher == "Bash"
    assert len(result["PostToolUse"]) == 1


def test_structural_hooks_file_tools_add_extended_guard_matcher() -> None:
    result = build_structural_hooks(
        ["Read", "Grep"], RuntimeContext(sandbox=_StubSandbox())
    )
    assert len(result["PreToolUse"]) == 1
    matcher = result["PreToolUse"][0].matcher
    assert "NotebookEdit" in matcher
    assert "LS" in matcher


def test_structural_hooks_recorder_only_agent_still_gets_scrub() -> None:
    """An agent with no native tools at all (recorder-only) still gets
    scrub_secrets — and needs no sandbox for it."""
    result = build_structural_hooks(
        ["mcp__d3bs__record_ticket_analysis"], RuntimeContext(sandbox=None)
    )
    assert "PreToolUse" not in result
    assert len(result["PostToolUse"]) == 1


def test_structural_hooks_dedupes_against_declared_handlers() -> None:
    """An agent that already declares route_bash_to_sandbox in its own
    hooks: block must not get a second, redundant PreToolUse matcher —
    that would double-wrap the rewritten `docker exec` command."""
    result = build_structural_hooks(
        ["Bash"],
        RuntimeContext(sandbox=_StubSandbox()),
        declared_handlers={"route_bash_to_sandbox"},
    )
    assert "PreToolUse" not in result
    assert len(result["PostToolUse"]) == 1  # scrub_secrets: not declared, still added


def test_structural_hooks_bash_without_sandbox_raises() -> None:
    with pytest.raises(ConfigError, match="requires a sandbox"):
        build_structural_hooks(["Bash"], RuntimeContext(sandbox=None))


# ===========================================================================
#  Slice-2 audit sanity — full BUILTIN_AGENTS hook whitelist still binds
#  (folded from test_audit_fixes.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_all_builtin_agents_reference_known_handlers() -> None:
    """Every handler referenced by a built-in agent must resolve.

    This catches the class of typo where a default prompt references a
    handler name we later renamed or removed.
    """
    from d3bs.agents import BUILTIN_AGENTS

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
