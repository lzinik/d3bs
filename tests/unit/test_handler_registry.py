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
)
from d3bs.core.sandbox import ExecResult, Sandbox


class _StubSandbox(Sandbox):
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
