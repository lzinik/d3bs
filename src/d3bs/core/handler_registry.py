"""Security-whitelisted registry of hook-handler factories.

Agent YAMLs (and built-in agent defs) reference hook handlers by *name*
(e.g. `handler: route_bash_to_sandbox`). This module is the only place where
those names resolve to actual Python callables. Users / YAML authors cannot
inject arbitrary Python imports — an unknown name raises `ConfigError`.

A handler factory has signature `Callable[[RuntimeContext], Hook]`. The
RuntimeContext (built per pipeline run) carries the live `Sandbox`,
provider clients, and anything else a hook might need to close over. For
MVP the only contextual dependency is the sandbox; the dataclass is ready
to grow.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # annotation-only; runtime import is lazy in build_hooks
    from claude_agent_sdk import HookMatcher

from .agent_loader import AgentSpec
from .config import ConfigError
from .hooks import (
    PreToolUseHook,
    guard_file_tools_to_workspace,
    route_bash_to_sandbox,
)
from .sandbox import Sandbox
from .secret_scrubber import SecretRedactor


@dataclass
class RuntimeContext:
    """What a hook factory needs at bind time."""

    sandbox: Sandbox | None = None
    # Provider tokens + other known secrets to redact from tool output.
    # Passed by the orchestrator / stage runner so each pipeline run has its
    # own blocklist. Never contains dynamic state — shallow copy is safe.
    known_secrets: list[str] = field(default_factory=list)


HookFactory = Callable[[RuntimeContext], Any]
# NOTE: generic `Any` return (not just PreToolUseHook) because the registry
# now also hosts PostToolUse hooks whose output shape differs.


# ----------------------------------------------------------------------------
#  Default handlers
# ----------------------------------------------------------------------------


def _route_bash_factory(ctx: RuntimeContext) -> PreToolUseHook:
    if ctx.sandbox is None:
        raise ConfigError(
            "Handler 'route_bash_to_sandbox' requires a sandbox but none is bound."
        )
    return route_bash_to_sandbox(ctx.sandbox)


def _guard_file_tools_factory(ctx: RuntimeContext) -> PreToolUseHook:
    if ctx.sandbox is None:
        raise ConfigError(
            "Handler 'guard_file_tools_to_workspace' requires a sandbox but none is bound."
        )
    return guard_file_tools_to_workspace(ctx.sandbox)


_scrub_log = logging.getLogger("d3bs.scrub_secrets")


def _scrub_secrets_factory(ctx: RuntimeContext):
    """Build a PostToolUse hook that redacts secrets from tool output.

    Two behaviours depending on tool type:
      - **MCP tool** (name starts with `mcp__`): return
        `updatedMCPToolOutput` with redacted content. The LLM sees the
        redacted version, not the original.
      - **Native tool** (Bash, Read, Write, ...): the SDK does not expose
        a mechanism to rewrite the output of a native tool, so we
        **block** the tool call via `decision: "block"`. The LLM sees a
        tool-use-denied message instead of the secret.

    False positives are possible with pattern-based detection; to avoid
    breaking benign runs, we only block/redact when `detections` is
    non-empty AND the detection list indicates a high-confidence match.
    """
    redactor = SecretRedactor(known_secrets=ctx.known_secrets)

    async def _hook(
        input_data: dict[str, Any],
        tool_use_id: str,  # noqa: ARG001
        context: Any,  # noqa: ARG001
    ) -> dict[str, Any]:
        tool_name = input_data.get("tool_name", "") or ""
        tool_response = input_data.get("tool_response")
        if tool_response is None:
            return {}

        scrubbed, detections = redactor.scrub_payload(tool_response)
        if not detections:
            return {}

        _scrub_log.warning(
            "Secret-like content detected in %s output — %s",
            tool_name,
            ", ".join(sorted(set(detections))),
        )

        is_mcp_tool = tool_name.startswith("mcp__")
        if is_mcp_tool:
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PostToolUse",
                    "updatedMCPToolOutput": scrubbed,
                    "additionalContext": (
                        f"[d3bs] Redacted {len(detections)} secret "
                        "pattern(s) from this tool's output."
                    ),
                }
            }

        # Native tool: can't modify output; block to prevent leakage.
        return {
            "decision": "block",
            "reason": (
                f"d3bs: output of {tool_name} contained secret-like "
                f"content ({', '.join(sorted(set(detections)))}); "
                "blocked to avoid sending sensitive data to the model. "
                "Try a narrower file or different grep pattern."
            ),
        }

    return _hook


# ----------------------------------------------------------------------------
#  Registry
# ----------------------------------------------------------------------------


HANDLER_REGISTRY: dict[str, HookFactory] = {
    "route_bash_to_sandbox": _route_bash_factory,
    "guard_file_tools_to_workspace": _guard_file_tools_factory,
    "scrub_secrets": _scrub_secrets_factory,
}


def build_hooks(
    spec: AgentSpec,
    ctx: RuntimeContext,
) -> dict[str, list[HookMatcher]]:
    """Translate an `AgentSpec.hooks` (names) to SDK `HookMatcher` (callables)."""
    # Lazy: only the Claude-SDK driver calls this; the generic driver
    # reimplements the guard/scrub semantics natively.
    from .drivers._sdk import require_claude_sdk

    HookMatcher = require_claude_sdk().HookMatcher
    result: dict[str, list[Any]] = {}
    for event, refs in spec.hooks.items():
        matchers: list[Any] = []
        for ref in refs:
            factory = HANDLER_REGISTRY.get(ref.handler)
            if factory is None:
                raise ConfigError(
                    f"Unknown hook handler {ref.handler!r} referenced by agent "
                    f"{spec.name!r}. Known: {sorted(HANDLER_REGISTRY)}."
                )
            hook = factory(ctx)
            matchers.append(
                HookMatcher(
                    matcher=ref.match,
                    hooks=[hook],
                    timeout=ref.timeout_seconds,
                )
            )
        result[event] = matchers
    return result
