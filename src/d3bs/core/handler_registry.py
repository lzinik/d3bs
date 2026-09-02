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


#: Native tools whose `tool_response` shape we know precisely enough to
#: reconstruct via `updatedToolOutput` (the SDK rejects a mismatched shape
#: and silently keeps the *original*, unredacted output — so we only use
#: this path where we're sure of the shape; everything else still falls
#: back to `block`). Per `claude_agent_sdk.types.PostToolUseHookSpecificOutput`,
#: Bash's output schema is `{"stdout": str, "stderr": str, "interrupted": bool}`.
_UPDATABLE_NATIVE_TOOL_OUTPUTS = frozenset({"Bash"})


def _scrub_secrets_factory(ctx: RuntimeContext):
    """Build a PostToolUse hook that redacts secrets from tool output.

    Three behaviours depending on tool type:
      - **MCP tool** (name starts with `mcp__`): return
        `updatedMCPToolOutput` with redacted content. The LLM sees the
        redacted version, not the original.
      - **Bash**: the installed SDK (>=0.2.144) exposes `updatedToolOutput`,
        which *does* work for native tools as long as the replacement
        matches the tool's own output schema. Bash's schema
        (`stdout`/`stderr`/`interrupted`) is documented and stable, so we
        rebuild it from the scrubbed payload.
      - **Other native tools** (Read, Write, Edit, ...): their exact
        `updatedToolOutput` schema isn't documented/stable enough to
        reconstruct safely — a mismatched shape means the SDK silently
        keeps the ORIGINAL (unredacted) output, which would be worse than
        doing nothing. For these we keep the old **block** behaviour via
        `decision: "block"`: the LLM sees a tool-use-denied message
        instead of the secret.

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

        if tool_name in _UPDATABLE_NATIVE_TOOL_OUTPUTS and isinstance(scrubbed, dict):
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PostToolUse",
                    "updatedToolOutput": {
                        "stdout": scrubbed.get("stdout", ""),
                        "stderr": scrubbed.get("stderr", ""),
                        "interrupted": bool(scrubbed.get("interrupted", False)),
                    },
                    "additionalContext": (
                        f"[d3bs] Redacted {len(detections)} secret "
                        "pattern(s) from this tool's output."
                    ),
                }
            }

        # Native tool with an unknown output schema: can't safely rewrite
        # it, so block to prevent leakage (fallback, per the docstring).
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


# ----------------------------------------------------------------------------
#  Structural guard hooks (C2) — computed from the tool list, not opt-in
# ----------------------------------------------------------------------------

# Bash-family tools that must be routed into the sandbox rather than
# executed on the host.
_BASH_TOOL_NAMES = frozenset({"Bash", "BashOutput", "KillShell"})

# File-family tools that must be confined to the workspace. The matcher
# string is intentionally broader than `guard_file_tools_to_workspace`'s
# own `FILE_TOOL_NAMES` set (`core/hooks.py`): it also covers
# `NotebookEdit` and `LS` so the hook is *invoked* for those tool calls
# too. Until that hook body is updated to recognise them (owned
# separately — see PR notes), those two tool names pass through this
# hook as a no-op; they remain covered by `disallowed_tools` for any
# agent that hasn't explicitly whitelisted them, and by the "no
# sandbox -> refuse" check in the driver.
_FILE_TOOL_NAMES = frozenset(
    {"Read", "Write", "Edit", "MultiEdit", "NotebookEdit", "Glob", "Grep", "LS"}
)
_FILE_TOOL_MATCHER = "Read|Write|Edit|MultiEdit|NotebookEdit|Glob|Grep|LS"


def build_structural_hooks(
    tools: list[str],
    ctx: RuntimeContext,
    *,
    declared_handlers: set[str] | None = None,
) -> dict[str, list[Any]]:
    """Compute the driver-level guard hooks implied by an agent's tool list.

    This is the C2 fix: sandbox routing (`route_bash_to_sandbox`),
    workspace containment (`guard_file_tools_to_workspace`), and secret
    scrubbing (`scrub_secrets`) become a *property of the tools an agent
    whitelists*, computed here — not an opt-in the agent author can
    silently drop by shipping `hooks: {}` (exactly what `PUT /api/agents`
    stores for a UI-edited agent today).

    Rules:
      - Any of `Bash`/`BashOutput`/`KillShell` in `tools` -> `route_bash_to_sandbox`
        matched on `"Bash"`.
      - Any file tool in `tools` -> `guard_file_tools_to_workspace` matched
        on `_FILE_TOOL_MATCHER`.
      - `scrub_secrets` is always added (`PostToolUse`, `.*`).

    `declared_handlers` is the set of handler names the agent's own
    `hooks:` block already references (across every event, from
    `build_hooks`'s input) — a handler already declared there is *not*
    added again here, so an agent that already wires
    `route_bash_to_sandbox` doesn't get a second, redundant PreToolUse
    hook for the same tool (which would double-wrap the rewritten Bash
    command as `docker exec ... sh -c "docker exec ... sh -c <original>"`).

    Callers must ensure `ctx.sandbox is not None` before calling this with
    a `tools` list that intersects the Bash/file tool families —
    `route_bash_to_sandbox` / `guard_file_tools_to_workspace` raise
    `ConfigError` otherwise (same precondition as `build_hooks`).
    """
    from .drivers._sdk import require_claude_sdk

    HookMatcher = require_claude_sdk().HookMatcher
    declared = declared_handlers or set()
    toolset = set(tools)
    result: dict[str, list[Any]] = {}

    def _add(event: str, matcher: str, handler_name: str) -> None:
        if handler_name in declared:
            return
        hook = HANDLER_REGISTRY[handler_name](ctx)
        result.setdefault(event, []).append(HookMatcher(matcher=matcher, hooks=[hook]))

    if toolset & _BASH_TOOL_NAMES:
        _add("PreToolUse", "Bash", "route_bash_to_sandbox")
    if toolset & _FILE_TOOL_NAMES:
        _add("PreToolUse", _FILE_TOOL_MATCHER, "guard_file_tools_to_workspace")
    _add("PostToolUse", ".*", "scrub_secrets")

    return result
