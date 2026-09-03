"""Default `StageRunner` that drives `claude_agent_sdk.query()` for a stage.

Responsibilities:
  - Translate an `AgentSpec` (plus resolved stage inputs) into a
    `ClaudeAgentOptions` configuration.
  - Spin up a per-stage MCP tool server (`build_tool_server`) whose tools
    close over a fresh `ToolCallCapture`.
  - Resolve named hook handlers through `HANDLER_REGISTRY` (security whitelist).
  - Consume the async message stream from `query()` until `ResultMessage`.
  - Return a `StageResult` populated from either `capture.outputs`
    (success) or `capture.escalation` (escalated).

The actual SDK entrypoint is injectable (`sdk_query`) so tests can
substitute a fake async iterator — no network, no subprocess, no Claude
credentials needed.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import TYPE_CHECKING, Any, Literal, cast

if TYPE_CHECKING:  # SDK types for annotations only — never imported at runtime
    from claude_agent_sdk import Message, ResultMessage

from . import telemetry
from .agent_loader import AgentSpec
from .config import (
    DEFAULT_MAX_ITERATIONS,
    DEFAULT_PER_NODE_REQUEST_BUDGET,
    DEFAULT_TIMEOUT_SECONDS,
)
from .handler_registry import RuntimeContext, build_hooks, build_structural_hooks
from .log import log_event
from .pipeline import StageResult, StageSpec
from .sandbox import Sandbox
from .tool_server import ToolCallCapture, build_tool_server

_log = logging.getLogger(__name__)


# Type alias for the injectable SDK query function. Quoted subscript so
# the alias evaluates without the optional SDK installed.
SdkQueryFn = Callable[..., AsyncIterator["Message"]]


# ----------------------------------------------------------------------------
#  C2: the deny-by-default tool surface
# ----------------------------------------------------------------------------

# Denylist snapshot of Claude Code / Claude Agent SDK built-in tool names.
# `claude_agent_sdk` is a thin Python wrapper over the Claude Code CLI
# subprocess and does not publish an authoritative enumeration of the
# CLI's built-in tools anywhere importable — this list is maintained by
# hand. If the CLI ships a new built-in tool, it is reachable by any
# agent until this constant is extended (fail-open on unknown tools is
# an accepted gap; `can_use_tool` below is the backstop for it).
SDK_BUILTIN_TOOLS: frozenset[str] = frozenset(
    {
        "Bash",
        "BashOutput",
        "KillShell",
        "Read",
        "Write",
        "Edit",
        "MultiEdit",
        "NotebookEdit",
        "Glob",
        "Grep",
        "LS",
        "WebFetch",
        "WebSearch",
        "Task",
        "TodoWrite",
        "ExitPlanMode",
    }
)

# Tools that require a live sandbox to run safely. Bash-family tools
# execute host-capable commands; Write/Edit-family tools mutate the
# filesystem. Read-only file tools (Read/Glob/Grep/LS) are included too —
# recommendation from the C2 review: without a sandbox, `cwd` falls back
# to the d3bs process's own working directory on the host, so there is
# nowhere safe to contain them. An agent that genuinely needs read-only
# file access with no workspace is a config error, not a silently
# host-scoped run.
_SANDBOX_REQUIRED_TOOLS: frozenset[str] = frozenset(
    {
        "Bash",
        "BashOutput",
        "KillShell",
        "Read",
        "Write",
        "Edit",
        "MultiEdit",
        "NotebookEdit",
        "Glob",
        "Grep",
        "LS",
    }
)


# ----------------------------------------------------------------------------
#  PreCompact hook — injects agent-specific summary instructions
# ----------------------------------------------------------------------------

_COMPACTION_INSTRUCTIONS: dict[str, str] = {
    "implementer": (
        "Summarise exactly: which files you modified (full paths), "
        "the key logic changes made, test outcomes (pass/fail/skip count), "
        "and what still needs to be done. Be specific — file paths and "
        "function names matter."
    ),
    "context_gatherer": (
        "Summarise: the relevant files found (with paths), the "
        "architectural pattern identified, and the proposed implementation "
        "approach. Include any scope split items."
    ),
}

_DEFAULT_COMPACTION_INSTRUCTIONS = (
    "Summarise the work completed so far and what remains to do, "
    "focusing on decisions made and their reasoning."
)


def _make_precompact_hook(stage_id: str) -> Callable:
    """Return a PreCompact hook that logs and injects agent-specific summary instructions."""

    instructions = _COMPACTION_INSTRUCTIONS.get(stage_id, _DEFAULT_COMPACTION_INSTRUCTIONS)

    async def _hook(hook_input: dict, context: Any, agent: Any) -> dict:  # noqa: ARG001
        trigger = hook_input.get("trigger", "auto")
        log_event(
            _log,
            logging.INFO,
            "stage.compaction",
            stage=stage_id,
            trigger=trigger,
        )
        return {"decision": "continue", "custom_instructions": instructions}

    return _hook


async def _stop_hook(hook_input: dict, context: Any, agent: Any) -> dict:  # noqa: ARG001
    """Stop hook — logs token usage for observability. No compaction logic."""
    log_event(
        _log,
        logging.DEBUG,
        "stage.stop",
        stop_hook_active=hook_input.get("stop_hook_active"),
    )
    return {}


class DefaultStageRunner:
    """Runs a single LLM-backed stage via `claude_agent_sdk.query()`.

    Parameters
    ----------
    default_model:
        Applied when `AgentSpec.model is None`. Usually sourced from
        `DevflowConfig.default_model`.
    permission_mode:
        Passed through to `ClaudeAgentOptions`. Defaults to `"default"`.
        The enforced permission model (C2 fix) has three independent
        layers, all computed by this driver from the agent's tool
        whitelist — never opt-in per agent:

          1. `disallowed_tools` = every known SDK built-in tool
             (`SDK_BUILTIN_TOOLS`) minus the agent's whitelist. A
             disallowed tool is removed from the model's context
             entirely — it cannot be called regardless of permission
             mode. This is the primary enforcement point and it holds
             even if `permission_mode="bypassPermissions"` is passed
             explicitly (disallowed_tools is independent of permission
             mode).
          2. `can_use_tool` denies anything not in the whitelist (or
             one of d3bs's own `mcp__d3bs__*` tools) for the callback
             cases `disallowed_tools` doesn't cover — chiefly a tool
             name that isn't in `SDK_BUILTIN_TOOLS` yet. Per the SDK's
             own docs this callback is *not* invoked for tool calls
             already pre-approved via `allowed_tools` or via
             `permission_mode="bypassPermissions"` — with `tools`
             listed bare (no `(...)` specifier) in `allowed_tools`, as
             this driver does, every whitelisted call is pre-approved
             and skips the callback. So under `permission_mode="default"`
             the callback fires only for the residual case above, and
             under `permission_mode="bypassPermissions"` it never fires
             at all (the SDK emits `CanUseToolShadowedWarning`).
          3. Structural guard hooks (`route_bash_to_sandbox`,
             `guard_file_tools_to_workspace`, `scrub_secrets`) are
             injected whenever the corresponding tool family is
             whitelisted, regardless of what the agent's own `hooks:`
             declares — see `handler_registry.build_structural_hooks`.

        `permission_mode="bypassPermissions"` remains reachable only by
        passing it explicitly to this constructor (never the default);
        doing so does NOT bypass layers 1 or 3, only layer 2.
    sdk_query:
        Injected async iterator factory. Defaults to the real SDK entry point;
        tests pass a fake.
    preferred_test_command:
        Optional test-runner command to seed the ``run_tests`` MCP tool's
        per-sandbox detection cache. When non-empty, the implementer's
        first ``run_tests`` call skips the usual `ls`-based sandbox
        detection and uses this value directly. Supplied by the
        orchestrator from the Tier-2 project-profile cache (see
        :mod:`d3bs.core.cache.profile_cache`). Empty string = fall
        back to live detection inside the sandbox (old behaviour).
    """

    def __init__(
        self,
        *,
        default_model: str = "claude-sonnet-5",
        permission_mode: str = "default",
        sdk_query: SdkQueryFn | None = None,
        include_assistant_text: bool = False,
        known_secrets: list[str] | None = None,
        preferred_test_command: str = "",
        extra_tools: list[Any] | None = None,
        default_max_turns: int = DEFAULT_MAX_ITERATIONS,
        default_timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        per_node_request_budget: int = DEFAULT_PER_NODE_REQUEST_BUDGET,
    ) -> None:
        self._default_model = default_model
        self._permission_mode = permission_mode
        if sdk_query is None:
            # The real SDK entry point — requires the `d3bs[claude]` extra.
            from .drivers._sdk import require_claude_sdk

            sdk_query = require_claude_sdk().query
        self._sdk_query = sdk_query
        # Including all assistant turn text in StageResult.outputs bloats logs
        # and isn't used by any current pipeline stage. Opt-in only.
        self._include_assistant_text = include_assistant_text
        # Caller-owned session tools (copilot canvas editing). A runner
        # constructed with these is bound to ONE session — single-use.
        self._extra_tools = list(extra_tools or [])
        # Provider tokens / other known secrets. Threaded into `RuntimeContext`
        # so the PostToolUse `scrub_secrets` hook can redact them from tool
        # output before the LLM's next turn ships back to Anthropic.
        self._known_secrets: list[str] = list(known_secrets or [])
        # Cached tech-stack fact forwarded to `build_tool_server` on every
        # stage call. Empty string = no hint; the tool falls back to
        # sandbox-side detection as before.
        self._preferred_test_command = preferred_test_command
        # M3/17: applied when an AgentSpec omits its own
        # max_iterations/timeout_seconds — previously `max_turns=None`
        # meant the SDK ran genuinely unbounded. `per_node_request_budget`
        # has no direct SDK equivalent (ClaudeAgentOptions has no
        # per-request HTTP-attempt counter to hook), so it is enforced
        # here the only way available: clamping max_turns itself, same
        # as the OpenAI-compatible driver's harder ceiling on top of its
        # own max_turns.
        self._default_max_turns = default_max_turns
        self._default_timeout_seconds = default_timeout_seconds
        self._per_node_request_budget = per_node_request_budget

    async def __call__(
        self,
        stage: StageSpec,
        agent_spec: AgentSpec | None,
        inputs: dict[str, Any],
        sandbox: Sandbox | None,
    ) -> StageResult:
        if agent_spec is None:
            return StageResult(
                status="failed",
                error=(
                    f"Stage {stage.id!r} has no agent and no non-LLM runner is "
                    "wired up in DefaultStageRunner. Register one via a "
                    "specialised runner (e.g. validator)."
                ),
            )

        # Re-render the system prompt with live stage inputs. Upstream stage
        # outputs aren't known when the orchestrator first calls `load_agent`;
        # this is the point where the prompt becomes authoritative.
        try:
            rendered_spec = agent_spec.render_with(inputs)
        except Exception as e:  # noqa: BLE001 — template rendering failure
            return StageResult(
                status="failed",
                error=f"stage {stage.id!r} prompt re-render failed: {e}",
            )

        # C2 fix, item 4: refuse to start the SDK at all when the agent
        # whitelists a sandbox-requiring tool but no sandbox is bound.
        # This is the backstop for callers that don't go through the
        # legacy pipeline's own `StageSpec.needs_sandbox` precondition
        # (`core/pipeline.py`) — notably the AI builder (`core/builder.py`)
        # and the canvas copilot (`core/builder_chat.py`), which both call
        # this driver directly with `sandbox=None`. Both currently only
        # whitelist `mcp__d3bs__*` recorder/session tools, so this never
        # fires for them today; it exists so a future change to either
        # can't silently reach Bash/Write/Edit on the host.
        needed_tools = sorted(_SANDBOX_REQUIRED_TOOLS & set(rendered_spec.tools))
        if sandbox is None and needed_tools:
            return StageResult(
                status="failed",
                error=(
                    f"agent {rendered_spec.name!r} requires a workspace sandbox "
                    f"for tools {needed_tools}"
                ),
            )

        runtime_ctx = RuntimeContext(
            sandbox=sandbox,
            known_secrets=list(self._known_secrets),
        )
        try:
            hooks = build_hooks(rendered_spec, runtime_ctx)
        except Exception as e:  # noqa: BLE001 — bubble up as stage failure
            return StageResult(status="failed", error=f"hook binding failed: {e}")

        # C2 fix, item 3: structural guard hooks, computed from the tool
        # list itself and additive to whatever `hooks:` already declared
        # (de-duplicated by handler name so a declared
        # `route_bash_to_sandbox` isn't wrapped a second time). Safe to
        # call now — the refusal above guarantees `sandbox is not None`
        # whenever `rendered_spec.tools` contains a Bash/file tool, which
        # is the only case `build_structural_hooks` needs a sandbox for.
        declared_handlers = {
            ref.handler for refs in rendered_spec.hooks.values() for ref in refs
        }
        try:
            structural_hooks = build_structural_hooks(
                list(rendered_spec.tools),
                runtime_ctx,
                declared_handlers=declared_handlers,
            )
        except Exception as e:  # noqa: BLE001 — bubble up as stage failure
            return StageResult(status="failed", error=f"hook binding failed: {e}")
        for event, matchers in structural_hooks.items():
            hooks[event] = [*hooks.get(event, []), *matchers]

        capture = ToolCallCapture()
        # S1/T1: only register the tools this agent actually whitelists. Keeps
        # attack surface minimal and eliminates unused tool-schema token cost.
        # `preferred_test_command` pre-seeds the run_tests detection cache
        # from the Tier-2 project profile (empty string = no seed; live
        # detection runs on first call as before).
        mcp_servers, _server_cfg = build_tool_server(
            capture,
            sandbox,
            allowed_tools=list(rendered_spec.tools),
            preferred_test_command=self._preferred_test_command,
            extra_tools=self._extra_tools,
        )

        # Merge PreCompact and Stop hooks into the handler-registry-provided hooks.
        # cast: SDK requires a strict callback Literal-union signature for hooks,
        # but our internal helpers use plain `dict` inputs validated upstream.
        # Runtime SDK classes — lazy so the module imports without the extra.
        from .drivers._sdk import require_claude_sdk

        sdk = require_claude_sdk()
        HookMatcher = sdk.HookMatcher
        ClaudeAgentOptions = sdk.ClaudeAgentOptions
        _AssistantMessage = sdk.AssistantMessage
        _ResultMessage = sdk.ResultMessage
        _TextBlock = sdk.TextBlock

        precompact_matcher = HookMatcher(
            hooks=[cast(Any, _make_precompact_hook(stage.id))]
        )
        stop_matcher = HookMatcher(hooks=[cast(Any, _stop_hook)])
        all_hooks: dict[str, list[Any]] = {
            **hooks,
            "PreCompact": [*hooks.get("PreCompact", []), precompact_matcher],
            "Stop": [*hooks.get("Stop", []), stop_matcher],
        }

        # cast: SDK requires Literal but we validate the value upstream in SandboxConfig
        permission_mode = cast(
            Literal["default", "acceptEdits", "plan", "bypassPermissions"],
            self._permission_mode,
        )

        # C2 fix, item 1: everything the SDK knows how to call natively,
        # minus what this agent actually whitelists, is removed from the
        # model's context entirely (`disallowed_tools` — not merely
        # unapproved). `mcp__d3bs__*` tool names are never in
        # `SDK_BUILTIN_TOOLS`, so recorder/session tools are unaffected.
        disallowed_tools = sorted(SDK_BUILTIN_TOOLS - set(rendered_spec.tools))

        # C2 fix, item 2: the allow-set for `can_use_tool` mirrors exactly
        # what's passed as `allowed_tools` below (whitelist + this
        # session's own MCP tools).
        allowed_tool_names = list(rendered_spec.tools) + [
            f"mcp__d3bs__{t.name}" for t in self._extra_tools
        ]
        allowed_tool_set = set(allowed_tool_names)

        async def _can_use_tool(
            tool_name: str, tool_input: dict[str, Any], ctx: Any
        ) -> Any:  # noqa: ARG001 — tool_input/ctx required by SDK signature
            if tool_name in allowed_tool_set:
                return sdk.PermissionResultAllow()
            return sdk.PermissionResultDeny(
                message=(
                    f"d3bs: {tool_name!r} is not in this agent's tool "
                    "whitelist; denied by the driver's default-deny "
                    "permission policy."
                ),
            )

        # M3/17: an agent that omits max_iterations no longer runs with
        # max_turns=None (genuinely unbounded) — it falls back to
        # default_max_turns, then that (or an agent's own explicit
        # max_iterations) is clamped to per_node_request_budget as the
        # closest available stand-in for a hard per-node HTTP-request
        # ceiling (the SDK gives this driver no lower-level attempt
        # count to enforce a budget against directly).
        effective_max_turns = min(
            rendered_spec.max_iterations or self._default_max_turns,
            self._per_node_request_budget,
        )
        timeout_seconds = (
            rendered_spec.timeout_seconds
            if rendered_spec.timeout_seconds is not None
            else self._default_timeout_seconds
        )
        # An optional wall-clock deadline (epoch seconds) the caller may
        # pass through the inputs dict — mirrors OpenAICompatDriver's
        # hook (see its module docstring). Not a StageSpec/engine field
        # yet; this is the seam a future engine change can populate.
        raw_deadline = inputs.get("__deadline__") if isinstance(inputs, dict) else None
        if isinstance(raw_deadline, int | float):
            remaining = raw_deadline - time.time()
            if remaining <= 0:
                return StageResult(
                    status="failed",
                    error=(
                        f"Stage {stage.id!r} started after its wall-clock "
                        "deadline; not attempting any LLM call"
                    ),
                )
            timeout_seconds = min(timeout_seconds, remaining)

        options = ClaudeAgentOptions(
            system_prompt=rendered_spec.prompt,
            # Session tools ride the permission whitelist under their
            # full MCP names — the second enforcement point.
            allowed_tools=allowed_tool_names,
            disallowed_tools=disallowed_tools,
            can_use_tool=cast(Any, _can_use_tool),
            mcp_servers=mcp_servers,
            model=rendered_spec.model or self._default_model,
            permission_mode=permission_mode,
            max_turns=effective_max_turns,
            # cast: SDK uses TypedDict with Literal keys, but we build the dict
            # dynamically from agent specs validated at load time.
            hooks=cast(Any, all_hooks),
            cwd=sandbox.workspace_path() if sandbox else None,
        )

        collect_text = self._include_assistant_text

        async def _drive_query() -> tuple[list[str], ResultMessage | None]:
            # T2: only walk AssistantMessage blocks when the caller opted in
            # to `include_assistant_text`. For the common (opt-out) case, we
            # skip iteration entirely and save both CPU and memory on long
            # think-heavy runs where the LLM emits a lot of text blocks.
            assistant_texts: list[str] = []
            result_message: ResultMessage | None = None
            # H6: the opening user turn carries every `<untrusted>`-fenced
            # value the template collected via `untrusted()` (labelled,
            # behind the fixed warning preamble — see
            # `agent_loader.RenderedPrompt`). `rendered_spec.prompt`
            # (the system prompt) never contains that content. Agents
            # whose template made no `untrusted()` calls get the same
            # fixed opening turn as before.
            opening_turn = rendered_spec.user_turn or "Begin."
            async for msg in self._sdk_query(prompt=opening_turn, options=options):
                if isinstance(msg, _ResultMessage):
                    result_message = msg
                elif collect_text and isinstance(msg, _AssistantMessage):
                    for block in msg.content:
                        if isinstance(block, _TextBlock):
                            assistant_texts.append(block.text)
            return assistant_texts, result_message

        # S2/M3: wall-clock timeout — AgentSpec.timeout_seconds, or the
        # driver default, or less if a wall-clock deadline is nearer
        # (see timeout_seconds computation above). Always applies now;
        # previously an agent with no explicit timeout_seconds ran with
        # no wall-clock bound at all.
        sdk_t0 = time.monotonic()
        try:
            with telemetry.span(
                "d3bs.llm.request", provider="anthropic", model=options.model,
            ):
                assistant_texts, result_message = await asyncio.wait_for(
                    _drive_query(), timeout=timeout_seconds
                )
            telemetry.histogram("d3bs_llm_request_seconds").record(
                time.monotonic() - sdk_t0
            )
            telemetry.counter("d3bs_llm_requests_total").add(1, provider="anthropic")
        except TimeoutError:
            return StageResult(
                status="failed",
                error=(
                    f"Stage {stage.id!r} exceeded agent timeout_seconds="
                    f"{timeout_seconds}"
                ),
            )
        except Exception as e:  # noqa: BLE001
            return StageResult(status="failed", error=f"SDK query raised: {e}")
        sdk_duration_ms = int((time.monotonic() - sdk_t0) * 1000)

        # --- terminal state resolution ---

        # T2: `assistant_text` is opt-in. By default, pipeline outputs are
        # just the structured capture — the raw LLM prose is noise for most
        # stages and bloats logs/snapshots.
        def _outputs_with_extras(extras: dict[str, Any]) -> dict[str, Any]:
            merged: dict[str, Any] = {**capture.outputs, **extras}
            if self._include_assistant_text:
                merged["assistant_text"] = "\n".join(assistant_texts)
            return merged

        if capture.escalation is not None:
            return StageResult(
                status="escalated",
                outputs=_outputs_with_extras(
                    {
                        "escalation_reason": capture.escalation.reason,
                        "escalation_severity": capture.escalation.severity,
                    }
                ),
                error=f"agent escalated: {capture.escalation.reason}",
            )

        if result_message is not None and result_message.is_error:
            return StageResult(
                status="failed",
                error=f"SDK reported error: {getattr(result_message, 'result', 'unknown')}",
                outputs=capture.outputs,
            )

        raw_usage = getattr(result_message, "usage", None) if result_message else None
        tu: dict[str, Any] = (
            dict(raw_usage) if isinstance(raw_usage, dict)
            else (dict(raw_usage.__dict__) if raw_usage is not None else {})
        )
        # M3/17: requests_made is the closest proxy the SDK exposes to
        # "how many HTTP requests did this attempt spend" — its own
        # internal turn count. Reported even when the SDK returned no
        # usage block at all, mirroring OpenAICompatDriver.
        if result_message is not None:
            tu["requests_made"] = result_message.num_turns
        log_event(
            _log,
            logging.INFO,
            "stage.sdk_complete",
            stage=stage.id,
            model=rendered_spec.model or self._default_model,
            duration_ms=sdk_duration_ms,
            token_input=tu.get("input_tokens"),
            token_output=tu.get("output_tokens"),
            token_cache_read=tu.get("cache_read_input_tokens"),
            token_cache_write=tu.get("cache_creation_input_tokens"),
            requests_made=tu.get("requests_made"),
        )
        return StageResult(
            status="ok",
            outputs=_outputs_with_extras({}),
            token_usage=tu or None,
        )


__all__ = ["DefaultStageRunner", "SDK_BUILTIN_TOOLS"]


# Vendor-explicit alias: the Claude-Agent-SDK driver behind the neutral
# `StageRunner` contract. `DefaultStageRunner` remains for back-compat.
ClaudeSdkDriver = DefaultStageRunner
