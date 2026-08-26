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

from .agent_loader import AgentSpec
from .handler_registry import RuntimeContext, build_hooks
from .log import log_event
from .pipeline import StageResult, StageSpec
from .sandbox import Sandbox
from .tool_server import ToolCallCapture, build_tool_server

_log = logging.getLogger(__name__)


# Type alias for the injectable SDK query function. Quoted subscript so
# the alias evaluates without the optional SDK installed.
SdkQueryFn = Callable[..., AsyncIterator["Message"]]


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
        Passed through to `ClaudeAgentOptions`. Defaults to `"bypassPermissions"`
        because the sandbox + hooks + whitelist ARE the permission model —
        adding interactive approvals on top would break daemon operation.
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
        permission_mode: str = "bypassPermissions",
        sdk_query: SdkQueryFn | None = None,
        include_assistant_text: bool = False,
        known_secrets: list[str] | None = None,
        preferred_test_command: str = "",
        extra_tools: list[Any] | None = None,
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

        runtime_ctx = RuntimeContext(
            sandbox=sandbox,
            known_secrets=list(self._known_secrets),
        )
        try:
            hooks = build_hooks(rendered_spec, runtime_ctx)
        except Exception as e:  # noqa: BLE001 — bubble up as stage failure
            return StageResult(status="failed", error=f"hook binding failed: {e}")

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
        options = ClaudeAgentOptions(
            system_prompt=rendered_spec.prompt,
            # Session tools ride the permission whitelist under their
            # full MCP names — the second enforcement point.
            allowed_tools=list(rendered_spec.tools)
            + [f"mcp__d3bs__{t.name}" for t in self._extra_tools],
            mcp_servers=mcp_servers,
            model=rendered_spec.model or self._default_model,
            permission_mode=permission_mode,
            max_turns=rendered_spec.max_iterations,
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
            async for msg in self._sdk_query(prompt="Begin.", options=options):
                if isinstance(msg, _ResultMessage):
                    result_message = msg
                elif collect_text and isinstance(msg, _AssistantMessage):
                    for block in msg.content:
                        if isinstance(block, _TextBlock):
                            assistant_texts.append(block.text)
            return assistant_texts, result_message

        # S2: wall-clock timeout from AgentSpec.timeout_seconds (if set).
        sdk_t0 = time.monotonic()
        try:
            if rendered_spec.timeout_seconds is not None:
                assistant_texts, result_message = await asyncio.wait_for(
                    _drive_query(), timeout=rendered_spec.timeout_seconds
                )
            else:
                assistant_texts, result_message = await _drive_query()
        except TimeoutError:
            return StageResult(
                status="failed",
                error=(
                    f"Stage {stage.id!r} exceeded agent timeout_seconds="
                    f"{rendered_spec.timeout_seconds}"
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

        token_usage = getattr(result_message, "usage", None) if result_message else None
        tu = token_usage if isinstance(token_usage, dict) else (
            token_usage.__dict__ if token_usage is not None else {}
        )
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
        )
        return StageResult(
            status="ok",
            outputs=_outputs_with_extras({}),
            token_usage=token_usage,
        )


__all__ = ["DefaultStageRunner"]


# Vendor-explicit alias: the Claude-Agent-SDK driver behind the neutral
# `StageRunner` contract. `DefaultStageRunner` remains for back-compat.
ClaudeSdkDriver = DefaultStageRunner
