"""The generic, vendor-neutral LLM driver: OpenAI-compatible chat completions.

One wire protocol covers OpenAI, Ollama, DeepSeek, OpenRouter, Groq,
Gemini's compat endpoint, and corporate gateways — over plain httpx with
the existing `request_with_retry`. Zero new dependencies.

Implements the same ``StageRunner`` callable contract as the Claude
driver and mirrors its observable semantics (see the Phase 2 plan's
behavioral spec):

- the system prompt carries the static, operator-authored task (role,
  rules, tool doctrine); the opening user message carries any
  ``<untrusted>``-fenced content the agent's template collected (H6) —
  or the literal ``"Begin."`` when the template fenced nothing
- recorder tools use the SAME shallow schemas and the SAME validator as
  the SDK MCP server (``toolcore``) — validation failures are tool
  results the model retries against, never exceptions
- **escalation does not stop the loop** (parity: the model may keep
  recording outputs after `record_escalation_decision`)
- terminal mapping order: escalation → error → ok; empty outputs are
  still ``ok``; ``token_usage`` only on the ok branch, with OpenAI usage
  keys mapped to the SDK vocabulary (``prompt_tokens → input_tokens``,
  ``completion_tokens → output_tokens``,
  ``prompt_tokens_details.cached_tokens → cache_read_input_tokens``)
- a stage timeout discards captured outputs, exactly like the SDK driver

Documented divergences from the SDK driver:

- ``max_iterations=None`` gets an explicit default cap
  (``default_max_turns``) instead of the SDK's unbounded behavior
- every tool result — native AND recorder — is redacted via
  ``SecretRedactor`` instead of the SDK's block-native-tools workaround
- context-window overflow surfaces as a failed stage with a clear error
  (trimming/compaction is deferred)

M3/17 budgets (all overridable via ``LLMConfig`` / the constructor):

- a per-request ``max_tokens`` cap is always sent in the chat body
- ``max_turns`` (``AgentSpec.max_iterations`` or ``default_max_turns``)
  bounds *turns*; a separate, harder ``per_node_request_budget`` bounds
  actual HTTP *requests* (including ``http_retry`` retries) across the
  whole stage — a turn that needs three attempts to beat a flaky 503
  still only spends one turn but three requests. ``requests_made`` is
  reported back in ``StageResult.token_usage`` either way.
- ``timeout_seconds`` (``AgentSpec.timeout_seconds`` or
  ``default_timeout_seconds``) always applies now — previously a stage
  with no explicit timeout ran unbounded.
- callers may additionally pass a wall-clock ``__deadline__`` (epoch
  seconds, ``time.time()``-based) in the ``inputs`` dict; this driver
  clamps its own timeout to whatever time remains until that deadline.
  This is a hook, not a contract the engine currently honours (M3's
  "cancel node at deadline" needs an engine-side seam this PR does not
  own) — a future scheduler-level fix can populate it per node from
  ``max_duration`` without any driver change.
- callers may also pass a mutable ``__usage_sink__`` dict in ``inputs``;
  this driver mirrors its running token/request totals into it after
  every completed turn, so a caller that cancels this coroutine mid-turn
  (e.g. a disconnected streaming client) can still read out whatever was
  accumulated before cancellation (M5 partial billing).
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx

from .. import telemetry
from ..agent_loader import AgentSpec
from ..config import (
    DEFAULT_MAX_ITERATIONS,
    DEFAULT_MAX_TOKENS,
    DEFAULT_PER_NODE_REQUEST_BUDGET,
    DEFAULT_TIMEOUT_SECONDS,
)
from ..http_retry import request_with_retry
from ..log import log_event
from ..pipeline import StageResult, StageSpec
from ..sandbox import Sandbox
from ..secret_scrubber import SecretRedactor
from ..toolcore import (
    TOOL_DESCRIPTIONS,
    TOOL_MODELS,
    TOOL_SCHEMAS,
    SessionTool,
    ToolCallCapture,
    execute_recorder,
    payload_text,
    short_tool_name,
)
from ..tools import RUN_TESTS_TOOL_NAME
from .native_tools import NATIVE_TOOL_NAMES, NATIVE_TOOL_SCHEMAS, NativeToolbox

_log = logging.getLogger(__name__)


class _RequestBudgetExceeded(Exception):
    """Internal control-flow signal: the per-node HTTP request budget
    (counting retries) was spent before the model finished."""

    def __init__(self, requests_made: int, budget: int) -> None:
        self.requests_made = requests_made
        self.budget = budget
        super().__init__(
            f"exceeded per-node request budget ({requests_made} requests "
            f">= budget {budget}, including retries)"
        )


_PY_TO_JSON = {str: "string", list: "array", bool: "boolean", float: "number", int: "integer", dict: "object"}

#: short recorder name ("record_context") -> full mcp__d3bs__ name.
_SHORT_TO_FULL = {short_tool_name(full): full for full in TOOL_MODELS}


def _join_api_url(base_url: str, path: str) -> str:
    """Join ``base_url`` + ``path`` via RFC 3986 resolution (H4).

    ``base_url`` is validated (no query/fragment) at driver construction,
    but this is the actual defence for the "trailing ``?``" attack: a
    naive ``f"{base_url}/{path}"`` concatenation lets a base URL ending
    in ``?`` swallow the appended path into the query string instead of
    the path, so the request lands back on whatever the base URL alone
    pointed at (e.g. a cloud metadata credentials listing). ``urljoin``
    resolves per RFC 3986 §5.3: since ``path`` is a non-empty relative
    reference, the result's query/fragment always come from ``path``
    (empty here), never from ``base_url``, regardless of what the base
    contains.
    """
    return urljoin(f"{base_url}/", path.lstrip("/"))


def _recorder_tool_def(full_name: str) -> dict[str, Any]:
    props = {
        field: {"type": _PY_TO_JSON[pytype]}
        for field, pytype in TOOL_SCHEMAS[full_name].items()
    }
    return {
        "type": "function",
        "function": {
            "name": short_tool_name(full_name),
            "description": TOOL_DESCRIPTIONS[full_name],
            "parameters": {"type": "object", "properties": props},
        },
    }


def _native_tool_def(name: str) -> dict[str, Any]:
    schema = NATIVE_TOOL_SCHEMAS[name]
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": schema["description"],
            "parameters": {
                "type": "object",
                "properties": schema["properties"],
                "required": schema.get("required", []),
            },
        },
    }


class OpenAICompatDriver:
    """`StageRunner` over an OpenAI-compatible `/chat/completions` endpoint."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str | None = None,
        default_model: str = "gpt-4o-mini",
        known_secrets: list[str] | None = None,
        preferred_test_command: str = "",
        exec_timeout: float = 120.0,
        default_max_turns: int = DEFAULT_MAX_ITERATIONS,
        default_timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        default_max_tokens: int = DEFAULT_MAX_TOKENS,
        per_node_request_budget: int = DEFAULT_PER_NODE_REQUEST_BUDGET,
        request_timeout: float = 120.0,
        include_assistant_text: bool = False,
        client: httpx.AsyncClient | None = None,
        extra_tools: list[SessionTool] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        # Telemetry-only label (plan §5/§3.9): the host this driver talks
        # to, used as `d3bs.llm.request`'s/`d3bs_llm_requests_total`'s
        # `provider` attribute — never used for routing/validation.
        self._provider_label = urlparse(self._base_url).hostname or "unknown"
        self._api_key = api_key
        self._default_model = default_model
        self._redactor = SecretRedactor(known_secrets=list(known_secrets or []))
        self._preferred_test_command = preferred_test_command
        self._exec_timeout = exec_timeout
        self._default_max_turns = default_max_turns
        self._default_timeout_seconds = default_timeout_seconds
        self._default_max_tokens = default_max_tokens
        self._per_node_request_budget = per_node_request_budget
        self._request_timeout = request_timeout
        self._include_assistant_text = include_assistant_text
        self._client = client  # injected = caller-owned (test seam)
        # Caller-owned session tools (copilot canvas editing). A driver
        # constructed with these is bound to ONE session — single-use.
        self._extra_tools: dict[str, SessionTool] = {
            tool.name: tool for tool in (extra_tools or [])
        }

    # ------------------------------------------------------------------

    def _session_tool_def(self, tool: SessionTool) -> dict[str, Any]:
        props = {
            field: {"type": _PY_TO_JSON[pytype]} if isinstance(pytype, type) else pytype
            for field, pytype in tool.schema.items()
        }
        return {
            "type": "function",
            "function": {
                "name": tool.name,
                "description": tool.description,
                "parameters": {"type": "object", "properties": props},
            },
        }

    def _tool_defs(self, allowed: list[str]) -> tuple[list[dict[str, Any]], set[str], set[str]]:
        """Split the agent whitelist into (tool_defs, native_names, recorder_shorts).

        Caller-injected session tools are always advertised — they are
        scoped to this runner instance, not to the agent whitelist."""
        native = {n for n in allowed if n in NATIVE_TOOL_NAMES}
        recorders = {short_tool_name(n) for n in allowed if n in TOOL_MODELS}
        defs = [_recorder_tool_def(_SHORT_TO_FULL[s]) for s in sorted(recorders)]
        defs += [_native_tool_def(n) for n in sorted(native)]
        defs += [
            self._session_tool_def(self._extra_tools[n])
            for n in sorted(self._extra_tools)
        ]
        return defs, native, recorders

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
                    "wired up in OpenAICompatDriver. Register one via a "
                    "specialised runner (e.g. validator)."
                ),
            )
        try:
            rendered_spec = agent_spec.render_with(inputs)
        except Exception as e:
            return StageResult(
                status="failed",
                error=f"stage {stage.id!r} prompt re-render failed: {e}",
            )

        capture = ToolCallCapture()
        toolbox = NativeToolbox(
            workspace=sandbox.workspace_path() if sandbox else None,
            sandbox=sandbox,
            exec_timeout=self._exec_timeout,
            preferred_test_command=self._preferred_test_command,
        )
        tool_defs, native_names, recorder_shorts = self._tool_defs(
            list(rendered_spec.tools)
        )
        model = rendered_spec.model or self._default_model
        max_turns = rendered_spec.max_iterations or self._default_max_turns
        timeout_seconds = (
            rendered_spec.timeout_seconds
            if rendered_spec.timeout_seconds is not None
            else self._default_timeout_seconds
        )

        # M3: an optional wall-clock deadline (epoch seconds) the caller
        # may pass through the inputs dict — see the module docstring.
        # Not a StageSpec/engine field yet (out of this driver's seam);
        # this is the hook a future engine change can populate.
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

        # M5: an optional mutable sink the caller may pass through the
        # inputs dict — mirrored after every completed turn so a caller
        # that cancels this coroutine mid-turn can still bill whatever
        # was accumulated (see the module docstring).
        usage_sink = inputs.get("__usage_sink__") if isinstance(inputs, dict) else None

        # H6: the user turn carries every `<untrusted>`-fenced value the
        # template collected via `untrusted()` (labelled, behind the fixed
        # warning preamble — see `agent_loader.RenderedPrompt`); the system
        # prompt never contains that content. Agents whose template made no
        # `untrusted()` calls get the same fixed opening turn as before.
        opening_turn = rendered_spec.user_turn or "Begin."
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": rendered_spec.prompt},
            {"role": "user", "content": opening_turn},
        ]
        assistant_texts: list[str] = []
        usage_in = usage_out = usage_cached = 0
        saw_usage = False
        requests_made = 0

        owned_client = self._client is None
        client = self._client or httpx.AsyncClient(timeout=self._request_timeout)

        def _sync_usage_sink() -> None:
            if isinstance(usage_sink, dict):
                usage_sink["requests_made"] = requests_made
                if saw_usage:
                    usage_sink["input_tokens"] = usage_in
                    usage_sink["output_tokens"] = usage_out
                    usage_sink["cache_read_input_tokens"] = usage_cached

        async def _one_request() -> dict[str, Any]:
            nonlocal requests_made

            def _count_attempt(_n: int) -> None:
                nonlocal requests_made
                requests_made += 1

            headers = {"Content-Type": "application/json"}
            if self._api_key:
                headers["Authorization"] = f"Bearer {self._api_key}"
            body: dict[str, Any] = {
                "model": model,
                "messages": messages,
                "max_tokens": self._default_max_tokens,
            }
            if tool_defs:
                body["tools"] = tool_defs
                body["tool_choice"] = "auto"
            _req_t0 = time.monotonic()
            with telemetry.span(
                "d3bs.llm.request", provider=self._provider_label, model=model,
            ):
                resp = await request_with_retry(
                    lambda: client.post(
                        _join_api_url(self._base_url, "chat/completions"),
                        json=body,
                        headers=headers,
                    ),
                    label=f"llm chat {stage.id}",
                    on_attempt=_count_attempt,
                )
            telemetry.histogram("d3bs_llm_request_seconds").record(
                time.monotonic() - _req_t0
            )
            telemetry.counter("d3bs_llm_requests_total").add(1, provider=self._provider_label)
            resp.raise_for_status()
            data: dict[str, Any] = resp.json()
            return data

        async def _execute_tool(name: str, raw_args: str | None) -> str:
            try:
                args = json.loads(raw_args) if raw_args else {}
                if not isinstance(args, dict):
                    raise ValueError("arguments must be a JSON object")
            except (json.JSONDecodeError, ValueError) as e:
                return f"Error: tool arguments were not valid JSON: {e}"
            if name in recorder_shorts:
                full = _SHORT_TO_FULL[name]
                if full == RUN_TESTS_TOOL_NAME:
                    return await toolbox.execute_run_tests(args)
                return payload_text(await execute_recorder(full, capture, args))
            if name in native_names:
                return await toolbox.execute(name, args)
            if name in self._extra_tools:
                return await self._extra_tools[name].execute(args)
            return f"Error: tool {name!r} is not available to this agent."

        async def _drive() -> None:
            nonlocal usage_in, usage_out, usage_cached, saw_usage
            for _turn in range(max_turns):
                if requests_made >= self._per_node_request_budget:
                    raise _RequestBudgetExceeded(
                        requests_made, self._per_node_request_budget
                    )
                data = await _one_request()
                usage = data.get("usage") or {}
                if usage:
                    saw_usage = True
                    usage_in += int(usage.get("prompt_tokens") or 0)
                    usage_out += int(usage.get("completion_tokens") or 0)
                    details = usage.get("prompt_tokens_details") or {}
                    usage_cached += int(details.get("cached_tokens") or 0)
                _sync_usage_sink()
                choices = data.get("choices") or []
                if not choices:
                    raise RuntimeError("LLM response contained no choices")
                message = choices[0].get("message") or {}
                tool_calls = message.get("tool_calls") or []
                # Echo the assistant turn back verbatim (required for tool loops).
                messages.append(
                    {
                        "role": "assistant",
                        "content": message.get("content"),
                        **({"tool_calls": tool_calls} if tool_calls else {}),
                    }
                )
                if not tool_calls:
                    if self._include_assistant_text and message.get("content"):
                        assistant_texts.append(str(message["content"]))
                    return  # the model stopped — normal end of stream
                for tc in tool_calls:  # parallel calls executed sequentially
                    fn = tc.get("function") or {}
                    result_text = await _execute_tool(
                        str(fn.get("name") or ""), fn.get("arguments")
                    )
                    scrubbed = self._redactor.scrub(result_text)
                    if scrubbed.detections:
                        _log.warning(
                            "redacted %d secret pattern(s) from %s output",
                            len(scrubbed.detections), fn.get("name"),
                        )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.get("id") or "",
                            "content": scrubbed.text,
                        }
                    )
            # max turns exhausted: mirror the SDK's stream-end -> ok path.

        llm_t0 = time.monotonic()
        try:
            await asyncio.wait_for(_drive(), timeout=timeout_seconds)
        except TimeoutError:
            return StageResult(
                status="failed",
                error=(
                    f"Stage {stage.id!r} exceeded agent "
                    f"timeout_seconds={timeout_seconds}"
                ),
            )
        except _RequestBudgetExceeded as e:
            return StageResult(status="failed", error=f"Stage {stage.id!r} {e}")
        except httpx.HTTPStatusError as e:
            # H4: the upstream body is attacker-controlled when base_url
            # points at a server the caller does not own (SSRF) — it must
            # never reach the tenant-visible StageResult.error. It is used
            # here ONLY to pick which generic message to return, and is
            # logged server-side (DEBUG) behind a correlation id an
            # operator can grep for.
            status = e.response.status_code
            detail = e.response.text[:300]
            correlation_id = uuid.uuid4().hex[:12]
            _log.debug(
                "llm request failed: stage=%r status=%s correlation_id=%s body=%r",
                stage.id, status, correlation_id, detail,
            )
            if "context_length" in detail or "maximum context" in detail:
                error = (
                    f"LLM request failed: context window exceeded for stage "
                    f"{stage.id!r} (no trim/compaction strategy in the generic "
                    f"driver yet) [ref {correlation_id}]"
                )
            else:
                error = f"LLM request failed: HTTP {status} [ref {correlation_id}]"
            return StageResult(status="failed", error=error)
        except Exception as e:
            return StageResult(status="failed", error=f"LLM request raised: {e}")
        finally:
            if owned_client:
                await client.aclose()

        duration_ms = int((time.monotonic() - llm_t0) * 1000)
        # M3/17: requests_made is always reported (the per-node request
        # budget accounting needs it even when the model never returned
        # a usage block, e.g. a provider that omits it entirely).
        token_usage: dict[str, Any] = {"requests_made": requests_made}
        if saw_usage:
            token_usage.update(
                {
                    "input_tokens": usage_in,
                    "output_tokens": usage_out,
                    "cache_read_input_tokens": usage_cached,
                }
            )
        log_event(
            _log, logging.INFO, "stage.llm_complete",
            stage=stage.id, model=model, driver="openai-compatible",
            duration_ms=duration_ms,
            token_input=usage_in if saw_usage else None,
            token_output=usage_out if saw_usage else None,
            requests_made=requests_made,
        )

        def _outputs_with_extras(base: dict[str, Any]) -> dict[str, Any]:
            outputs = {**capture.outputs, **base}
            if self._include_assistant_text and assistant_texts:
                outputs["assistant_text"] = "\n".join(assistant_texts)
            return outputs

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
        return StageResult(
            status="ok",
            outputs=_outputs_with_extras({}),
            token_usage=token_usage,
        )
