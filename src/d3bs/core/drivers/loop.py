"""The provider-agnostic agent loop (decision #11, PR 3.4).

Two drivers used to duplicate one state machine: messages / tool-call
bookkeeping, the recorder "shallow schema, deep validation, bounce to
repair" doctrine, the native toolbox dispatch, the per-node HTTP request
budget, usage accounting, and cancellation/timeout handling. This module
is the ONE loop; a :class:`WireAdapter` is the only thing that varies
per provider — how a request is shaped on the wire and how a response is
parsed back into the loop's normalised vocabulary.

Vendor neutrality (ARCHITECTURE.md Sec.12 / docs/adr/0003): the loop MAY
use a capability an adapter declares (see :class:`Capabilities`) but
must never DEPEND on one — every adapter must work with every
capability false. Concretely today only ``strict_schemas`` changes the
loop's own behaviour (the tool defs it asks the adapter to build); the
other flags are declarative metadata a caller/telemetry consumer can
inspect, satisfied by every adapter, acted on by none of the loop's
control flow.

``AgentLoopDriver`` implements the same ``StageRunner`` callable
contract the SDK driver does (`core/stage_runner.py`) and mirrors its
observable semantics — see the module docstring that used to live in
``openai_compat.py`` (now `OpenAICompatDriver`, a thin subclass of this
class bound to :class:`~d3bs.core.drivers.openai_wire.OpenAIWireAdapter`)
for the full behavioural spec (system/user-turn split, escalation
handling, terminal mapping order, budgets). Nothing in that spec changed
by this extraction — it is a pure refactor for the OpenAI-compatible
path, verified by the existing driver test suite passing unchanged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Protocol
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

__all__ = [
    "AdapterResponse",
    "AgentLoopDriver",
    "Capabilities",
    "ToolCall",
    "ToolSpec",
    "WireAdapter",
]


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


#: python type -> JSON-schema primitive type name, shared by every adapter
#: that needs to turn a shallow ``{field: type}`` schema into wire JSON.
PY_TO_JSON: dict[type, str] = {
    str: "string", list: "array", bool: "boolean", float: "number", int: "integer", dict: "object",
}

#: short recorder name ("record_context") -> full mcp__d3bs__ name.
_SHORT_TO_FULL = {short_tool_name(full): full for full in TOOL_MODELS}


def join_api_url(base_url: str, path: str) -> str:
    """Join ``base_url`` + ``path`` via RFC 3986 resolution (H4).

    ``base_url`` is validated (no query/fragment) at driver construction,
    but this is the actual defence for the "trailing ``?``" attack: a
    naive ``f"{base_url}/{path}"`` concatenation lets a base URL ending
    in ``?`` swallow the appended path into the query string instead of
    the path, so the request lands back on whatever the base URL alone
    pointed at (e.g. a cloud metadata credentials listing). ``urljoin``
    resolves per RFC 3986 Sec.5.3: since ``path`` is a non-empty relative
    reference, the result's query/fragment always come from ``path``
    (empty here), never from ``base_url``, regardless of what the base
    contains.
    """
    return urljoin(f"{base_url}/", path.lstrip("/"))


# ---------------------------------------------------------------------------
#  The adapter contract
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Capabilities:
    """What a wire adapter's provider can do, declared once per adapter
    instance. Vendor-neutral by construction: the loop reads
    ``strict_schemas`` to decide whether to ask for stricter tool defs
    (see :meth:`WireAdapter.tool_defs`); every other flag is metadata a
    caller (telemetry, tests, an operator's config validation) may
    inspect but that no loop control-flow depends on. A future adapter
    that reports every flag ``False`` still runs the whole loop.
    """

    #: The provider accepts/benefits from a "no partial calls" strict
    #: tool-schema mode (OpenAI's ``strict: true`` structured outputs).
    strict_schemas: bool = False
    #: The provider can return more than one tool call in one turn (both
    #: adapters today do; declared for adapters that might not).
    parallel_tool_calls: bool = True
    #: The wire protocol requires ``max_tokens`` on every request
    #: (Anthropic Messages) rather than merely accepting it (OpenAI).
    max_tokens_required: bool = False
    #: The system prompt travels as a dedicated top-level request field
    #: rather than as the first item of the messages array.
    system_as_param: bool = False


@dataclass(frozen=True)
class ToolSpec:
    """One tool, in the loop's wire-agnostic vocabulary. ``required``
    follows the exact per-tool-kind convention the original OpenAI driver
    used (preserved so the byte-identical acceptance criterion holds):
    ``None`` means "never advertise a required key" (recorder / session
    tools — the shallow-schema, bounce-to-repair doctrine keeps every
    field optional on the wire); a list (possibly empty) means "always
    advertise a required key" (native Read/Write/Edit/Glob/Grep/Bash,
    which do have hard-required arguments).
    """

    name: str
    description: str
    properties: dict[str, Any]
    required: list[str] | None


@dataclass(frozen=True)
class ToolCall:
    """One tool call, normalised: ``arguments`` is always a raw JSON
    text string (OpenAI already sends it that way; Anthropic's
    ``tool_use.input`` is a dict, re-serialised by the adapter so the
    loop's tool-dispatch code never branches on provider)."""

    id: str
    name: str
    arguments: str | None


@dataclass(frozen=True)
class AdapterResponse:
    """One parsed model turn, normalised."""

    #: The provider-shaped assistant turn, appended to ``messages``
    #: VERBATIM by the loop — required so the next request's history is
    #: exactly what that provider expects to see echoed back (OpenAI:
    #: ``{"role": "assistant", "content": ..., "tool_calls": [...]}``;
    #: Anthropic: ``{"role": "assistant", "content": [<raw blocks>]}``).
    assistant_message: Any
    text: str | None
    tool_calls: list[ToolCall]
    stop_reason: str
    #: Normalised usage, keys ``input_tokens``/``output_tokens``/
    #: ``cache_read_input_tokens`` (the SDK vocabulary) — ``None`` when
    #: the response carried no usage block at all.
    usage: dict[str, int] | None = None


class WireAdapter(Protocol):
    """Everything that varies between LLM wire protocols. An adapter is
    stateless per request (the loop owns the conversation and the HTTP
    transport) except for its own fixed configuration (e.g. whether
    strict schemas or prompt caching are turned on for this instance).
    """

    def capabilities(self) -> Capabilities: ...

    def request_path(self) -> str:
        """Relative path (no leading slash) joined onto ``base_url``."""
        ...

    def headers(self, api_key: str | None) -> dict[str, str]: ...

    def tool_defs(self, specs: list[ToolSpec]) -> list[dict[str, Any]]:
        """Turn the loop's wire-agnostic tool specs into this
        provider's tool-definition JSON."""
        ...

    def build_request(
        self,
        *,
        model: str,
        system_prompt: str,
        messages: list[Any],
        tool_defs: list[dict[str, Any]],
        max_tokens: int,
    ) -> dict[str, Any]:
        """The full JSON request body for one turn."""
        ...

    def parse_response(self, data: dict[str, Any]) -> AdapterResponse: ...

    def tool_result_messages(
        self, results: list[tuple[str, str, str]]
    ) -> list[Any]:
        """``results`` is ``[(tool_call_id, tool_name, result_text), ...]``
        for every tool call executed in the turn just finished. Returns
        the message(s) to extend ``messages`` with — one per call for
        OpenAI, one grouped user turn with multiple ``tool_result``
        blocks for Anthropic."""
        ...


def build_tool_specs(
    allowed: list[str], extra_tools: dict[str, SessionTool]
) -> tuple[list[ToolSpec], set[str], set[str]]:
    """Split an agent's tool whitelist into wire-agnostic
    ``(specs, native_names, recorder_shorts)`` — same selection and
    ordering (recorders sorted, then natives sorted, then caller-injected
    session tools sorted) the original OpenAI driver used.
    """
    native = {n for n in allowed if n in NATIVE_TOOL_NAMES}
    recorders = {short_tool_name(n) for n in allowed if n in TOOL_MODELS}
    specs: list[ToolSpec] = []
    for short in sorted(recorders):
        full = _SHORT_TO_FULL[short]
        props = {
            f: {"type": PY_TO_JSON[t]} for f, t in TOOL_SCHEMAS[full].items()
        }
        specs.append(
            ToolSpec(
                name=short, description=TOOL_DESCRIPTIONS[full],
                properties=props, required=None,
            )
        )
    for name in sorted(native):
        schema = NATIVE_TOOL_SCHEMAS[name]
        specs.append(
            ToolSpec(
                name=name, description=schema["description"],
                properties=schema["properties"],
                required=list(schema.get("required", [])),
            )
        )
    for name in sorted(extra_tools):
        tool = extra_tools[name]
        props = {
            f: ({"type": PY_TO_JSON[t]} if isinstance(t, type) else t)
            for f, t in tool.schema.items()
        }
        specs.append(
            ToolSpec(
                name=name, description=tool.description,
                properties=props, required=None,
            )
        )
    return specs, native, recorders


# ---------------------------------------------------------------------------
#  The loop
# ---------------------------------------------------------------------------


class AgentLoopDriver:
    """`StageRunner` over any :class:`WireAdapter`.

    Holds every provider-agnostic piece of state and control flow; the
    adapter only shapes requests and parses responses. See the module
    docstring for the full behavioural spec this preserves from the
    pre-extraction ``OpenAICompatDriver``.
    """

    def __init__(
        self,
        *,
        adapter: WireAdapter,
        driver_label: str,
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
        self._adapter = adapter
        #: Fixed label for `stage.llm_complete`'s `driver` field — e.g.
        #: "openai-compatible" / "anthropic-messages". NOT the same as
        #: `_provider_label` below (which is the endpoint hostname, used
        #: for telemetry attribution): this one preserves the exact log
        #: semantics `OpenAICompatDriver` had before this extraction.
        self._driver_label = driver_label
        # Logger named after the CONCRETE subclass's own module (e.g.
        # "d3bs.core.drivers.openai_compat" for OpenAICompatDriver,
        # "d3bs.core.drivers.anthropic_messages" for
        # AnthropicMessagesDriver) — not "d3bs.core.drivers.loop". This
        # preserves the pre-extraction logger identity
        # `tests/unit/test_openai_compat_driver.py::
        # test_http_error_never_leaks_upstream_body` asserts on, and gives
        # every future adapter driver its own log namespace for free.
        self._log = logging.getLogger(type(self).__module__)
        self._base_url = base_url.rstrip("/")
        # Telemetry-only label (plan Sec.5/Sec.3.9): the host this driver
        # talks to, used as `d3bs.llm.request`'s/`d3bs_llm_requests_total`'s
        # `provider` attribute — never used for routing/validation. Shared
        # across every adapter: it names the endpoint, not the wire format.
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

    @property
    def capabilities(self) -> Capabilities:
        return self._adapter.capabilities()

    # ------------------------------------------------------------------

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
                    "wired up in this driver. Register one via a specialised "
                    "runner (e.g. validator)."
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
        specs, native_names, recorder_shorts = build_tool_specs(
            list(rendered_spec.tools), self._extra_tools
        )
        tool_defs = self._adapter.tool_defs(specs)
        model = rendered_spec.model or self._default_model
        max_turns = rendered_spec.max_iterations or self._default_max_turns
        timeout_seconds = (
            rendered_spec.timeout_seconds
            if rendered_spec.timeout_seconds is not None
            else self._default_timeout_seconds
        )

        # M3: an optional wall-clock deadline (epoch seconds) the caller
        # may pass through the inputs dict — see the module docstring.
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
        # inputs dict — mirrored after every completed turn.
        usage_sink = inputs.get("__usage_sink__") if isinstance(inputs, dict) else None

        # H6: the user turn carries every `<untrusted>`-fenced value the
        # template collected via `untrusted()`; the system prompt never
        # contains that content.
        opening_turn = rendered_spec.user_turn or "Begin."
        messages: list[Any] = [{"role": "user", "content": opening_turn}]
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

            headers = self._adapter.headers(self._api_key)
            body = self._adapter.build_request(
                model=model,
                system_prompt=rendered_spec.prompt,
                messages=messages,
                tool_defs=tool_defs,
                max_tokens=self._default_max_tokens,
            )
            _req_t0 = time.monotonic()
            with telemetry.span(
                "d3bs.llm.request", provider=self._provider_label, model=model,
            ):
                resp = await request_with_retry(
                    lambda: client.post(
                        join_api_url(self._base_url, self._adapter.request_path()),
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
                resp = self._adapter.parse_response(data)
                if resp.usage:
                    saw_usage = True
                    usage_in += int(resp.usage.get("input_tokens") or 0)
                    usage_out += int(resp.usage.get("output_tokens") or 0)
                    usage_cached += int(resp.usage.get("cache_read_input_tokens") or 0)
                _sync_usage_sink()
                # Echo the assistant turn back verbatim (required for tool loops).
                messages.append(resp.assistant_message)
                if not resp.tool_calls:
                    if self._include_assistant_text and resp.text:
                        assistant_texts.append(str(resp.text))
                    return  # the model stopped — normal end of stream
                results: list[tuple[str, str, str]] = []
                for tc in resp.tool_calls:  # parallel calls executed sequentially
                    result_text = await _execute_tool(tc.name, tc.arguments)
                    scrubbed = self._redactor.scrub(result_text)
                    if scrubbed.detections:
                        self._log.warning(
                            "redacted %d secret pattern(s) from %s output",
                            len(scrubbed.detections), tc.name,
                        )
                    results.append((tc.id, tc.name, scrubbed.text))
                messages.extend(self._adapter.tool_result_messages(results))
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
            # never reach the tenant-visible StageResult.error.
            status = e.response.status_code
            detail = e.response.text[:300]
            correlation_id = uuid.uuid4().hex[:12]
            self._log.debug(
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
            self._log, logging.INFO, "stage.llm_complete",
            stage=stage.id, model=model, driver=self._driver_label,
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
