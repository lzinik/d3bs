"""The generic, vendor-neutral LLM driver: OpenAI-compatible chat completions.

PR 3.4 (driver convergence, decision #11): the state machine this driver
used to own directly now lives in `core/drivers/loop.py` as
``AgentLoopDriver`` — a provider-agnostic agent loop shared with the
Anthropic Messages driver (`core/drivers/anthropic_messages.py`).
``OpenAICompatDriver`` is a thin binding of that loop to
:class:`~d3bs.core.drivers.openai_wire.OpenAIWireAdapter`; every
behaviour documented below is unchanged from before the extraction —
this is a pure refactor, verified by
`tests/unit/test_openai_compat_driver.py` passing with no changes to
its assertions (they check the exact wire request shape).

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
- terminal mapping order: escalation -> error -> ok; empty outputs are
  still ``ok``; ``token_usage`` only on the ok branch, with OpenAI usage
  keys mapped to the SDK vocabulary (``prompt_tokens -> input_tokens``,
  ``completion_tokens -> output_tokens``,
  ``prompt_tokens_details.cached_tokens -> cache_read_input_tokens``)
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
- callers may also pass a mutable ``__usage_sink__`` dict in ``inputs``;
  this driver mirrors its running token/request totals into it after
  every completed turn.
"""

from __future__ import annotations

import httpx

from ..config import (
    DEFAULT_MAX_ITERATIONS,
    DEFAULT_MAX_TOKENS,
    DEFAULT_PER_NODE_REQUEST_BUDGET,
    DEFAULT_TIMEOUT_SECONDS,
)
from ..toolcore import SessionTool
from .loop import AgentLoopDriver
from .openai_wire import OpenAIWireAdapter

__all__ = ["OpenAICompatDriver"]


class OpenAICompatDriver(AgentLoopDriver):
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
        strict_schemas: bool = False,
    ) -> None:
        super().__init__(
            adapter=OpenAIWireAdapter(strict_schemas=strict_schemas),
            driver_label="openai-compatible",
            base_url=base_url,
            api_key=api_key,
            default_model=default_model,
            known_secrets=known_secrets,
            preferred_test_command=preferred_test_command,
            exec_timeout=exec_timeout,
            default_max_turns=default_max_turns,
            default_timeout_seconds=default_timeout_seconds,
            default_max_tokens=default_max_tokens,
            per_node_request_budget=per_node_request_budget,
            request_timeout=request_timeout,
            include_assistant_text=include_assistant_text,
            client=client,
            extra_tools=extra_tools,
        )
