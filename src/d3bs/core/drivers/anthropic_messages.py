"""The Anthropic Messages API wire adapter (decision #11 / PR 3.4).

A second provider of the generic agent loop (`core/drivers/loop.py`) —
plain ``httpx`` against ``POST {base_url}/v1/messages``, no
``anthropic`` SDK (``uv.lock`` is frozen for this PR; the SDK is not
among the already-present extras). This is deliberately NOT the same
code path as the Claude Agent SDK harness (`core/stage_runner.py`,
provider names ``claude-code``/``anthropic``) — that remains an opt-in,
OAuth-backed agentic harness with its own native tools; this adapter is
one plain HTTP wire format among several the generic loop can drive,
selected via ``llm.provider: anthropic-messages``.

Wire specifics:

- ``x-api-key`` (not ``Authorization: Bearer``) + a pinned
  ``anthropic-version`` header.
- the system prompt is a top-level request field, never the first
  message (``Capabilities.system_as_param``); optionally wrapped as a
  single cache-controlled text block when prompt caching is enabled,
  so a static, operator-authored system prompt (H6 — never
  attacker-controlled content) gets cache hits across turns.
- ``max_tokens`` is REQUIRED by this API (``Capabilities.max_tokens_required``
  — informational only; the loop already always sends it for every
  adapter, so this adapter never has to enforce it itself).
- tool defs use ``input_schema`` instead of ``function.parameters``, and
  never advertise a top-level ``strict`` field — Anthropic's tool-use
  format has no OpenAI-style structured-outputs mode, so
  ``Capabilities.strict_schemas`` is permanently ``False`` here (the
  loop must never depend on it, and does not: it merely asks this
  adapter to build tool defs plainly).
- a turn's tool calls arrive as ``tool_use`` content blocks (``input``
  already a parsed dict, re-serialised to a JSON string so the loop's
  tool dispatch never branches on provider); the assistant echo is the
  raw ``content`` block array Anthropic returned, verbatim — required
  so the follow-up request's history is well-formed; the reply to a
  turn's tool calls is ONE user message whose content is a list of
  ``tool_result`` blocks (Anthropic groups them, unlike OpenAI's one
  ``role: tool`` message per call).
- retries (429/5xx) and the per-node HTTP request budget are inherited
  from the loop unchanged — this adapter has no retry logic of its own.
"""

from __future__ import annotations

import json
from typing import Any

import httpx

from ..config import (
    DEFAULT_MAX_ITERATIONS,
    DEFAULT_MAX_TOKENS,
    DEFAULT_PER_NODE_REQUEST_BUDGET,
    DEFAULT_TIMEOUT_SECONDS,
)
from ..toolcore import SessionTool
from .loop import AdapterResponse, AgentLoopDriver, Capabilities, ToolCall, ToolSpec, WireAdapter

__all__ = ["AnthropicMessagesDriver", "AnthropicWireAdapter", "ANTHROPIC_API_VERSION"]

MESSAGES_PATH = "v1/messages"

#: Pinned per Anthropic's versioning scheme (a stable, dated header value
#: rather than "latest") — bump deliberately, in one place, when adopting
#: a new API version; never let it float with an SDK upgrade since this
#: adapter has no SDK dependency to piggy-back a bump on.
ANTHROPIC_API_VERSION = "2023-06-01"


class AnthropicWireAdapter:
    """:class:`WireAdapter` over the Anthropic Messages API.

    ``enable_prompt_caching``: OFF by default. When true, the system
    prompt is sent as a single ``cache_control: {"type": "ephemeral"}``
    text block instead of a plain string — a real behaviour change
    (Anthropic bills/behaves slightly differently for cached vs.
    uncached prompt segments) gated behind an explicit opt-in exactly
    like ``strict_schemas`` on the OpenAI adapter, both because not
    every model on every account supports it and because this PR ships
    with no way to verify it against the real API (no key on this
    machine — see `tests/live/test_anthropic_messages.py`).
    """

    def __init__(self, *, enable_prompt_caching: bool = False) -> None:
        self._enable_prompt_caching = enable_prompt_caching

    def capabilities(self) -> Capabilities:
        return Capabilities(
            strict_schemas=False,
            parallel_tool_calls=True,
            max_tokens_required=True,
            system_as_param=True,
        )

    def request_path(self) -> str:
        return MESSAGES_PATH

    def headers(self, api_key: str | None) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "anthropic-version": ANTHROPIC_API_VERSION,
        }
        if api_key:
            headers["x-api-key"] = api_key
        return headers

    def tool_defs(self, specs: list[ToolSpec]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for s in specs:
            schema: dict[str, Any] = {"type": "object", "properties": s.properties}
            if s.required is not None:
                schema["required"] = s.required
            out.append(
                {"name": s.name, "description": s.description, "input_schema": schema}
            )
        return out

    def build_request(
        self,
        *,
        model: str,
        system_prompt: str,
        messages: list[Any],
        tool_defs: list[dict[str, Any]],
        max_tokens: int,
    ) -> dict[str, Any]:
        system: Any = system_prompt
        if self._enable_prompt_caching:
            system = [
                {
                    "type": "text",
                    "text": system_prompt,
                    "cache_control": {"type": "ephemeral"},
                }
            ]
        body: dict[str, Any] = {
            "model": model,
            "system": system,
            "messages": messages,
            "max_tokens": max_tokens,
        }
        if tool_defs:
            body["tools"] = tool_defs
        return body

    def parse_response(self, data: dict[str, Any]) -> AdapterResponse:
        content = data.get("content")
        if content is None:
            raise RuntimeError("Anthropic response contained no content")
        text_parts = [
            block.get("text", "") for block in content if block.get("type") == "text"
        ]
        text = "\n".join(t for t in text_parts if t) or None
        tool_calls = [
            ToolCall(
                id=block.get("id") or "",
                name=block.get("name") or "",
                arguments=json.dumps(block.get("input") or {}),
            )
            for block in content
            if block.get("type") == "tool_use"
        ]
        assistant_message = {"role": "assistant", "content": content}
        usage_raw = data.get("usage") or {}
        usage = None
        if usage_raw:
            usage = {
                "input_tokens": int(usage_raw.get("input_tokens") or 0),
                "output_tokens": int(usage_raw.get("output_tokens") or 0),
                "cache_read_input_tokens": int(
                    usage_raw.get("cache_read_input_tokens") or 0
                ),
            }
        return AdapterResponse(
            assistant_message=assistant_message,
            text=text,
            tool_calls=tool_calls,
            stop_reason=data.get("stop_reason") or "end_turn",
            usage=usage,
        )

    def tool_result_messages(
        self, results: list[tuple[str, str, str]]
    ) -> list[Any]:
        return [
            {
                "role": "user",
                "content": [
                    {"type": "tool_result", "tool_use_id": call_id, "content": content}
                    for call_id, _name, content in results
                ],
            }
        ]


# mypy/typing note: AnthropicWireAdapter structurally satisfies WireAdapter
# (Protocol) — no explicit inheritance needed; this assignment exists only
# to fail fast (a type-checker error, not a runtime effect) if it drifts.
_: type[WireAdapter] = AnthropicWireAdapter


class AnthropicMessagesDriver(AgentLoopDriver):
    """`StageRunner` over the Anthropic Messages API."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str | None = None,
        default_model: str = "claude-sonnet-5",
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
        enable_prompt_caching: bool = False,
    ) -> None:
        super().__init__(
            adapter=AnthropicWireAdapter(enable_prompt_caching=enable_prompt_caching),
            driver_label="anthropic-messages",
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
