"""The OpenAI-compatible chat-completions wire adapter.

One wire protocol covers OpenAI, Ollama, DeepSeek, OpenRouter, Groq,
Gemini's compat endpoint, and corporate gateways. This module is a pure
extraction from the pre-Phase-3 ``OpenAICompatDriver`` — every byte this
adapter puts on the wire when ``strict_schemas`` is off matches what that
driver sent before the generic loop existed (`core/drivers/loop.py`);
`tests/unit/test_openai_compat_driver.py` is the acceptance test for that
claim.

recorder tools use the SAME shallow schemas and the SAME validator as the
SDK MCP server (``toolcore``) — validation failures are tool results the
model retries against, never exceptions.
"""

from __future__ import annotations

from typing import Any

from .loop import AdapterResponse, Capabilities, ToolCall, ToolSpec, WireAdapter

CHAT_COMPLETIONS_PATH = "chat/completions"


class OpenAIWireAdapter:
    """:class:`WireAdapter` over OpenAI-style ``/chat/completions``.

    ``strict_schemas``: when true, every tool def additionally carries
    ``"strict": true`` with ``additionalProperties: false`` and every
    property marked required — OpenAI's structured-outputs mode. OFF by
    default (must not break Ollama and most OpenAI-compatible gateways,
    which either ignore or reject the field) and, when off, produces
    byte-identical tool defs to the pre-Phase-3 driver. Turning it on is
    a real behaviour change for recorder tools: the "shallow schema,
    deep validation, bounce to repair" doctrine assumed every recorder
    field was optional on the wire so a model could omit one and get a
    validation-failure tool result to retry against; strict mode forces
    every property to be present in the same call. Document this before
    enabling it for a recorder-heavy agent.
    """

    def __init__(self, *, strict_schemas: bool = False) -> None:
        self._strict_schemas = strict_schemas

    def capabilities(self) -> Capabilities:
        return Capabilities(
            strict_schemas=self._strict_schemas,
            parallel_tool_calls=True,
            max_tokens_required=False,
            system_as_param=False,
        )

    def request_path(self) -> str:
        return CHAT_COMPLETIONS_PATH

    def headers(self, api_key: str | None) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        return headers

    def tool_defs(self, specs: list[ToolSpec]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for s in specs:
            params: dict[str, Any] = {"type": "object", "properties": s.properties}
            if s.required is not None:
                params["required"] = s.required
            fn: dict[str, Any] = {
                "name": s.name, "description": s.description, "parameters": params,
            }
            if self._strict_schemas:
                fn["strict"] = True
                params["required"] = list(s.properties.keys())
                params["additionalProperties"] = False
            out.append({"type": "function", "function": fn})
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
        body: dict[str, Any] = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                *messages,
            ],
            "max_tokens": max_tokens,
        }
        if tool_defs:
            body["tools"] = tool_defs
            body["tool_choice"] = "auto"
        return body

    def parse_response(self, data: dict[str, Any]) -> AdapterResponse:
        choices = data.get("choices") or []
        if not choices:
            raise RuntimeError("LLM response contained no choices")
        message = choices[0].get("message") or {}
        raw_tool_calls = message.get("tool_calls") or []
        tool_calls = [
            ToolCall(
                id=tc.get("id") or "",
                name=(tc.get("function") or {}).get("name") or "",
                arguments=(tc.get("function") or {}).get("arguments"),
            )
            for tc in raw_tool_calls
        ]
        assistant_message: dict[str, Any] = {
            "role": "assistant",
            "content": message.get("content"),
            **({"tool_calls": raw_tool_calls} if raw_tool_calls else {}),
        }
        usage_raw = data.get("usage") or {}
        usage = None
        if usage_raw:
            details = usage_raw.get("prompt_tokens_details") or {}
            usage = {
                "input_tokens": int(usage_raw.get("prompt_tokens") or 0),
                "output_tokens": int(usage_raw.get("completion_tokens") or 0),
                "cache_read_input_tokens": int(details.get("cached_tokens") or 0),
            }
        return AdapterResponse(
            assistant_message=assistant_message,
            text=message.get("content"),
            tool_calls=tool_calls,
            stop_reason=choices[0].get("finish_reason") or "stop",
            usage=usage,
        )

    def tool_result_messages(
        self, results: list[tuple[str, str, str]]
    ) -> list[Any]:
        return [
            {"role": "tool", "tool_call_id": call_id, "content": content}
            for call_id, _name, content in results
        ]


# mypy/typing note: OpenAIWireAdapter structurally satisfies WireAdapter
# (Protocol) — no explicit inheritance needed; this assignment exists only
# to fail fast (a type-checker error, not a runtime effect) if it drifts.
_: type[WireAdapter] = OpenAIWireAdapter

__all__ = ["OpenAIWireAdapter", "CHAT_COMPLETIONS_PATH"]
