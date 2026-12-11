# ADR 0003: Driver convergence — the generic loop is the reference runtime

- Status: accepted
- Date: 2026-09-04
- Decision owner: the user (decision #5 / #11 in the 2026-09-02 internal security review (not published), Sec.2)

## Context

Before this PR, d3bs had two agent execution paths behind the same
`StageRunner` seam and the label "vendor neutral":

- `OpenAICompatDriver` (`core/drivers/openai_compat.py`): a hand-rolled
  agent loop over plain `httpx` and any OpenAI-style
  `/chat/completions` endpoint, reimplementing Read/Write/Edit/Glob/
  Grep/Bash itself (`core/drivers/native_tools.py`) because a bare chat
  API has no native tools.
- `ClaudeSdkDriver` (`core/stage_runner.py`): a thin wrapper around the
  Claude Agent SDK, an OAuth-backed AGENTIC HARNESS with its own native
  tools, its own permission model, its own loop internals we do not
  own or control.

These are not two implementations of one thing. One is a loop this
codebase owns end to end; the other is a foreign harness. Calling both
"vendor neutral" hid a real asymmetry: the SDK path could silently pick
up harness-level behaviour changes (tool semantics, permission
defaults) that the OpenAI path could never diverge into, and no
provider other than OpenAI-style chat completions could be added
without reimplementing the whole loop again from scratch. Anthropic's
own Messages API — a plain HTTP endpoint like OpenAI's, not an agentic
harness — had no driver at all, so the one first-party model provider
this project is built around could only be reached through the heavy,
opinionated SDK harness or not at all.

Decision #11 (2026-09-02 review, Sec.2): *"Two agent runtimes behind
'vendor neutral.' The SDK path is an agentic harness; the OpenAI path
is a homegrown loop with reimplemented tools. Make the generic loop the
reference and add Anthropic Messages as one provider of it; keep the
Claude Code harness as an opt-in feature; use strict schemas where a
provider has them (neutrality forbids depending on a capability, not
using it)."* Decision #5 in this PR's brief additionally fixes the
provider *naming*: the harness needed an honest name distinct from the
vendor it happens to run Claude through, without breaking the one
deployment this codebase runs today (`llm.provider: anthropic` riding
Claude Code OAuth, no API key on this machine).

## Decision

1. **The generic agent loop is the reference runtime.** Extract the
   provider-agnostic state machine — messages/tool-call bookkeeping,
   the "shallow schema, deep validation, bounce to repair" recorder
   doctrine, native toolbox dispatch, the per-node HTTP request budget,
   usage accounting, cancellation — out of `OpenAICompatDriver` into
   `core/drivers/loop.py::AgentLoopDriver`. It is parameterised by a
   `WireAdapter` Protocol: `capabilities()`, `request_path()`,
   `headers()`, `tool_defs()`, `build_request()`, `parse_response()`,
   `tool_result_messages()`. `OpenAICompatDriver` becomes a thin
   binding of this loop to `OpenAIWireAdapter`
   (`core/drivers/openai_wire.py`) — a pure refactor, verified by the
   pre-existing driver test suite passing with its assertions
   unchanged (they check the exact wire request body).
2. **Anthropic Messages becomes a second provider of that same loop.**
   `AnthropicMessagesDriver` + `AnthropicWireAdapter`
   (`core/drivers/anthropic_messages.py`) over plain `httpx` — `POST
   {base_url}/v1/messages`, `x-api-key` + a pinned `anthropic-version`,
   system prompt as a top-level field, `tools` with `input_schema`,
   `tool_use`/`tool_result` content blocks, `max_tokens` always sent.
   No `anthropic` SDK dependency (`uv.lock` is frozen for this PR).
   Selected via `llm.provider: anthropic-messages`.
3. **The Claude Code (SDK) harness stays available, as an explicit
   opt-in, never the reference.** New provider name `claude-code`
   names it honestly; `anthropic` is kept as a permanent ALIAS of it
   (`core/config.py::CLAUDE_CODE_PROVIDER_ALIASES`) so the live
   deployment's `llm.provider: anthropic` does not change meaning —
   `build_driver` logs one INFO line suggesting the explicit name, never
   a warning (a working configuration should not be nagged at). Hosted
   `serve`/`worker` mode refuses both names unconditionally
   (`tenant_runtime.py`) — it reads its key from the process
   environment, incompatible with per-tenant credentials, and decision
   #1 keeps hosted "private beta, trusted tenants, generic driver only"
   until task-per-run isolation exists.
4. **Capability flags, used but never depended on.** Each `WireAdapter`
   declares a `Capabilities` set: `strict_schemas`, `parallel_tool_calls`,
   `max_tokens_required`, `system_as_param`. Only `strict_schemas` has
   loop-observable behaviour today (see "What 'vendor-neutral' means"
   below); the rest are declarative metadata a caller may inspect. A
   future adapter that reports every flag `False` must still run the
   whole loop correctly — that is the neutrality test.

## What "vendor-neutral" means here

Neutrality never meant "every provider behaves identically" — it means
**the loop may use a capability a provider opts into, but must never
assume one exists.** Concretely:

- The OpenAI adapter's `strict_schemas` flag (default OFF, config field
  `LLMConfig.openai_strict_schemas`) makes the loop ask for OpenAI's
  `strict: true` structured-outputs tool defs. Turning it on is a real
  behaviour change — it forces every recorder-tool property to be
  required in one call, trading away the "omit a field, get a
  validation-failure tool result to retry against" doctrine for that
  provider. It stays off by default because most OpenAI-compatible
  gateways (Ollama included) either ignore or reject the field, and
  because every existing test's recorded wire body must stay
  byte-identical with it off.
- The Anthropic adapter's `enable_prompt_caching` flag (default OFF,
  `LLMConfig.anthropic_prompt_caching`) wraps the system prompt in a
  `cache_control: ephemeral` block. Off by default: this PR ships with
  no Anthropic API key on this machine to verify it against the real
  API (`tests/live/test_anthropic_messages.py` is env-gated,
  `ANTHROPIC_LIVE=1` + `ANTHROPIC_API_KEY`, and skips here).
- Neither flag is read anywhere in `AgentLoopDriver`'s own control flow
  except the one `tool_defs()` call for `strict_schemas` — the loop
  never branches on `max_tokens_required` or `system_as_param` (both
  adapters already always send `max_tokens`; each adapter privately
  decides how to carry the system prompt on its own wire).

## The harness's role

The Claude Agent SDK harness is not "a worse version of the loop" — it
is a different kind of thing: an agentic harness with OAuth
authentication, its own native tool implementations, and its own
permission/hook model (Phase 0's `disallowed_tools`/guard-hook work).
It stays because it is the user's live, working setup and because it
offers things the generic loop does not attempt to reproduce (OAuth
auth with no API key, the SDK's own tool semantics). It is explicitly
NOT the reference: no future feature should require a capability only
the harness has, and hosted mode never runs it.

## What a third adapter needs to implement

Anything that speaks HTTP with a request/response shape (a new
provider, a new gateway convention) implements `WireAdapter`:

```python
class WireAdapter(Protocol):
    def capabilities(self) -> Capabilities: ...
    def request_path(self) -> str: ...
    def headers(self, api_key: str | None) -> dict[str, str]: ...
    def tool_defs(self, specs: list[ToolSpec]) -> list[dict[str, Any]]: ...
    def build_request(self, *, model, system_prompt, messages, tool_defs, max_tokens) -> dict: ...
    def parse_response(self, data: dict) -> AdapterResponse: ...
    def tool_result_messages(self, results: list[tuple[str, str, str]]) -> list[Any]: ...
```

It must normalise every response into `AdapterResponse` (assistant
message to echo verbatim, plain text, a `list[ToolCall]` with
`arguments` always a JSON text string regardless of the wire's native
shape, a stop reason, normalised usage). It must NOT assume the loop
will retry, budget, or time it out differently than any other
adapter — those stay entirely the loop's job
(`core/http_retry.py::request_with_retry`, the per-node request budget,
`asyncio.wait_for`). Something that is not a plain request/response
HTTP wire format (a streaming-only protocol, a fundamentally different
agentic harness) is a new `StageRunner`, not a new `WireAdapter` — see
`ClaudeSdkDriver` for that shape.

## Consequences

- `core/drivers/openai_compat.py` shrank from a 531-line
  self-contained driver to a ~110-line binding of the loop to
  `OpenAIWireAdapter`; every behaviour it documented is preserved
  (verified by the unchanged assertions in
  `tests/unit/test_openai_compat_driver.py`).
- Anthropic's own API is now reachable without the SDK harness — a
  path that did not exist before this PR — while the harness itself is
  untouched (no behaviour change, `core/stage_runner.py` unmodified).
- `LLMConfig.provider` grows two values (`claude-code`,
  `anthropic-messages`) with `anthropic` staying a stable alias
  forever, not a deprecation — there is no plan to remove it.
- Hosted BYO tenants gain a first-class Anthropic option
  (`anthropic-messages`) instead of only OpenAI-compatible gateways.
- The next HTTP provider (Azure OpenAI with its own auth quirks, a
  Bedrock-fronted endpoint, etc.) is one `WireAdapter` file, not a
  fork of the whole loop.

## Alternatives considered

- **Keep two loops, add a third for Anthropic.** Rejected: compounds
  the exact problem decision #11 names — every new provider
  reimplements retry/budget/cancellation/native-tool-dispatch from
  scratch, and the three loops drift.
- **Fold the SDK harness into the generic loop as "just another
  adapter."** Rejected: the harness is not a request/response wire
  format — it owns its own multi-turn conversation, its own tool
  execution, and OAuth session state the loop has no seam for. Forcing
  it into `WireAdapter` would either strip those capabilities or leak
  harness-specific control flow into the "generic" loop, defeating the
  point.
- **Rename `anthropic` to `claude-code` outright, no alias.** Rejected:
  breaks the one real deployment this codebase runs (this machine's
  `llm.provider: anthropic`) for a naming cleanup with no functional
  benefit. An alias costs one dict entry and one log line.
