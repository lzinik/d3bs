"""AnthropicMessagesDriver: scripted multi-turn conversations over
MockTransport (fine-grained wire assertions, mirroring
test_openai_compat_driver.py's shape) plus a couple of end-to-end passes
through the real, threaded ``FakeAnthropicServer``
(scripts/fake_llm.py) — proving the adapter works over an actual socket
and that ``x-api-key`` is recorded verbatim on the wire, not just in a
mocked transport's in-process call.

PR 3.4 acceptance criterion 2 (driver-convergence brief): recorder-tool
turn with validation bounce, native tool turn, multi-tool-call reply,
``max_tokens``, system param, ``cache_control`` when prompt caching is
enabled, request-budget exhaustion, HTTP 429 retry, 401 -> clear error.
The "base URL rejected by the egress policy -> no request" criterion is
covered at the ``build_driver`` level in
``tests/unit/test_driver_integration.py`` (that is where base_url
resolution happens for this driver) rather than duplicated here.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import httpx

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.drivers.anthropic_messages import AnthropicMessagesDriver
from d3bs.core.pipeline import StageSpec
from d3bs.core.sandbox import ExecResult
from d3bs.core.tools import CI_DIAGNOSIS_TOOL_NAME

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from fake_llm import FakeAnthropicServer

# ---------------------------------------------------------------------------
#  Helpers (mirrors test_openai_compat_driver.py's shape, Anthropic wire shape)
# ---------------------------------------------------------------------------


class FakeSandbox:
    def __init__(self, workspace: str) -> None:
        self._ws = workspace
        self.cmds: list[str] = []

    def workspace_path(self) -> str:
        return self._ws

    async def exec(self, command: str, timeout: float = 60.0, env: Any = None) -> ExecResult:
        self.cmds.append(command)
        return ExecResult(0, "sandbox-out", "")


def _tool_use(name: str, input_: dict[str, Any] | str, block_id: str = "toolu_1") -> dict[str, Any]:
    # A malformed-JSON test needs to smuggle a raw non-JSON string through
    # `input` — real Anthropic responses never do this (input is always a
    # parsed object), but the adapter must still cope the way the OpenAI
    # adapter copes with a malformed `arguments` string.
    return {"type": "tool_use", "id": block_id, "name": name, "input": input_}


def _aresp(
    *,
    tool_uses: list[dict[str, Any]] | None = None,
    text: str | None = None,
    usage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    content: list[dict[str, Any]] = []
    if text is not None:
        content.append({"type": "text", "text": text})
    if tool_uses:
        content.extend(tool_uses)
    body: dict[str, Any] = {
        "id": "msg_1", "type": "message", "role": "assistant",
        "content": content,
        "stop_reason": "tool_use" if tool_uses else "end_turn",
    }
    if usage is not None:
        body["usage"] = usage
    return body


def _driver_with(
    responses: list[dict[str, Any] | httpx.Response],
    **kw: Any,
) -> tuple[AnthropicMessagesDriver, list[dict[str, Any]], list[dict[str, str]]]:
    """Driver wired to a MockTransport that pops scripted responses.
    Also records every request's headers (for x-api-key assertions)."""
    requests: list[dict[str, Any]] = []
    headers_seen: list[dict[str, str]] = []
    queue = list(responses)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        headers_seen.append(dict(request.headers))
        item = queue.pop(0) if queue else _aresp(text="done")
        if isinstance(item, httpx.Response):
            return item
        return httpx.Response(200, json=item)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = AnthropicMessagesDriver(
        base_url=kw.pop("base_url", "http://llm.example"),
        api_key=kw.pop("api_key", "test-key"),
        default_model=kw.pop("default_model", "test-model"),
        client=client,
        **kw,
    )
    return driver, requests, headers_seen


def _spec(
    *,
    tools: list[str],
    prompt: str = "You are the test agent for ticket {{ ticket }}.",
    max_iterations: int | None = 8,
    timeout_seconds: float | None = None,
    model: str | None = None,
) -> AgentSpec:
    return AgentSpec(
        name="test_agent", description="t", prompt=prompt, prompt_template=prompt,
        tools=tools, max_iterations=max_iterations, timeout_seconds=timeout_seconds,
        model=model,
    )


def _stage(stage_id: str = "diagnose") -> StageSpec:
    return StageSpec(id=stage_id, agent="test_agent")


DIAG_ARGS = {
    "summary": "CI is red because the branch has merge conflicts with main.",
    "likely_cause": "merge conflicts",
    "suggested_commands": ["git rebase origin/main"],
    "confidence": "high",
}


# ---------------------------------------------------------------------------
#  Request shape: system param, max_tokens, x-api-key, no system in messages
# ---------------------------------------------------------------------------


async def test_request_shape_system_param_max_tokens_apikey() -> None:
    driver, requests, headers = _driver_with(
        [_aresp(tool_uses=[_tool_use("record_ci_diagnosis", DIAG_ARGS)]), _aresp(text="ok")],
        default_max_tokens=4321,
    )
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], model="claude-sonnet-5")
    result = await driver(_stage(), spec, {"ticket": "T-1"}, None)
    assert result.status == "ok"

    first = requests[0]
    assert first["model"] == "claude-sonnet-5"
    assert first["max_tokens"] == 4321
    # system is a top-level field, plain string when caching is off — NOT
    # the first item of `messages` (Capabilities.system_as_param).
    assert isinstance(first["system"], str)
    assert "ticket T-1" in first["system"]
    assert first["messages"][0] == {"role": "user", "content": "Begin."}
    assert not any(m.get("role") == "system" for m in first["messages"])
    # x-api-key, not Authorization: Bearer.
    assert headers[0]["x-api-key"] == "test-key"
    assert "authorization" not in headers[0]
    assert "anthropic-version" in headers[0]
    # recorder tool advertised with input_schema, not function.parameters.
    tool_def = first["tools"][0]
    assert tool_def["name"] == "record_ci_diagnosis"
    assert "input_schema" in tool_def and "function" not in tool_def


async def test_system_prompt_cache_control_when_enabled() -> None:
    driver, requests, _ = _driver_with(
        [_aresp(text="ok")], enable_prompt_caching=True,
    )
    spec = _spec(tools=[])
    result = await driver(_stage(), spec, {"ticket": "T-1"}, None)
    assert result.status == "ok"
    system = requests[0]["system"]
    assert isinstance(system, list) and len(system) == 1
    assert system[0]["type"] == "text"
    assert system[0]["cache_control"] == {"type": "ephemeral"}
    assert "ticket T-1" in system[0]["text"]


# ---------------------------------------------------------------------------
#  Validation bounce (parity with the OpenAI adapter: tool RESULTS, not
#  exceptions — and Anthropic groups them into one tool_result block)
# ---------------------------------------------------------------------------


async def test_recorder_validation_bounce_then_retry_succeeds() -> None:
    driver, requests, _ = _driver_with(
        [
            _aresp(tool_uses=[_tool_use("record_ci_diagnosis", {"summary": "too short"})]),
            _aresp(tool_uses=[_tool_use("record_ci_diagnosis", DIAG_ARGS, block_id="toolu_2")]),
            _aresp(text="done"),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    # the bounce is ONE user message with a tool_result content block —
    # not a role: tool message like the OpenAI wire format.
    bounce_msg = requests[1]["messages"][-1]
    assert bounce_msg["role"] == "user"
    bounce_block = bounce_msg["content"][0]
    assert bounce_block["type"] == "tool_result"
    assert bounce_block["tool_use_id"] == "toolu_1"
    assert "Invalid arguments — fix these and retry" in bounce_block["content"]
    assert result.outputs["summary"] == DIAG_ARGS["summary"]


async def test_malformed_tool_input_bounces_as_text() -> None:
    driver, requests, _ = _driver_with(
        [
            _aresp(tool_uses=[_tool_use("record_ci_diagnosis", "not-an-object")]),
            _aresp(text="giving up"),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"  # empty outputs still ok (parity)
    assert result.outputs == {}
    bounce_block = requests[1]["messages"][-1]["content"][0]
    assert bounce_block["type"] == "tool_result"


# ---------------------------------------------------------------------------
#  Native tool turn + multi-tool-call (parallel) reply
# ---------------------------------------------------------------------------


async def test_native_read_tool_turn(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("hello from the workspace")
    sandbox = FakeSandbox(str(tmp_path))
    driver, requests, _ = _driver_with(
        [_aresp(tool_uses=[_tool_use("Read", {"file_path": "notes.txt"})]), _aresp(text="done")]
    )
    spec = _spec(tools=["Read", CI_DIAGNOSIS_TOOL_NAME])
    result = await driver(_stage(), spec, {"ticket": "T"}, sandbox)
    assert result.status == "ok"
    bounce_block = requests[1]["messages"][-1]["content"][0]
    assert bounce_block["type"] == "tool_result"
    assert bounce_block["content"] == "hello from the workspace"
    tool_names = {t["name"] for t in requests[0]["tools"]}
    assert tool_names == {"Read", "record_ci_diagnosis"}
    # native tools DO advertise a required key (unlike recorder tools).
    read_def = next(t for t in requests[0]["tools"] if t["name"] == "Read")
    assert read_def["input_schema"]["required"] == ["file_path"]
    diag_def = next(t for t in requests[0]["tools"] if t["name"] == "record_ci_diagnosis")
    assert "required" not in diag_def["input_schema"]


async def test_multi_tool_call_reply_grouped_into_one_message() -> None:
    driver, requests, _ = _driver_with(
        [
            _aresp(
                tool_uses=[
                    _tool_use("record_ci_diagnosis", DIAG_ARGS, block_id="toolu_a"),
                    _tool_use(
                        "record_ci_diagnosis",
                        {**DIAG_ARGS, "summary": DIAG_ARGS["summary"] + " (second call)"},
                        block_id="toolu_b",
                    ),
                ]
            ),
            _aresp(text="done"),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    tool_result_msgs = [m for m in requests[1]["messages"] if m["role"] == "user"
                        and isinstance(m.get("content"), list)
                        and m["content"] and m["content"][0].get("type") == "tool_result"]
    # Anthropic groups both results into ONE message, unlike OpenAI's one
    # `role: tool` message per call.
    assert len(tool_result_msgs) == 1
    assert [b["tool_use_id"] for b in tool_result_msgs[0]["content"]] == ["toolu_a", "toolu_b"]


# ---------------------------------------------------------------------------
#  Errors: request budget, 429 retry, 401 clear error
# ---------------------------------------------------------------------------


async def test_per_node_request_budget_stops_the_loop() -> None:
    always_call = _aresp(tool_uses=[_tool_use("record_ci_diagnosis", DIAG_ARGS)])
    driver, requests, _ = _driver_with([always_call] * 10, per_node_request_budget=2)
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], max_iterations=10)
    result = await driver(_stage(), spec, {"ticket": "T"}, None)
    assert len(requests) == 2
    assert result.status == "failed"
    assert result.error is not None and "request budget" in result.error


async def test_retry_on_429_then_success() -> None:
    driver, requests, _ = _driver_with(
        [httpx.Response(429, json={"type": "error", "error": {"message": "rate limited"}}),
         _aresp(text="done")]
    )
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert len(requests) == 2  # the retry actually happened


async def test_401_gives_clear_error() -> None:
    driver, _, _ = _driver_with(
        [httpx.Response(401, json={"type": "error",
                                    "error": {"type": "authentication_error",
                                              "message": "invalid x-api-key"}})]
    )
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error is not None
    assert "HTTP 401" in result.error
    # H4: the upstream error body never reaches the tenant-visible error.
    assert "invalid x-api-key" not in result.error


# ---------------------------------------------------------------------------
#  End-to-end over a real socket: FakeAnthropicServer (scripts/fake_llm.py)
# ---------------------------------------------------------------------------


async def test_recorder_turn_through_real_fake_anthropic_server() -> None:
    server = FakeAnthropicServer(
        tool_replies={"record_ci_diagnosis": DIAG_ARGS}, final_text="done",
    )
    server.start()
    try:
        driver = AnthropicMessagesDriver(
            base_url=server.base_url, api_key="sentinel-key-abc", default_model="m",
        )
        spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME])
        result = await driver(_stage(), spec, {"ticket": "T-real"}, None)
        assert result.status == "ok"
        assert result.outputs["summary"] == DIAG_ARGS["summary"]
        # every call carried the driver's own key, verbatim, on the wire —
        # not a mocked in-process transport call.
        assert all(c.api_key == "sentinel-key-abc" for c in server.calls)
        assert [c.kind for c in server.calls] == ["tool", "final"]
        # the raw request body is inspectable — path MESSAGES_PATH landed,
        # model/max_tokens/system present on the actual JSON sent.
        assert server.raw_requests[0]["model"] == "m"
        assert "max_tokens" in server.raw_requests[0]
        assert isinstance(server.raw_requests[0]["system"], str)
    finally:
        server.stop()


async def test_native_tool_and_error_sequence_through_real_fake_anthropic_server(
    tmp_path: Path,
) -> None:
    (tmp_path / "notes.txt").write_text("hello from the real fake")
    sandbox = FakeSandbox(str(tmp_path))
    server = FakeAnthropicServer(
        tool_replies={"Read": {"file_path": "notes.txt"}},
        final_text="done",
        error_sequence=[429],  # first physical attempt is a synthetic 429
    )
    server.start()
    try:
        driver = AnthropicMessagesDriver(
            base_url=server.base_url, api_key="k", default_model="m",
        )
        spec = _spec(tools=["Read"])
        result = await driver(_stage(), spec, {"ticket": "T-real"}, sandbox)
        assert result.status == "ok"
        # error, then tool, then final — the 429 was retried transparently.
        assert [c.kind for c in server.calls] == ["error", "tool", "final"]
    finally:
        server.stop()
