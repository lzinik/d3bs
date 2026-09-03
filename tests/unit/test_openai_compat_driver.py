"""OpenAICompatDriver: scripted multi-turn conversations over MockTransport."""

from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.drivers.openai_compat import OpenAICompatDriver
from d3bs.core.pipeline import StageSpec
from d3bs.core.sandbox import ExecResult
from d3bs.core.tools import (
    CI_DIAGNOSIS_TOOL_NAME,
    ESCALATION_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
)

# ---------------------------------------------------------------------------
#  Helpers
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


def _tc(name: str, args: dict[str, Any] | str, call_id: str = "call_1") -> dict[str, Any]:
    arguments = args if isinstance(args, str) else json.dumps(args)
    return {
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": arguments},
    }


def _resp(
    *,
    tool_calls: list[dict[str, Any]] | None = None,
    text: str | None = None,
    usage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    message: dict[str, Any] = {"role": "assistant", "content": text}
    if tool_calls:
        message["tool_calls"] = tool_calls
    body: dict[str, Any] = {"choices": [{"message": message}]}
    if usage is not None:
        body["usage"] = usage
    return body


def _driver_with(
    responses: list[dict[str, Any] | httpx.Response],
    **kw: Any,
) -> tuple[OpenAICompatDriver, list[dict[str, Any]]]:
    """Driver wired to a MockTransport that pops scripted responses."""
    requests: list[dict[str, Any]] = []
    queue = list(responses)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        item = queue.pop(0) if queue else _resp(text="done")
        if isinstance(item, httpx.Response):
            return item
        return httpx.Response(200, json=item)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1",
        api_key=kw.pop("api_key", "test-key"),
        default_model=kw.pop("default_model", "test-model"),
        client=client,
        **kw,
    )
    return driver, requests


def _spec(
    *,
    tools: list[str],
    prompt: str = "You are the test agent for ticket {{ ticket }}.",
    max_iterations: int | None = 8,
    timeout_seconds: float | None = None,
    model: str | None = None,
) -> AgentSpec:
    return AgentSpec(
        name="test_agent",
        description="t",
        prompt=prompt,
        prompt_template=prompt,
        tools=tools,
        max_iterations=max_iterations,
        timeout_seconds=timeout_seconds,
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

TICKET_ARGS = {
    "summary": "Fix the typo in the README installation heading.",
    "acceptance_criteria": ["README fixed"],
    "entities": ["README.md"],
    "requires_human": False,
    "requires_human_reason": "",
}


# ---------------------------------------------------------------------------
#  Request shape
# ---------------------------------------------------------------------------


async def test_request_shape_system_begin_tools_auth() -> None:
    driver, requests = _driver_with(
        [_resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)]), _resp(text="ok")]
    )
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], model="qwen2.5:3b")
    result = await driver(_stage(), spec, {"ticket": "T-1"}, None)
    assert result.status == "ok"

    first = requests[0]
    assert first["model"] == "qwen2.5:3b"  # spec.model wins over default
    assert first["messages"][0]["role"] == "system"
    assert "ticket T-1" in first["messages"][0]["content"]
    assert first["messages"][1] == {"role": "user", "content": "Begin."}
    assert first["tool_choice"] == "auto"
    [tool] = first["tools"]
    assert tool["function"]["name"] == "record_ci_diagnosis"
    assert tool["function"]["parameters"]["properties"]["summary"] == {"type": "string"}
    assert tool["function"]["parameters"]["properties"]["suggested_commands"] == {"type": "array"}

    # second request carries the assistant echo + tool result
    second = requests[1]
    assert second["messages"][2]["role"] == "assistant"
    assert second["messages"][3]["role"] == "tool"
    assert second["messages"][3]["tool_call_id"] == "call_1"
    assert second["messages"][3]["content"] == "Diagnosis recorded."


async def test_recorder_outputs_land_in_stage_result() -> None:
    driver, _ = _driver_with(
        [_resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)]), _resp(text="done")]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert result.outputs["summary"] == DIAG_ARGS["summary"]
    assert result.outputs["confidence"] == "high"


# ---------------------------------------------------------------------------
#  Validation bounce (parity: tool RESULTS, not exceptions)
# ---------------------------------------------------------------------------


async def test_validation_bounce_then_retry_succeeds() -> None:
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("record_ci_diagnosis", {"summary": "too short"})]),
            _resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS, call_id="call_2")]),
            _resp(text="done"),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    bounce = requests[1]["messages"][3]
    assert bounce["role"] == "tool"
    assert "Invalid arguments — fix these and retry" in bounce["content"]
    assert "Do NOT call with the same arguments again." in bounce["content"]
    assert result.outputs["summary"] == DIAG_ARGS["summary"]


async def test_malformed_json_arguments_bounce_as_text() -> None:
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("record_ci_diagnosis", "{not json")]),
            _resp(text="giving up"),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"  # empty outputs still ok (parity)
    assert result.outputs == {}
    assert "not valid JSON" in requests[1]["messages"][3]["content"]


# ---------------------------------------------------------------------------
#  Escalation semantics
# ---------------------------------------------------------------------------


async def test_escalation_does_not_stop_the_loop_and_wins_terminal() -> None:
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("record_escalation_decision", {"reason": "cannot proceed safely", "severity": "high"})]),
            _resp(tool_calls=[_tc("record_ticket_analysis", TICKET_ARGS, call_id="call_2")]),
            _resp(text="stopping now", usage={"prompt_tokens": 10, "completion_tokens": 5}),
        ]
    )
    spec = _spec(tools=[ESCALATION_TOOL_NAME, TICKET_ANALYSIS_TOOL_NAME])
    result = await driver(_stage(), spec, {"ticket": "T"}, None)

    # loop continued after the escalation (3 requests happened)
    assert len(requests) == 3
    assert result.status == "escalated"
    assert result.error == "agent escalated: cannot proceed safely"
    assert result.outputs["escalation_reason"] == "cannot proceed safely"
    assert result.outputs["escalation_severity"] == "high"
    # outputs recorded AFTER escalation are preserved (parity)
    assert result.outputs["summary"] == TICKET_ARGS["summary"]
    # token_usage is None on the escalated branch (parity)
    assert result.token_usage is None


# ---------------------------------------------------------------------------
#  Parallel tool calls
# ---------------------------------------------------------------------------


async def test_parallel_tool_calls_sequential_execution() -> None:
    driver, requests = _driver_with(
        [
            _resp(
                tool_calls=[
                    _tc("record_ticket_analysis", TICKET_ARGS, call_id="call_a"),
                    _tc("record_ci_diagnosis", DIAG_ARGS, call_id="call_b"),
                ]
            ),
            _resp(text="done"),
        ]
    )
    spec = _spec(tools=[TICKET_ANALYSIS_TOOL_NAME, CI_DIAGNOSIS_TOOL_NAME])
    result = await driver(_stage(), spec, {"ticket": "T"}, None)
    assert result.status == "ok"
    msgs = requests[1]["messages"]
    tool_msgs = [m for m in msgs if m["role"] == "tool"]
    assert [m["tool_call_id"] for m in tool_msgs] == ["call_a", "call_b"]
    assert result.outputs["summary"] == DIAG_ARGS["summary"]  # flat-merge overwrite


# ---------------------------------------------------------------------------
#  Native tools + scrubbing through the driver
# ---------------------------------------------------------------------------


async def test_native_read_through_driver(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("hello from the workspace")
    sandbox = FakeSandbox(str(tmp_path))
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("Read", {"file_path": "notes.txt"})]),
            _resp(text="done"),
        ]
    )
    spec = _spec(tools=["Read", TICKET_ANALYSIS_TOOL_NAME])
    result = await driver(_stage(), spec, {"ticket": "T"}, sandbox)
    assert result.status == "ok"
    assert requests[1]["messages"][3]["content"] == "hello from the workspace"
    # both tool kinds were offered
    names = {t["function"]["name"] for t in requests[0]["tools"]}
    assert names == {"Read", "record_ticket_analysis"}


async def test_tool_results_are_scrubbed() -> None:
    # Deliberately NOT shaped like any real token pattern: this exercises the
    # known-secrets exact-match pass, and a pattern-realistic string would
    # (rightly) trip the repo's gitleaks scan.
    secret = "super-sekret-provider-token-12345"
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("Bash", {"command": "env"})]),
            _resp(text="done"),
        ],
        known_secrets=[secret],
    )

    class LeakySandbox(FakeSandbox):
        async def exec(self, command: str, timeout: float = 60.0, env: Any = None) -> ExecResult:
            return ExecResult(0, f"TOKEN={secret}", "")

    result = await driver(
        _stage(), _spec(tools=["Bash"]), {"ticket": "T"}, LeakySandbox("/tmp/x")
    )
    assert result.status == "ok"
    tool_msg = requests[1]["messages"][3]["content"]
    assert secret not in tool_msg
    assert "redacted" in tool_msg


async def test_unavailable_tool_name_bounces() -> None:
    driver, requests = _driver_with(
        [_resp(tool_calls=[_tc("Write", {"file_path": "x", "content": "y"})]), _resp(text="ok")]
    )
    result = await driver(_stage(), _spec(tools=[TICKET_ANALYSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert "not available to this agent" in requests[1]["messages"][3]["content"]


# ---------------------------------------------------------------------------
#  Token usage mapping
# ---------------------------------------------------------------------------


async def test_token_usage_accumulated_and_mapped() -> None:
    driver, _ = _driver_with(
        [
            _resp(
                tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)],
                usage={"prompt_tokens": 100, "completion_tokens": 20,
                       "prompt_tokens_details": {"cached_tokens": 40}},
            ),
            _resp(text="done", usage={"prompt_tokens": 150, "completion_tokens": 10}),
        ]
    )
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert result.token_usage == {
        "input_tokens": 250,
        "output_tokens": 30,
        "cache_read_input_tokens": 40,
        "requests_made": 2,  # M3/17: always reported alongside token counts
    }


async def test_no_usage_still_reports_requests_made() -> None:
    """M3/17: requests_made is reported even when the provider never
    sent a usage block — token_usage is no longer bare None on the ok
    branch, just missing the token keys."""
    driver, _ = _driver_with([_resp(text="done")])
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert result.token_usage == {"requests_made": 1}


# ---------------------------------------------------------------------------
#  Errors, timeout, turn exhaustion
# ---------------------------------------------------------------------------


async def test_http_error_after_retries_fails_stage() -> None:
    err = httpx.Response(400, json={"error": {"message": "bad request"}})
    driver, _ = _driver_with([err])
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error is not None and "LLM request failed: HTTP 400" in result.error


async def test_http_error_never_leaks_upstream_body(caplog: pytest.LogCaptureFixture) -> None:
    """H4: the upstream response body is attacker-controlled when
    base_url points at a server the caller does not own (SSRF) — the
    generic driver must never echo it into StageResult.error, only log
    it server-side behind a correlation id the operator can grep for."""
    secret_marker = "iam/security-credentials/leaked-role-AKIASECRETXYZ"
    err = httpx.Response(400, text=secret_marker)
    driver, _ = _driver_with([err])
    with caplog.at_level("DEBUG", logger="d3bs.core.drivers.openai_compat"):
        result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error is not None
    assert secret_marker not in result.error
    assert re.fullmatch(r"LLM request failed: HTTP 400 \[ref [0-9a-f]{12}\]", result.error)
    # the correlation id in the error is greppable in the (server-only) log
    ref = result.error.rsplit("[ref ", 1)[-1].rstrip("]")
    assert any(ref in r.message and secret_marker in r.message for r in caplog.records)


async def test_context_length_gets_clear_error() -> None:
    err = httpx.Response(
        400, json={"error": {"message": "This model's maximum context length is exceeded (context_length_exceeded)"}}
    )
    driver, _ = _driver_with([err])
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error is not None and "context window exceeded" in result.error


async def test_retry_on_500_then_success() -> None:
    driver, requests = _driver_with(
        [httpx.Response(500, json={"error": "flake"}), _resp(text="done")]
    )
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert len(requests) == 2


async def test_timeout_discards_captured_outputs() -> None:
    responses = [_resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)])]
    requests: list[dict[str, Any]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        if len(requests) == 1:
            return httpx.Response(200, json=responses[0])
        await asyncio.sleep(0.5)  # second turn hangs past the stage timeout
        return httpx.Response(200, json=_resp(text="late"))

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1", default_model="m", client=client
    )
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], timeout_seconds=0.15)
    result = await driver(_stage("slowpoke"), spec, {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error == "Stage 'slowpoke' exceeded agent timeout_seconds=0.15"
    assert result.outputs == {}  # captured diagnosis discarded (parity)


async def test_max_turns_exhaustion_lands_on_ok_path() -> None:
    always_call = _resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)])
    driver, requests = _driver_with([always_call, always_call, always_call, always_call])
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], max_iterations=2)
    result = await driver(_stage(), spec, {"ticket": "T"}, None)
    assert len(requests) == 2  # hard cap
    assert result.status == "ok"
    assert result.outputs["summary"] == DIAG_ARGS["summary"]


async def test_agent_spec_none_and_render_failure() -> None:
    driver, _ = _driver_with([])
    result = await driver(_stage("s1"), None, {}, None)
    assert result.status == "failed"
    assert result.error is not None and "has no agent and no non-LLM runner" in result.error

    bad_spec = _spec(tools=[], prompt="needs {{ missing_var }}")
    result = await driver(_stage("s2"), bad_spec, {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error is not None and "prompt re-render failed" in result.error


async def test_run_tests_routes_to_toolbox(tmp_path: Path) -> None:
    sandbox = FakeSandbox(str(tmp_path))
    driver, requests = _driver_with(
        [_resp(tool_calls=[_tc("run_tests", {"command": "pytest -q"})]), _resp(text="done")]
    )
    from d3bs.core.tools import RUN_TESTS_TOOL_NAME

    result = await driver(_stage(), _spec(tools=[RUN_TESTS_TOOL_NAME]), {"ticket": "T"}, sandbox)
    assert result.status == "ok"
    payload = json.loads(requests[1]["messages"][3]["content"])
    assert payload["passed"] is True and payload["command"] == "pytest -q"
    assert sandbox.cmds == ["pytest -q"]


# ---------------------------------------------------------------------------
#  M3/17: driver budgets (max_tokens, timeout default, request budget,
#  wall-clock deadline)
# ---------------------------------------------------------------------------


async def test_max_tokens_included_in_request_body() -> None:
    driver, requests = _driver_with([_resp(text="done")], default_max_tokens=1234)
    result = await driver(_stage(), _spec(tools=[]), {"ticket": "T"}, None)
    assert result.status == "ok"
    assert requests[0]["max_tokens"] == 1234


async def test_default_timeout_applied_when_agent_omits_it() -> None:
    """Previously `timeout_seconds=None` ran genuinely unbounded — now
    it falls back to the driver's configured default."""

    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.3)
        return httpx.Response(200, json=_resp(text="late"))

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1",
        default_model="m",
        client=client,
        default_timeout_seconds=0.05,
    )
    spec = _spec(tools=[], timeout_seconds=None)
    result = await driver(_stage("slow"), spec, {"ticket": "T"}, None)
    assert result.status == "failed"
    assert result.error == "Stage 'slow' exceeded agent timeout_seconds=0.05"


async def test_per_node_request_budget_stops_the_loop() -> None:
    """A harder ceiling than max_iterations: the loop bails once the
    cumulative HTTP request count (not turn count) hits the budget."""
    always_call = _resp(tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)])
    driver, requests = _driver_with([always_call] * 10, per_node_request_budget=2)
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME], max_iterations=10)
    result = await driver(_stage(), spec, {"ticket": "T"}, None)
    assert len(requests) == 2  # stopped well short of max_iterations=10
    assert result.status == "failed"
    assert result.error is not None
    assert "request budget" in result.error


async def test_deadline_already_passed_fails_without_any_request() -> None:
    driver, requests = _driver_with([_resp(text="done")])
    inputs = {"ticket": "T", "__deadline__": time.time() - 10}
    result = await driver(_stage("d1"), _spec(tools=[]), inputs, None)
    assert result.status == "failed"
    assert result.error is not None and "wall-clock deadline" in result.error
    assert requests == []


async def test_deadline_clamps_the_effective_timeout() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(1.0)
        return httpx.Response(200, json=_resp(text="late"))

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1", default_model="m", client=client
    )
    spec = _spec(tools=[], timeout_seconds=30.0)  # generous per-agent timeout
    inputs = {"ticket": "T", "__deadline__": time.time() + 0.05}  # sooner
    result = await driver(_stage("d2"), spec, inputs, None)
    assert result.status == "failed"
    assert result.error is not None and "timeout_seconds=" in result.error


# ---------------------------------------------------------------------------
#  M5: usage_sink — the caller-owned running-total mirror
# ---------------------------------------------------------------------------


async def test_usage_sink_mirrors_totals_after_each_completed_turn() -> None:
    driver, _ = _driver_with(
        [
            _resp(
                tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)],
                usage={"prompt_tokens": 100, "completion_tokens": 20},
            ),
            _resp(text="done", usage={"prompt_tokens": 50, "completion_tokens": 5}),
        ]
    )
    sink: dict[str, Any] = {}
    inputs = {"ticket": "T", "__usage_sink__": sink}
    result = await driver(_stage(), _spec(tools=[CI_DIAGNOSIS_TOOL_NAME]), inputs, None)
    assert result.status == "ok"
    assert sink == result.token_usage  # fully caught up once the turn finishes


async def test_usage_sink_keeps_partial_totals_when_cancelled_mid_turn() -> None:
    """M5: the builder API's streaming endpoint cancels this coroutine
    directly on client disconnect — usage_sink must already reflect
    whatever completed before the cancellation lands, so a caller can
    still bill it."""
    turn2_started = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if len(body["messages"]) <= 2:  # first turn
            return httpx.Response(
                200,
                json=_resp(
                    tool_calls=[_tc("record_ci_diagnosis", DIAG_ARGS)],
                    usage={"prompt_tokens": 10, "completion_tokens": 5},
                ),
            )
        turn2_started.set()
        await asyncio.sleep(10)  # never completes within the test
        return httpx.Response(200, json=_resp(text="done"))

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1", default_model="m", client=client
    )
    sink: dict[str, Any] = {}
    inputs = {"ticket": "T", "__usage_sink__": sink}
    spec = _spec(tools=[CI_DIAGNOSIS_TOOL_NAME])
    task = asyncio.create_task(driver(_stage(), spec, inputs, None))
    await asyncio.wait_for(turn2_started.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert sink == {
        "requests_made": 1,
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_read_input_tokens": 0,
    }
