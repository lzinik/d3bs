"""Canvas copilot (D1): GraphSession verbs, session tools, chat_turn
normalization, the chat endpoint, and extra_tools on both drivers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from d3bs.api import create_app
from d3bs.core.builder import BuilderContext
from d3bs.core.builder_chat import (
    GraphSession,
    build_graph_tools,
    chat_turn,
)
from d3bs.core.pipeline import StageResult
from d3bs.core.toolcore import SessionTool
from d3bs.core.workflow.schema import (
    BACKOFF_SECONDS_CAP,
    CONDITION_MAX_LEN,
    MAX_DURATION_CAP_DAYS,
    MAX_FIRES_CAP,
    MAX_LLM_CALLS_CAP,
    MAX_NODE_EXECUTIONS_CAP,
    NODE_TIMEOUT_SECONDS_CAP,
    RETRY_MAX_CAP,
)

from .test_api_auth import TOKEN, make_client, make_runtime_builder
from .test_api_events import _read_frames
from .test_api_runs import AUTH, _registry
from .test_openai_compat_driver import _driver_with, _resp, _spec, _stage, _tc

CTX = BuilderContext(
    agents=[
        {
            "name": "ci_failure_analyst",
            "description": "diagnose CI",
            "parameters": ["repo_path", "mr_id", "check"],
            "tools": [],
        }
    ],
    actions=[
        {"name": "repo.check_mr", "description": "check", "idempotent": True},
        {"name": "repo.post_mr_comment", "description": "comment", "idempotent": False},
    ],
)

DOC: dict[str, Any] = {
    "workflow": "wf",
    "description": "d",
    "trigger": {"type": "manual", "inputs": {"mr_id": "!required"}},
    "limits": {"max_node_executions": 20, "max_duration": "2h", "max_llm_calls": 5},
    "nodes": [
        {"id": "check", "type": "action", "action": "repo.check_mr", "with": {"mr_id": "$trigger.mr_id"}},
    ],
    "edges": [{"from": "check", "to": "done"}],
}


def _session() -> GraphSession:
    return GraphSession(DOC, CTX)


# ---------------------------------------------------------------------------
#  GraphSession verbs
# ---------------------------------------------------------------------------


def test_add_node_agent_happy_and_catalog_error() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs

    msg = s.add_node(AddNodeArgs(id="diag", kind="agent", agent="ci_failure_analyst"))
    assert "Added agent node 'diag'" in msg and s.changed
    assert s.doc["nodes"][-1] == {"id": "diag", "type": "agent", "agent": "ci_failure_analyst"}

    msg = s.add_node(AddNodeArgs(id="ghost", kind="agent", agent="nope"))
    assert msg.startswith("Error") and "ci_failure_analyst" in msg  # alternatives
    msg = s.add_node(AddNodeArgs(id="diag", kind="timer", duration="5m"))
    assert "already exists" in msg
    msg = s.add_node(AddNodeArgs(id="done", kind="timer", duration="5m"))
    assert "sentinel" in msg


def test_add_node_human_kind_and_update_fields() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs, UpdateNodeArgs

    msg = s.add_node(
        AddNodeArgs(
            id="gate", kind="human", prompt="Ship it?", choices=["approve", "reject"],
            timeout="1h",
        )
    )
    assert "Added human node 'gate'" in msg and s.changed
    assert s.doc["nodes"][-1] == {
        "id": "gate", "type": "human", "prompt": "Ship it?",
        "choices": ["approve", "reject"], "timeout": "1h",
    }

    msg = s.update_node(UpdateNodeArgs(id="gate", prompt="Ship it now?"))
    assert "prompt" in msg
    assert s.doc["nodes"][-1]["prompt"] == "Ship it now?"

    msg = s.update_node(UpdateNodeArgs(id="gate", clear=["timeout"]))
    assert "-timeout" in msg
    assert "timeout" not in s.doc["nodes"][-1]


def test_add_node_human_rejects_secret_refs_in_prompt() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs

    msg = s.add_node(
        AddNodeArgs(id="gate", kind="human", prompt="token is ${secret:gitlab.token}")
    )
    assert "not allowed" in msg and not s.changed


def test_add_node_rejects_secret_refs() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs

    msg = s.add_node(
        AddNodeArgs(id="x", kind="action", action="repo.check_mr", params={"t": "${secret:gitlab.token}"})
    )
    assert "not allowed" in msg and not s.changed


def test_update_node_sparse_patch_and_clear() -> None:
    s = _session()
    from d3bs.core.builder_chat import UpdateNodeArgs

    msg = s.update_node(UpdateNodeArgs(id="check", retry_max=2, timeout_seconds=60))
    assert "retry" in msg and "timeout_seconds" in msg
    node = s.doc["nodes"][0]
    assert node["retry"] == {"max": 2} and node["timeout_seconds"] == 60

    msg = s.update_node(UpdateNodeArgs(id="check", clear=["retry", "timeout_seconds"]))
    assert "-retry" in msg
    assert "retry" not in node and "timeout_seconds" not in node

    msg = s.update_node(UpdateNodeArgs(id="ghost"))
    assert msg.startswith("Error") and "check" in msg  # existing ids listed
    msg = s.update_node(UpdateNodeArgs(id="check", clear=["id"]))
    assert "cannot be cleared" in msg


def test_node_model_verbs_and_advertised_schemas() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs, UpdateNodeArgs

    # add_node carries model on agent nodes (empty default stays absent)
    s.add_node(
        AddNodeArgs(id="diag", kind="agent", agent="ci_failure_analyst", model="qwen2.5:3b")
    )
    assert s.doc["nodes"][-1]["model"] == "qwen2.5:3b"

    # set / empty-means-not-provided / clear
    msg = s.update_node(UpdateNodeArgs(id="diag", model="gpt-4o-mini"))
    assert "model" in msg and s.doc["nodes"][-1]["model"] == "gpt-4o-mini"
    before = len(s.mutations)
    msg = s.update_node(UpdateNodeArgs(id="diag", model=""))
    assert msg.startswith("No change") and len(s.mutations) == before
    msg = s.update_node(UpdateNodeArgs(id="diag", clear=["model"]))
    assert "-model" in msg and "model" not in s.doc["nodes"][-1]

    # kind guard: model applies only to named-agent nodes
    msg = s.update_node(UpdateNodeArgs(id="check", model="gpt-4o-mini"))
    assert msg.startswith("Error") and "agent nodes" in msg

    # both verbs advertise the field on their shallow schemas
    tools = {t.name: t for t in build_graph_tools(s)}
    assert tools["add_node"].schema["model"] is str
    assert tools["update_node"].schema["model"] is str


def test_update_node_params_route_by_kind() -> None:
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs, UpdateNodeArgs

    s.add_node(AddNodeArgs(id="diag", kind="agent", agent="ci_failure_analyst"))
    s.update_node(UpdateNodeArgs(id="diag", params={"mr_id": "$trigger.mr_id"}))
    assert s.doc["nodes"][-1]["inputs"] == {"mr_id": "$trigger.mr_id"}
    s.update_node(UpdateNodeArgs(id="check", params={"mr_id": "42"}))
    assert s.doc["nodes"][0]["with"] == {"mr_id": "42"}


def test_update_node_ignores_empty_values_from_shallow_schemas() -> None:
    """Models on the shallow schema often send EVERY advertised field;
    empty string/dict must mean not-provided, never a real update
    (regression: agent="" was being set on a timer node)."""
    s = _session()
    from d3bs.core.builder_chat import AddNodeArgs, UpdateNodeArgs

    s.add_node(AddNodeArgs(id="nap", kind="timer", duration="10m"))
    msg = s.update_node(
        UpdateNodeArgs(id="nap", agent="", action="", duration="15m", params={})
    )
    assert "duration" in msg and "agent" not in msg
    node = s.doc["nodes"][-1]
    assert node == {"id": "nap", "type": "timer", "duration": "15m"}
    # a fully-empty repeat is a polite no-op, not a mutation
    before = len(s.mutations)
    msg = s.update_node(
        UpdateNodeArgs(id="nap", agent="", action="", duration="15m", params={})
    )
    assert msg.startswith("No change") and len(s.mutations) == before


def test_remove_node_drops_touching_edges_and_start() -> None:
    s = GraphSession({**DOC, "start": "check"}, CTX)
    from d3bs.core.builder_chat import RemoveNodeArgs

    msg = s.remove_node(RemoveNodeArgs(id="check"))
    assert "1 touching edge" in msg
    assert s.doc["nodes"] == [] and s.doc["edges"] == []
    assert "start" not in s.doc


def test_rename_node_follows_edges_and_start() -> None:
    s = GraphSession({**DOC, "start": "check"}, CTX)
    from d3bs.core.builder_chat import RenameNodeArgs

    msg = s.rename_node(RenameNodeArgs(id="check", new_id="probe"))
    assert "Renamed" in msg
    assert s.doc["nodes"][0]["id"] == "probe"
    assert s.doc["edges"][0]["from"] == "probe"
    assert s.doc["start"] == "probe"


def test_edges_by_index_connect_update_remove() -> None:
    s = _session()
    from d3bs.core.builder_chat import (
        AddNodeArgs,
        ConnectEdgeArgs,
        RemoveEdgeArgs,
        UpdateEdgeArgs,
    )

    s.add_node(AddNodeArgs(id="wait", kind="timer", duration="5m"))
    msg = s.connect_edge(ConnectEdgeArgs.model_validate({"from": "check", "to": "wait"}))
    assert "edge index 1" in msg
    msg = s.connect_edge(ConnectEdgeArgs.model_validate({"from": "wait", "to": "check"}))
    assert "edge index 2" in msg

    msg = s.update_edge(UpdateEdgeArgs.model_validate({"index": 2, "max_fires": 10}))
    assert "Updated edge 2" in msg
    assert s.doc["edges"][2]["max_fires"] == 10
    msg = s.update_edge(UpdateEdgeArgs.model_validate({"index": 2, "clear": ["max_fires"]}))
    assert "max_fires" not in s.doc["edges"][2]

    msg = s.connect_edge(ConnectEdgeArgs.model_validate({"from": "ghost", "to": "done"}))
    assert msg.startswith("Error") and "check" in msg
    msg = s.remove_edge(RemoveEdgeArgs(index=9))
    assert "out of range" in msg
    msg = s.remove_edge(RemoveEdgeArgs(index=1))
    assert "check -> wait" in msg and len(s.doc["edges"]) == 2


def test_set_workflow_meta_and_provider_check() -> None:
    s = _session()
    from d3bs.core.builder_chat import SetWorkflowMetaArgs

    msg = s.set_workflow_meta(
        SetWorkflowMetaArgs(description="new", limits={"max_llm_calls": 9})
    )
    assert "description" in msg and s.doc["limits"]["max_llm_calls"] == 9
    assert s.doc["limits"]["max_duration"] == "2h"  # merged, not replaced

    msg = s.set_workflow_meta(SetWorkflowMetaArgs(trigger_provider="bitbucket"))
    assert "bitbucket" in msg and "github" in msg  # alternatives


def test_set_workflow_meta_schedule_trigger() -> None:
    """PR 5.2: the copilot can set a `schedule` trigger (cron/timezone),
    and validate_graph surfaces schema.py's own errors (bad cron,
    `!required` input) the same way node/edge mutations already do."""
    s = _session()
    from d3bs.core.builder_chat import SetWorkflowMetaArgs

    msg = s.set_workflow_meta(
        SetWorkflowMetaArgs(
            trigger_type="schedule",
            trigger_cron="0 9 * * mon-fri",
            trigger_timezone="America/New_York",
        )
    )
    assert "trigger" in msg
    assert s.doc["trigger"] == {
        "type": "schedule",
        "cron": "0 9 * * mon-fri",
        "timezone": "America/New_York",
        "inputs": {"mr_id": "!required"},  # unchanged by this mutation
    }
    # the doc is now invalid (schedule + '!required' input) — surfaced
    # by validate_graph, not silently accepted.
    assert s.validate_graph() != "Document is valid."

    # fix it: default the input, and confirm the doc becomes valid.
    s.set_workflow_meta(SetWorkflowMetaArgs(trigger_inputs={"mr_id": "1"}))
    assert s.validate_graph() == "Document is valid."


# ---------------------------------------------------------------------------
#  M2: the copilot's own tool-argument models enforce the same numeric
#  ceilings as the workflow schema, with a repair-bounce message — a
#  bad value never has to round-trip through validate_graph to be caught.
# ---------------------------------------------------------------------------


def test_update_node_caps_retry_backoff_and_timeout() -> None:
    from pydantic import ValidationError

    from d3bs.core.builder_chat import UpdateNodeArgs

    UpdateNodeArgs(
        id="check", retry_max=RETRY_MAX_CAP, retry_backoff_seconds=BACKOFF_SECONDS_CAP,
        timeout_seconds=NODE_TIMEOUT_SECONDS_CAP,
    )
    with pytest.raises(ValidationError):
        UpdateNodeArgs(id="check", retry_max=RETRY_MAX_CAP + 1)
    with pytest.raises(ValidationError):
        UpdateNodeArgs(id="check", retry_backoff_seconds=BACKOFF_SECONDS_CAP + 1)
    with pytest.raises(ValidationError):
        UpdateNodeArgs(id="check", timeout_seconds=NODE_TIMEOUT_SECONDS_CAP + 1)


def test_connect_and_update_edge_cap_max_fires_and_if_length() -> None:
    from pydantic import ValidationError

    from d3bs.core.builder_chat import ConnectEdgeArgs, UpdateEdgeArgs

    ConnectEdgeArgs.model_validate({"from": "a", "to": "b", "max_fires": MAX_FIRES_CAP})
    with pytest.raises(ValidationError):
        ConnectEdgeArgs.model_validate({"from": "a", "to": "b", "max_fires": MAX_FIRES_CAP + 1})
    with pytest.raises(ValidationError):
        ConnectEdgeArgs.model_validate(
            {"from": "a", "to": "b", "if": "x" * (CONDITION_MAX_LEN + 1)}
        )
    with pytest.raises(ValidationError):
        UpdateEdgeArgs(index=0, max_fires=MAX_FIRES_CAP + 1)


def test_set_workflow_meta_args_rejects_out_of_range_limits() -> None:
    from pydantic import ValidationError

    from d3bs.core.builder_chat import SetWorkflowMetaArgs

    SetWorkflowMetaArgs(limits={"max_node_executions": MAX_NODE_EXECUTIONS_CAP})
    with pytest.raises(ValidationError, match="max_node_executions"):
        SetWorkflowMetaArgs(limits={"max_node_executions": MAX_NODE_EXECUTIONS_CAP + 1})
    with pytest.raises(ValidationError, match="max_llm_calls"):
        SetWorkflowMetaArgs(limits={"max_llm_calls": MAX_LLM_CALLS_CAP + 1})
    with pytest.raises(ValidationError, match=f"{MAX_DURATION_CAP_DAYS}d cap"):
        SetWorkflowMetaArgs(limits={"max_duration": f"{MAX_DURATION_CAP_DAYS + 1}d"})


async def test_set_workflow_meta_tool_bounces_out_of_range_limits() -> None:
    """The SAME cap, surfaced as the standard tool-result repair bounce —
    an LLM turn sees this without ever calling validate_graph."""
    s = _session()
    tools = {t.name: t for t in build_graph_tools(s)}
    bounce = await tools["set_workflow_meta"].execute(
        {"limits": {"max_llm_calls": MAX_LLM_CALLS_CAP + 1}}
    )
    assert "Invalid arguments" in bounce
    assert "max_llm_calls" in bounce
    assert s.doc["limits"]["max_llm_calls"] == 5  # unchanged — rejected, not clamped in place


def test_get_graph_and_validate_graph() -> None:
    s = _session()
    text = s.get_graph()
    assert "workflow: wf" in text and "[0] check -> done" in text
    assert s.validate_graph() == "Document is valid."
    from d3bs.core.builder_chat import AddNodeArgs

    s.add_node(AddNodeArgs(id="island", kind="timer", duration="5m"))
    assert "unreachable" in s.validate_graph()


# ---------------------------------------------------------------------------
#  Session tools: deep-validation bounce + apply
# ---------------------------------------------------------------------------


async def test_tools_bounce_invalid_args_and_apply_valid() -> None:
    s = _session()
    tools = {t.name: t for t in build_graph_tools(s)}
    assert set(tools) == {
        "add_node", "update_node", "remove_node", "rename_node",
        "connect_edge", "update_edge", "remove_edge", "set_workflow_meta",
        "get_graph", "validate_graph",
    }
    bounce = await tools["add_node"].execute({"id": "BAD ID", "kind": "agent"})
    assert "Invalid arguments" in bounce  # the standard recorder bounce text
    ok = await tools["add_node"].execute(
        {"id": "wait", "kind": "timer", "duration": "5m"}
    )
    assert "Added timer node" in ok
    assert s.doc["nodes"][-1]["id"] == "wait"


# ---------------------------------------------------------------------------
#  chat_turn: scripted runner factory
# ---------------------------------------------------------------------------


class ScriptedChatRunner:
    """Captures the injected session tools, executes a scripted tool
    sequence against them, and returns a canned StageResult."""

    def __init__(
        self,
        script: list[tuple[str, dict[str, Any]]],
        *,
        reply: str = "Done.",
        status: str = "ok",
        error: str | None = None,
    ) -> None:
        self.script = script
        self.reply = reply
        self.status = status
        self.error = error
        self.tools: dict[str, SessionTool] = {}
        self.tool_results: list[str] = []
        self.prompt: str = ""

    def factory(self, tools: list[SessionTool]) -> Any:
        self.tools = {t.name: t for t in tools}
        return self

    async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
        self.prompt = spec.prompt
        for name, args in self.script:
            self.tool_results.append(await self.tools[name].execute(args))
        outputs = {"assistant_text": self.reply} if self.reply else {}
        return StageResult(
            status=self.status,  # type: ignore[arg-type]
            outputs=outputs,
            error=self.error,
            token_usage={"input_tokens": 10, "output_tokens": 5},
        )


async def test_chat_turn_edit() -> None:
    runner = ScriptedChatRunner(
        [
            ("add_node", {"id": "wait", "kind": "timer", "duration": "10m"}),
            ("connect_edge", {"from": "check", "to": "wait"}),
            ("connect_edge", {"from": "wait", "to": "check", "max_fires": 50}),
        ],
        reply="Added a 10m polling loop.",
    )
    result = await chat_turn(runner.factory, CTX, DOC, [{"role": "user", "content": "poll every 10m"}])
    assert result["changed"] is True
    assert [m["tool"] for m in result["mutations"]] == ["add_node", "connect_edge", "connect_edge"]
    assert result["reply"] == "Added a 10m polling loop."
    assert result["errors"] == []
    assert any(n["id"] == "wait" for n in result["doc"]["nodes"])
    assert result["needs_setup"]  # changed → derived
    # the prompt carried the current doc + transcript + catalogs
    assert "workflow: wf" in runner.prompt
    assert "poll every 10m" in runner.prompt
    assert "ci_failure_analyst" in runner.prompt
    # the ORIGINAL doc is untouched (session deep-copies)
    assert len(DOC["nodes"]) == 1


async def test_chat_turn_explain_only() -> None:
    runner = ScriptedChatRunner([], reply="The loop stops because max_fires caps it.")
    result = await chat_turn(runner.factory, CTX, DOC, [{"role": "user", "content": "why?"}])
    assert result["changed"] is False
    assert result["mutations"] == [] and result["needs_setup"] == []
    assert result["doc"] == DOC
    assert "max_fires" in result["reply"]


async def test_chat_turn_budget_exhaustion_keeps_edits() -> None:
    runner = ScriptedChatRunner(
        [("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})],
        reply="",
        status="failed",
        error="SDK query raised: error_max_turns reached",
    )
    result = await chat_turn(runner.factory, CTX, DOC, [{"role": "user", "content": "x"}])
    assert result["changed"] is True  # the applied edit survived
    assert result["budget_exhausted"] is True
    assert "turn budget" in result["reply"]
    assert any(n["id"] == "wait" for n in result["doc"]["nodes"])


async def test_chat_turn_driver_failure_keeps_edits() -> None:
    runner = ScriptedChatRunner(
        [("update_node", {"id": "check", "retry_max": 1})],
        reply="",
        status="failed",
        error="LLM request raised: boom",
    )
    result = await chat_turn(runner.factory, CTX, DOC, [{"role": "user", "content": "x"}])
    assert result["changed"] is True
    assert result.get("budget_exhausted") is False
    assert "boom" in result["error"]
    assert "applied are kept" in result["reply"]


# ---------------------------------------------------------------------------
#  Endpoint
# ---------------------------------------------------------------------------


def _app(tmp_path: Path, factory: Any) -> Any:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()),
        token=TOKEN,
    )
    app.state.builder_runner_factory = factory
    return app


async def test_chat_endpoint(tmp_path: Path) -> None:
    runner = ScriptedChatRunner(
        [("set_workflow_meta", {"description": "clearer"})], reply="Updated the description."
    )
    app = _app(tmp_path, runner.factory)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/chat",
            headers=AUTH,
            json={
                "messages": [{"role": "user", "content": "improve the description"}],
                "doc": DOC,
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["changed"] is True
        assert body["doc"]["description"] == "clearer"
        assert body["mutations"][0]["tool"] == "set_workflow_meta"
        # endpoint context grounding: REAL merged agents catalog in prompt
        assert "ci_failure_analyst" in runner.prompt

        resp = await client.post("/api/builder/chat", json={"messages": [], "doc": {}})
        assert resp.status_code in (401, 422)  # no auth first
        resp = await client.post(
            "/api/builder/chat", headers=AUTH, json={"messages": [], "doc": {}}
        )
        assert resp.status_code == 422  # min_length=1


# ---------------------------------------------------------------------------
#  extra_tools on the drivers
# ---------------------------------------------------------------------------


async def test_openai_driver_advertises_and_dispatches_extra_tools() -> None:
    s = _session()
    tools = build_graph_tools(s)
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})]),
            _resp(text="Added a timer."),
        ],
        extra_tools=tools,
    )
    result = await driver(
        _stage("builder_chat"), _spec(tools=[], prompt="edit it"), {}, None
    )
    assert result.status == "ok"
    assert s.doc["nodes"][-1]["id"] == "wait"  # session mutated
    advertised = {t["function"]["name"] for t in requests[0]["tools"]}
    assert {"add_node", "get_graph", "validate_graph"} <= advertised
    # tool result flowed back as a tool message
    tool_msgs = [m for m in requests[1]["messages"] if m.get("role") == "tool"]
    assert any("Added timer node" in m["content"] for m in tool_msgs)


async def test_sdk_tool_server_registers_extra_tools() -> None:
    pytest.importorskip("claude_agent_sdk")
    from d3bs.core.tool_server import build_tool_server
    from d3bs.core.toolcore import ToolCallCapture

    from .test_tool_server import _server_tool_names

    s = _session()
    mcp_servers, _server = build_tool_server(
        ToolCallCapture(), None, allowed_tools=[], extra_tools=build_graph_tools(s)
    )
    names = set(await _server_tool_names(mcp_servers))
    assert {"add_node", "connect_edge", "validate_graph"} <= names
    # whitelist-empty: no recorders registered, ONLY the session tools
    assert len(names) == 10


# ---------------------------------------------------------------------------
#  Streaming: on_mutation hook + /api/builder/chat/stream
# ---------------------------------------------------------------------------


def test_record_invokes_on_mutation_and_survives_observer_errors() -> None:
    from d3bs.core.builder_chat import AddNodeArgs

    seen: list[dict[str, Any]] = []
    s = GraphSession(DOC, CTX, on_mutation=seen.append)
    s.add_node(AddNodeArgs(id="wait", kind="timer", duration="5m"))
    assert len(seen) == 1
    assert seen[0]["tool"] == "add_node"
    assert seen[0]["summary"] == "added timer node wait"
    assert seen[0]["doc"] == s.doc  # snapshot of the doc AFTER the edit
    seen[0]["tool"] = "hacked"  # the observer gets a copy...
    seen[0]["doc"]["nodes"].clear()  # ...including the doc snapshot
    assert s.mutations[0] == {"tool": "add_node", "summary": "added timer node wait"}
    assert any(n["id"] == "wait" for n in s.doc["nodes"])

    def boom(m: dict[str, str]) -> None:
        raise RuntimeError("observer crashed")

    s2 = GraphSession(DOC, CTX, on_mutation=boom)
    msg = s2.add_node(AddNodeArgs(id="wait", kind="timer", duration="5m"))
    assert "Added timer node" in msg and s2.changed  # verb unaffected


async def test_chat_turn_streams_mutations_in_order() -> None:
    runner = ScriptedChatRunner(
        [
            ("add_node", {"id": "wait", "kind": "timer", "duration": "5m"}),
            ("connect_edge", {"from": "check", "to": "wait"}),
        ],
        reply="Added a polling loop.",
    )
    seen: list[dict[str, Any]] = []
    result = await chat_turn(
        runner.factory,
        CTX,
        DOC,
        [{"role": "user", "content": "poll"}],
        on_mutation=seen.append,
    )
    assert [{k: m[k] for k in ("tool", "summary")} for m in seen] == result["mutations"]
    assert len(seen) == 2
    # progressive snapshots: the first already holds the new node, the
    # last equals the turn's final doc
    assert any(n["id"] == "wait" for n in seen[0]["doc"]["nodes"])
    assert seen[1]["doc"] == result["doc"]


async def test_chat_stream_endpoint_frames(tmp_path: Path) -> None:
    runner = ScriptedChatRunner(
        [
            ("add_node", {"id": "wait", "kind": "timer", "duration": "5m"}),
            ("connect_edge", {"from": "check", "to": "wait"}),
        ],
        reply="Added a polling loop.",
    )
    app = _app(tmp_path, runner.factory)
    body = {"messages": [{"role": "user", "content": "poll"}], "doc": DOC}
    async with app.router.lifespan_context(app), make_client(app) as client, client.stream(
        "POST", "/api/builder/chat/stream", headers=AUTH, json=body
    ) as resp:
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/event-stream")
        frames = await _read_frames(resp.aiter_lines(), until="result")
    kinds = [k for k, _ in frames if k != "heartbeat"]
    assert kinds == ["mutation", "mutation", "result"]
    first = frames[0][1]
    assert (first["tool"], first["summary"]) == ("add_node", "added timer node wait")
    assert any(n["id"] == "wait" for n in first["doc"]["nodes"])  # preview snapshot
    result = frames[-1][1]
    assert result["changed"] is True and result["reply"] == "Added a polling loop."
    assert [m["tool"] for m in result["mutations"]] == ["add_node", "connect_edge"]
    assert result["token_usage"] == {"input_tokens": 10, "output_tokens": 5}


async def test_chat_stream_error_frame(tmp_path: Path, monkeypatch: Any) -> None:
    async def crash(*a: Any, **kw: Any) -> dict[str, Any]:
        raise RuntimeError("machinery broke")

    monkeypatch.setattr("d3bs.api.builder.chat_turn", crash)
    app = _app(tmp_path, ScriptedChatRunner([]).factory)
    body = {"messages": [{"role": "user", "content": "x"}], "doc": DOC}
    async with app.router.lifespan_context(app), make_client(app) as client, client.stream(
        "POST", "/api/builder/chat/stream", headers=AUTH, json=body
    ) as resp:
        assert resp.status_code == 200  # already streaming; error rides a frame
        frames = await _read_frames(resp.aiter_lines(), until="error")
    assert frames[-1] == ("error", {"detail": "machinery broke"})


async def test_chat_stream_heartbeat(tmp_path: Path, monkeypatch: Any) -> None:
    import asyncio

    class SlowChatRunner(ScriptedChatRunner):
        async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> Any:
            await asyncio.sleep(0.1)
            return await super().__call__(stage, spec, inputs, sandbox)

    monkeypatch.setattr("d3bs.api.builder._HEARTBEAT_SECONDS", 0.02)
    runner = SlowChatRunner([], reply="Slow thoughts.")
    app = _app(tmp_path, runner.factory)
    body = {"messages": [{"role": "user", "content": "x"}], "doc": DOC}
    async with app.router.lifespan_context(app), make_client(app) as client, client.stream(
        "POST", "/api/builder/chat/stream", headers=AUTH, json=body
    ) as resp:
        frames = await _read_frames(resp.aiter_lines(), until="result")
    assert ("heartbeat", None) in frames  # kept alive during model silence
    assert frames[-1][1]["reply"] == "Slow thoughts."


async def test_chat_stream_requires_token(tmp_path: Path) -> None:
    app = _app(tmp_path, ScriptedChatRunner([]).factory)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/chat/stream",
            json={"messages": [{"role": "user", "content": "x"}], "doc": DOC},
        )
        assert resp.status_code == 401
