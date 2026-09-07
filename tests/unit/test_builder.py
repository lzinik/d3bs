"""AI builder (C1): IR compiler goldens, catalog validation with
alternatives, needs_setup, the repair loop, and the new recorders on
the generic driver."""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.builder import (
    BuilderContext,
    BuilderError,
    BuilderService,
    compile_graph,
    doc_to_yaml,
    needs_setup,
    recorder_parameter_summary,
    validate_generated,
)
from d3bs.core.pipeline import StageResult
from d3bs.core.tools import (
    BUILDER_GRAPH_TOOL_NAME,
    WorkflowGraphArgs,
)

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
        {"name": "repo.check_mr", "description": "check an MR", "idempotent": True},
        {"name": "repo.post_mr_comment", "description": "comment", "idempotent": False},
    ],
    templates=[("tpl", "workflow: tpl\n")],
)


def _ir(**over: Any) -> WorkflowGraphArgs:
    base: dict[str, Any] = {
        "name": "pr_watch",
        "description": "watch a PR",
        "trigger_inputs": {"repo_path": "!required", "mr_id": "!required"},
        "nodes": [
            {
                "id": "check",
                "kind": "action",
                "action": "repo.check_mr",
                "params": {"repo_path": "$trigger.repo_path", "mr_id": "$trigger.mr_id"},
            },
            {
                "id": "diagnose",
                "kind": "agent",
                "agent": "ci_failure_analyst",
                "params": {
                    "repo_path": "$trigger.repo_path",
                    "mr_id": "$trigger.mr_id",
                    "check": "$nodes.check.outputs.ci_status",
                },
            },
            {"id": "wait", "kind": "timer", "duration": "15m"},
        ],
        "edges": [
            {
                "from": "check",
                "to": "diagnose",
                "if": "$nodes.check.outputs.ci_status | default('') == 'failed'",
            },
            {"from": "check", "to": "done"},
            {"from": "check", "to": "wait"},
            {"from": "wait", "to": "check"},
        ],
    }
    base.update(over)
    return WorkflowGraphArgs.model_validate(base)


# ---------------------------------------------------------------------------
#  Compiler
# ---------------------------------------------------------------------------


def test_compile_golden_routes_params_defaults_limits_caps_backedge() -> None:
    doc, warnings = compile_graph(_ir())
    nodes = {n["id"]: n for n in doc["nodes"]}
    assert nodes["check"]["with"]["mr_id"] == "$trigger.mr_id"  # action -> with
    assert nodes["diagnose"]["inputs"]["check"].startswith("$nodes.")  # agent -> inputs
    assert nodes["wait"]["duration"] == "15m"
    assert doc["limits"] == {
        "max_node_executions": 30,
        "max_duration": "7d",  # timers present
        "max_llm_calls": 3,
    }
    back = next(e for e in doc["edges"] if e["from"] == "wait")
    assert back["max_fires"] == 10
    assert any("back-edge" in w for w in warnings)
    # valid against the real schema + catalogs
    assert validate_generated(doc, CTX) == ([], [])
    assert doc_to_yaml(doc).startswith("workflow: pr_watch")


def test_compile_graph_round_trips_a_human_node() -> None:
    ir = _ir(
        nodes=[
            {
                "id": "gate",
                "kind": "human",
                "prompt": "Ship $trigger.mr_id?",
                "choices": ["approve", "reject"],
                "timeout": "1h",
            },
            {"id": "check", "kind": "action", "action": "repo.check_mr"},
        ],
        edges=[
            {"from": "gate", "to": "check", "if": "$nodes.gate.outputs.decision == 'approve'"},
            {"from": "gate", "to": "failed"},
            {"from": "check", "to": "done"},
        ],
    )
    doc, warnings = compile_graph(ir)
    nodes = {n["id"]: n for n in doc["nodes"]}
    gate = nodes["gate"]
    assert gate["type"] == "human"
    assert gate["prompt"] == "Ship $trigger.mr_id?"
    assert gate["choices"] == ["approve", "reject"]
    assert gate["timeout"] == "1h"
    del warnings  # only the compiled doc's validity is under test here
    errors, structured = validate_generated(doc, CTX)
    assert errors == [] and structured == []


def test_compile_human_node_defaults_choices_when_omitted() -> None:
    ir = _ir(
        nodes=[
            {"id": "gate", "kind": "human"},
            {"id": "check", "kind": "action", "action": "repo.check_mr"},
        ],
        edges=[{"from": "gate", "to": "check"}, {"from": "check", "to": "done"}],
    )
    doc, _ = compile_graph(ir)
    gate = next(n for n in doc["nodes"] if n["id"] == "gate")
    assert "choices" not in gate  # compiler leaves it out; schema defaults it
    errors, structured = validate_generated(doc, CTX)
    assert errors == [] and structured == []


def test_schema_cheat_sheet_mentions_human_kind() -> None:
    from d3bs.core.builder import _SCHEMA_CHEAT_SHEET

    assert "human" in _SCHEMA_CHEAT_SHEET
    assert "approval gate" in _SCHEMA_CHEAT_SHEET.lower()


def test_compile_node_model_agent_only() -> None:
    doc, _ = compile_graph(
        _ir(
            nodes=[
                {
                    "id": "diagnose",
                    "kind": "agent",
                    "agent": "ci_failure_analyst",
                    "model": "gpt-4o",
                },
                {"id": "check", "kind": "action", "action": "repo.check_mr", "model": "gpt-4o"},
                {"id": "wait", "kind": "timer", "duration": "15m", "model": "gpt-4o"},
            ],
            edges=[
                {"from": "diagnose", "to": "check"},
                {"from": "check", "to": "wait"},
                {"from": "wait", "to": "done"},
            ],
        )
    )
    nodes = {n["id"]: n for n in doc["nodes"]}
    assert nodes["diagnose"]["model"] == "gpt-4o"  # agent kind carries it
    assert "model" not in nodes["check"] and "model" not in nodes["wait"]  # others drop it


def test_compile_slugifies_and_dedupes_ids_with_edges_following() -> None:
    ir = _ir(
        nodes=[
            {"id": "Check CI!", "kind": "action", "action": "repo.check_mr"},
            {"id": "check-ci", "kind": "timer", "duration": "5m"},
        ],
        edges=[
            {"from": "Check CI!", "to": "check-ci"},
            {"from": "Check CI!", "to": "done"},
        ],
    )
    doc, warnings = compile_graph(ir)
    ids = [n["id"] for n in doc["nodes"]]
    assert ids == ["check_ci", "check_ci_2"]
    assert doc["edges"][0] == {"from": "check_ci", "to": "check_ci_2"}
    assert sum("normalized" in w for w in warnings) == 2


def test_compile_respects_explicit_limits_and_forward_edges() -> None:
    ir = _ir(
        limits={"max_node_executions": 5, "max_duration": "1h", "max_llm_calls": 1},
        edges=[
            {"from": "check", "to": "diagnose"},
            {"from": "diagnose", "to": "done"},
            {"from": "check", "to": "wait"},
            {"from": "wait", "to": "done"},
        ],
    )
    doc, warnings = compile_graph(ir)
    assert doc["limits"]["max_duration"] == "1h"
    assert not any("defaulted" in w for w in warnings)
    assert all("max_fires" not in e for e in doc["edges"])  # no back-edges


def test_compile_retry_and_advanced_knobs() -> None:
    ir = _ir(
        nodes=[
            {
                "id": "check",
                "kind": "action",
                "action": "repo.check_mr",
                "retry_max": 2,
                "retry_backoff_seconds": 30,
                "timeout_seconds": 60,
                "edge_mode": "first",
                "outputs": ["ci_status"],
            }
        ],
        edges=[{"from": "check", "to": "done"}],
    )
    doc, _ = compile_graph(ir)
    node = doc["nodes"][0]
    assert node["retry"] == {"max": 2, "backoff_seconds": 30.0}
    assert node["timeout_seconds"] == 60.0
    assert node["edge_mode"] == "first"
    assert node["outputs"] == ["ci_status"]


# ---------------------------------------------------------------------------
#  Validation: secrets rule + catalogs with alternatives
# ---------------------------------------------------------------------------


def test_env_and_secret_refs_rejected() -> None:
    ir = _ir()
    doc, _ = compile_graph(ir)
    doc["nodes"][0]["with"]["token"] = "${GITLAB_TOKEN}"
    errors, _ = validate_generated(doc, CTX)
    assert any("not allowed" in e for e in errors)
    doc["nodes"][0]["with"]["token"] = "${secret:gitlab.token}"
    errors, _ = validate_generated(doc, CTX)
    assert any("not allowed" in e for e in errors)


def test_catalog_errors_name_alternatives_and_anchor() -> None:
    ir = _ir(
        nodes=[
            {"id": "a", "kind": "agent", "agent": "ghost_agent"},
            {"id": "b", "kind": "action", "action": "ghost.action"},
        ],
        edges=[{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
    )
    doc, _ = compile_graph(ir)
    errors, structured = validate_generated(doc, CTX)
    agent_err = next(e for e in errors if "ghost_agent" in e)
    assert "ci_failure_analyst" in agent_err  # alternatives named
    action_err = next(e for e in errors if "ghost.action" in e)
    assert "repo.check_mr" in action_err
    anchored = {(s["node_id"], s["field"]) for s in structured if s["type"] == "catalog"}
    assert ("a", "agent") in anchored and ("b", "action") in anchored


def test_unknown_webhook_provider() -> None:
    ir = _ir(trigger_type="webhook", trigger_provider="bitbucket")
    doc, _ = compile_graph(ir)
    errors, _ = validate_generated(doc, CTX)
    assert any("bitbucket" in e and "github" in e for e in errors)


def test_schedule_trigger_compiles_and_validates() -> None:
    """PR 5.2: `trigger_type: schedule` + `trigger_cron`/`trigger_timezone`
    compile into a schema-valid `trigger:` block (every input must
    default — no `!required`, matching a schedule's no-payload
    contract)."""
    ir = _ir(
        trigger_type="schedule",
        trigger_cron="0 9 * * mon-fri",
        trigger_timezone="America/New_York",
        trigger_inputs={"repo_path": "acme/web", "mr_id": "1"},
    )
    doc, _ = compile_graph(ir)
    assert doc["trigger"] == {
        "type": "schedule",
        "cron": "0 9 * * mon-fri",
        "timezone": "America/New_York",
        "inputs": {"repo_path": "acme/web", "mr_id": "1"},
    }
    errors, structured = validate_generated(doc, CTX)
    assert errors == [] and structured == []


def test_schedule_trigger_bad_cron_surfaces_as_error() -> None:
    ir = _ir(trigger_type="schedule", trigger_cron="not a cron")
    doc, _ = compile_graph(ir)
    errors, structured = validate_generated(doc, CTX)
    assert errors  # invalid — the repair-loop's cue to try again
    msgs = [s["msg"] for s in structured]
    assert any("cron" in m.lower() for m in msgs)


def test_schedule_trigger_required_input_surfaces_as_error() -> None:
    """A schedule has no caller — `!required` is invalid, and this is
    caught by the SAME `load_workflow_doc` call `validate_generated`
    already makes, not a separate builder-only check."""
    ir = _ir(trigger_type="schedule", trigger_cron="0 9 * * *")
    doc, _ = compile_graph(ir)  # _ir()'s default trigger_inputs has '!required' entries
    errors, structured = validate_generated(doc, CTX)
    assert errors
    msgs = [s["msg"] for s in structured]
    assert any("required" in m.lower() for m in msgs)


# ---------------------------------------------------------------------------
#  needs_setup
# ---------------------------------------------------------------------------


def test_needs_setup_table() -> None:
    doc, _ = compile_graph(_ir())
    entries = {(e["kind"], e["id"]) for e in needs_setup(doc)}
    assert ("connector", "llm") in entries
    assert ("connector", "repo") in entries  # repo.* with $trigger host → generic
    assert ("trigger_input", "repo_path") in entries
    assert ("trigger_input", "mr_id") in entries

    ir = _ir(trigger_type="webhook", trigger_provider="github", trigger_map={})
    doc, _ = compile_graph(ir)
    entries = {(e["kind"], e["id"]) for e in needs_setup(doc)}
    assert ("webhook_secret", "webhook.github.secret") in entries


def test_needs_setup_host_specific_repo_actions() -> None:
    ir = _ir(
        nodes=[
            {
                "id": "check",
                "kind": "action",
                "action": "repo.check_mr",
                "params": {"repo_host": "gitlab.example.com"},
            }
        ],
        edges=[{"from": "check", "to": "done"}],
        trigger_inputs={},
    )
    doc, _ = compile_graph(ir)
    entries = {(e["kind"], e["id"]) for e in needs_setup(doc)}
    assert ("connector", "gitlab") in entries
    assert ("connector", "llm") not in entries  # no agent nodes


# ---------------------------------------------------------------------------
#  The repair loop (scripted stage runner)
# ---------------------------------------------------------------------------


class ScriptedBuilderRunner:
    """StageRunner fake: pops scripted recorder outputs, records prompts."""

    def __init__(self, script: list[dict[str, Any]]) -> None:
        self.script = list(script)
        self.prompts: list[str] = []

    async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
        self.prompts.append(spec.prompt)
        outputs = self.script.pop(0) if self.script else {}
        return StageResult(
            status="ok",
            outputs=outputs,
            token_usage={"input_tokens": 100, "output_tokens": 50},
        )


def _ir_dump(**over: Any) -> dict[str, Any]:
    return _ir(**over).model_dump(by_alias=True)


async def _service(runner: ScriptedBuilderRunner) -> BuilderService:
    async def ctx() -> BuilderContext:
        return CTX

    return BuilderService(runner, ctx)


@pytest.mark.anyio
async def test_generate_repairs_unknown_agent_in_round_two() -> None:
    bad = _ir_dump(
        nodes=[
            {"id": "a", "kind": "agent", "agent": "ghost_agent"},
            {"id": "wait", "kind": "timer", "duration": "5m"},
        ],
        edges=[{"from": "a", "to": "done"}, {"from": "a", "to": "wait"}],
    )
    good = _ir_dump()
    runner = ScriptedBuilderRunner([bad, good])
    service = await _service(runner)
    result = await service.generate("watch my PR", plan=None)
    assert result["ok"] is True
    assert result["repair_rounds"] == 1
    assert result["doc"]["workflow"] == "pr_watch"
    assert result["needs_setup"]
    # merged usage across both rounds
    assert result["token_usage"]["input_tokens"] == 200
    # round-2 prompt carried the feedback + the previous IR
    assert "ghost_agent" in runner.prompts[1]
    assert "re-record the FULL corrected graph" in runner.prompts[1]
    assert "ci_failure_analyst" in runner.prompts[1]  # alternatives listed


@pytest.mark.anyio
async def test_generate_exhaustion_degrades_gracefully() -> None:
    bad = _ir_dump(
        nodes=[{"id": "a", "kind": "agent", "agent": "ghost_agent"}],
        edges=[{"from": "a", "to": "done"}],
    )
    runner = ScriptedBuilderRunner([bad, bad, bad])
    service = await _service(runner)
    result = await service.generate("watch my PR", plan=None)
    assert result["ok"] is False
    assert result["repair_rounds"] == 3
    assert len(runner.prompts) == 3
    assert result["yaml"].startswith("workflow:")  # best-effort doc still lands
    assert any(s["node_id"] == "a" for s in result["errors_structured"])


@pytest.mark.anyio
async def test_generate_empty_recorder_round_counts_as_repair_round() -> None:
    runner = ScriptedBuilderRunner([{}, _ir_dump()])
    service = await _service(runner)
    result = await service.generate("watch my PR", plan=None)
    assert result["ok"] is True
    assert result["repair_rounds"] == 1
    assert len(runner.prompts) == 2
    assert "did not call record_workflow_graph with the required shape" in runner.prompts[1]
    assert "Call record_workflow_graph exactly once with these parameters:" in runner.prompts[1]
    assert "nodes (list)" in runner.prompts[1]
    assert "edges (list)" in runner.prompts[1]
    assert '"to": "done"' in runner.prompts[1]
    assert "did not call" not in runner.prompts[0]
    assert result["token_usage"]["input_tokens"] == 200


@pytest.mark.anyio
async def test_generate_invalid_recorder_outputs_count_as_repair_round() -> None:
    runner = ScriptedBuilderRunner([{"name": "x_wf"}, _ir_dump()])
    service = await _service(runner)
    result = await service.generate("watch my PR", plan=None)
    assert result["ok"] is True
    assert result["repair_rounds"] == 1
    assert "failed validation" in runner.prompts[1]
    assert "nodes" in runner.prompts[1]


@pytest.mark.anyio
async def test_generate_all_empty_rounds_raise_after_budget() -> None:
    runner = ScriptedBuilderRunner([{}, {}, {}])
    service = await _service(runner)
    with pytest.raises(BuilderError):
        await service.generate("watch my PR", plan=None)
    assert len(runner.prompts) == 3
    assert "did not call record_workflow_graph" in runner.prompts[1]
    assert "did not call record_workflow_graph" in runner.prompts[2]


@pytest.mark.anyio
async def test_generate_empty_round_after_invalid_doc_keeps_best_doc() -> None:
    bad = _ir_dump(
        nodes=[{"id": "a", "kind": "agent", "agent": "ghost_agent"}],
        edges=[{"from": "a", "to": "done"}],
    )
    runner = ScriptedBuilderRunner([bad, {}, {}])
    service = await _service(runner)
    result = await service.generate("watch my PR", plan=None)
    assert result["ok"] is False
    assert result["repair_rounds"] == 3
    assert result["yaml"].startswith("workflow:")
    assert any(s["node_id"] == "a" for s in result["errors_structured"])
    assert "ghost_agent" in runner.prompts[2]
    assert "did not call record_workflow_graph" in runner.prompts[2]


class _FailingRunner:
    """StageRunner fake: always reports a driver/transport failure."""

    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
        self.calls += 1
        return StageResult(status="failed", outputs={}, error="boom", token_usage=None)


@pytest.mark.anyio
async def test_generate_driver_failure_still_raises_immediately() -> None:
    runner = _FailingRunner()

    async def ctx() -> BuilderContext:
        return CTX

    service = BuilderService(runner, ctx)
    with pytest.raises(BuilderError, match="boom"):
        await service.generate("watch my PR", plan=None)
    assert runner.calls == 1


@pytest.mark.anyio
async def test_plan_empty_recorder_round_retries_with_feedback() -> None:
    plan_out = {
        "summary": "Watch the PR",
        "trigger_type": "manual",
        "trigger_provider": "",
        "steps": [
            {"description": "check CI", "kind": "action", "agent": "", "action": "repo.check_mr"}
        ],
        "assumptions": ["poll every 15m"],
        "clarifying_questions": [],
    }
    runner = ScriptedBuilderRunner([{}, plan_out])
    service = await _service(runner)
    plan = await service.plan("watch my PR")
    assert plan["plan"]["steps"][0]["action"] == "repo.check_mr"
    assert len(runner.prompts) == 2
    assert "did not call record_workflow_plan with the required shape" in runner.prompts[1]
    assert "steps (list)" in runner.prompts[1]
    assert plan["token_usage"]["input_tokens"] == 200


@pytest.mark.anyio
async def test_plan_all_empty_rounds_raise_after_budget() -> None:
    runner = ScriptedBuilderRunner([{}, {}, {}])
    service = await _service(runner)
    with pytest.raises(BuilderError):
        await service.plan("watch my PR")
    assert len(runner.prompts) == 3


def test_recorder_parameter_summary_matches_shallow_schema() -> None:
    summary = recorder_parameter_summary(BUILDER_GRAPH_TOOL_NAME)
    assert summary.startswith("name (str)")
    assert "nodes (list), edges (list), limits (dict)" in summary


@pytest.mark.anyio
async def test_plan_and_instructions_flows() -> None:
    plan_out = {
        "summary": "Watch the PR",
        "trigger_type": "manual",
        "trigger_provider": "",
        "steps": [
            {"description": "check CI", "kind": "action", "agent": "", "action": "repo.check_mr"}
        ],
        "assumptions": ["poll every 15m"],
        "clarifying_questions": [],
    }
    instructions_out = {
        "instructions": "You review {{ diff }} for {{ audience }}.",
        "suggested_tools": ["Read"],
        "suggested_description": "reviews diffs",
    }
    runner = ScriptedBuilderRunner([plan_out, instructions_out])
    service = await _service(runner)

    plan = await service.plan("watch my PR")
    assert plan["plan"]["steps"][0]["action"] == "repo.check_mr"
    assert "repo.check_mr: check an MR" in runner.prompts[0]  # catalog grounding

    drafted = await service.instructions("review diffs", tools=["Read"])
    assert drafted["parameters_detected"] == ["audience", "diff"]
    assert drafted["suggested_tools"] == ["Read"]


# ---------------------------------------------------------------------------
#  The new recorders on the generic (OpenAI-compatible) driver
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_graph_recorder_advertised_and_validation_bounces_on_driver() -> None:
    invalid = {"name": "x_wf"}  # missing nodes/edges → deep validation bounce
    valid = _ir_dump()
    driver, requests = _driver_with(
        [
            _resp(tool_calls=[_tc("record_workflow_graph", invalid)]),
            _resp(tool_calls=[_tc("record_workflow_graph", valid, call_id="call_2")]),
        ]
    )
    result = await driver(
        _stage("builder_graph"),
        _spec(tools=[BUILDER_GRAPH_TOOL_NAME], prompt="build it"),
        {},
        None,
    )
    assert result.status == "ok"
    assert result.outputs["name"] == "pr_watch"
    assert len(result.outputs["nodes"]) == 3
    # the tool was advertised with the shallow schema
    advertised = {t["function"]["name"] for t in requests[0]["tools"]}
    assert "record_workflow_graph" in advertised
    # the invalid call came back as a tool-result error the model retried on
    tool_msgs = [m for m in requests[1]["messages"] if m.get("role") == "tool"]
    assert any("Invalid arguments" in m["content"] for m in tool_msgs)
