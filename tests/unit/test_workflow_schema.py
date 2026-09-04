"""Schema v0 validation: node/edge/limits rules + graph checks + loaders."""

from __future__ import annotations

import textwrap
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.workflow.schema import (
    AGENT_TIMEOUT_SECONDS_CAP,
    BACKOFF_SECONDS_CAP,
    CONDITION_MAX_LEN,
    MAX_DURATION_CAP_DAYS,
    MAX_FIRES_CAP,
    MAX_LLM_CALLS_CAP,
    MAX_NODE_EXECUTIONS_CAP,
    NODE_TIMEOUT_SECONDS_CAP,
    RETRY_MAX_CAP,
    SECRET_REF,
    TIMER_DURATION_CAP_DAYS,
    EdgeSpec,
    NodeRetry,
    NodeSpec,
    WorkflowValidationError,
    load_workflow_doc,
    load_workflow_yaml,
    parse_duration,
)

# ---------------------------------------------------------------------------
#  Helpers
# ---------------------------------------------------------------------------


def _doc(**overrides: Any) -> dict[str, Any]:
    """Minimal valid two-node doc; override any top-level key."""
    base: dict[str, Any] = {
        "workflow": "t",
        "nodes": [
            {"id": "a", "type": "action", "action": "x.y"},
            {"id": "b", "type": "action", "action": "x.z"},
        ],
        "edges": [
            {"from": "a", "to": "b"},
            {"from": "b", "to": "done"},
        ],
        "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
#  parse_duration
# ---------------------------------------------------------------------------


def test_parse_duration_units() -> None:
    assert parse_duration("30s") == 30.0
    assert parse_duration("5m") == 300.0
    assert parse_duration("2h") == 7200.0
    assert parse_duration("14d") == 14 * 86400.0


@pytest.mark.parametrize("bad", ["", "5", "m5", "5 m", "5min", "-5m", "1.5h"])
def test_parse_duration_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_duration(bad)


# ---------------------------------------------------------------------------
#  Node type field exclusivity
# ---------------------------------------------------------------------------


def test_agent_node_requires_exactly_one_of_agent_runner() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        NodeSpec.model_validate({"id": "n", "type": "agent"})
    with pytest.raises(ValueError, match="exactly one"):
        NodeSpec.model_validate(
            {"id": "n", "type": "agent", "agent": "x", "runner": "builtin:y"}
        )
    # both single-field forms are fine
    NodeSpec.model_validate({"id": "n", "type": "agent", "agent": "x"})
    NodeSpec.model_validate({"id": "n", "type": "agent", "runner": "builtin:y"})


def test_action_node_field_rules() -> None:
    with pytest.raises(ValueError, match="needs action"):
        NodeSpec.model_validate({"id": "n", "type": "action"})
    with pytest.raises(ValueError, match="may not set"):
        NodeSpec.model_validate(
            {"id": "n", "type": "action", "action": "a.b", "duration": "5m"}
        )
    with pytest.raises(ValueError, match="may not set"):
        NodeSpec.model_validate(
            {"id": "n", "type": "action", "action": "a.b", "model": "m1"}
        )


def test_timer_node_field_rules() -> None:
    with pytest.raises(ValueError, match="needs duration"):
        NodeSpec.model_validate({"id": "n", "type": "timer"})
    with pytest.raises(ValueError, match="invalid duration"):
        NodeSpec.model_validate({"id": "n", "type": "timer", "duration": "soon"})
    with pytest.raises(ValueError, match="may only set duration"):
        NodeSpec.model_validate(
            {"id": "n", "type": "timer", "duration": "5m", "action": "a.b"}
        )
    with pytest.raises(ValueError, match="may only set duration"):
        NodeSpec.model_validate(
            {"id": "n", "type": "timer", "duration": "5m", "model": "m1"}
        )


def test_human_node_field_rules() -> None:
    # defaults: choices default to approve/reject, prompt/timeout optional
    spec = NodeSpec.model_validate({"id": "n", "type": "human"})
    assert spec.choices == ["approve", "reject"]
    assert spec.prompt is None
    assert spec.timeout is None

    spec2 = NodeSpec.model_validate(
        {
            "id": "n",
            "type": "human",
            "prompt": "Ship it?",
            "choices": ["ship", "hold"],
            "timeout": "1h",
        }
    )
    assert spec2.prompt == "Ship it?"
    assert spec2.choices == ["ship", "hold"]
    assert spec2.timeout == "1h"

    with pytest.raises(ValueError, match="may only set"):
        NodeSpec.model_validate({"id": "n", "type": "human", "action": "a.b"})
    with pytest.raises(ValueError, match="may only set"):
        NodeSpec.model_validate({"id": "n", "type": "human", "agent": "x"})
    # `choices: []` is indistinguishable from "omitted" (plain truthiness,
    # not `model_fields_set` — see the field validator's own comment: the
    # engine round-trips every doc through model_dump_json()/model_validate(),
    # which would false-positive `model_fields_set` for every node kind) —
    # it silently takes the approve/reject default rather than erroring.
    defaulted = NodeSpec.model_validate({"id": "n", "type": "human", "choices": []})
    assert defaulted.choices == ["approve", "reject"]
    with pytest.raises(ValueError, match="1..8 entries"):
        NodeSpec.model_validate(
            {"id": "n", "type": "human", "choices": [f"c{i}" for i in range(9)]}
        )
    with pytest.raises(ValueError, match="must match"):
        NodeSpec.model_validate({"id": "n", "type": "human", "choices": ["Bad Choice"]})
    with pytest.raises(ValueError, match="reserved"):
        NodeSpec.model_validate({"id": "n", "type": "human", "choices": ["approve", "timeout"]})
    with pytest.raises(ValueError, match="duplicate choice"):
        NodeSpec.model_validate({"id": "n", "type": "human", "choices": ["approve", "approve"]})
    with pytest.raises(ValueError, match="invalid duration"):
        NodeSpec.model_validate({"id": "n", "type": "human", "timeout": "soon"})


def test_other_kinds_reject_human_only_fields() -> None:
    for extra in ({"prompt": "hi"}, {"choices": ["a", "b"]}, {"timeout": "5m"}):
        with pytest.raises(ValueError, match="human-only fields"):
            NodeSpec.model_validate({"id": "n", "type": "action", "action": "a.b", **extra})
        with pytest.raises(ValueError, match="human-only fields"):
            NodeSpec.model_validate({"id": "n", "type": "agent", "agent": "x", **extra})
        with pytest.raises(ValueError, match="human-only fields"):
            NodeSpec.model_validate(
                {"id": "n", "type": "timer", "duration": "5m", **extra}
            )


def test_human_node_loads_in_full_doc_and_timeout_capped() -> None:
    doc = load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "gate",
                    "type": "human",
                    "prompt": "Approve $trigger.change_id?",
                    "choices": ["approve", "reject"],
                    "timeout": "1h",
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ],
            edges=[
                {"from": "gate", "to": "b", "if": "$nodes.gate.outputs.decision == 'approve'"},
                {"from": "gate", "to": "failed"},
                {"from": "b", "to": "done"},
            ],
        )
    )
    assert doc.node("gate").type == "human"
    assert doc.node("gate").choices == ["approve", "reject"]

    with pytest.raises(ValueError, match="exceeds the"):
        NodeSpec.model_validate(
            {
                "id": "n", "type": "human",
                "timeout": f"{TIMER_DURATION_CAP_DAYS + 1}d",
            }
        )


def test_agent_node_model_rules() -> None:
    spec = NodeSpec.model_validate(
        {"id": "n", "type": "agent", "agent": "x", "model": "gpt-4o"}
    )
    assert spec.model == "gpt-4o"
    # runner nodes have no model to override
    with pytest.raises(ValueError, match="requires agent"):
        NodeSpec.model_validate(
            {"id": "n", "type": "agent", "runner": "builtin:y", "model": "gpt-4o"}
        )


def test_node_id_regex_and_reserved() -> None:
    for bad in ("Nope", "1abc", "with space", "done", "nodes", "trigger", "run"):
        with pytest.raises(ValueError):
            NodeSpec.model_validate({"id": bad, "type": "action", "action": "a.b"})


def test_alias_round_trip_with_from_if() -> None:
    doc = load_workflow_doc(
        _doc(
            nodes=[
                {"id": "a", "type": "action", "action": "x.y", "with": {"k": "$trigger.v"}},
                {"id": "b", "type": "action", "action": "x.z"},
            ],
            edges=[
                {"from": "a", "to": "b", "if": "nodes.a.status == 'ok'"},
                {"from": "b", "to": "done"},
            ],
        )
    )
    assert doc.nodes[0].with_ == {"k": "$trigger.v"}
    assert doc.edges[0].from_ == "a"
    assert doc.edges[0].if_ == "nodes.a.status == 'ok'"
    # populate_by_name: python-name construction also works
    dumped = doc.model_dump(by_alias=True)
    assert "with" in dumped["nodes"][0]
    assert "from" in dumped["edges"][0]


def test_extra_keys_forbidden() -> None:
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(_doc(bogus=1))


# ---------------------------------------------------------------------------
#  Graph validation
# ---------------------------------------------------------------------------


def test_duplicate_node_ids_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="duplicate"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x"},
                    {"id": "a", "type": "action", "action": "y"},
                ],
                edges=[{"from": "a", "to": "done"}],
            )
        )


def test_edge_from_must_be_node_not_sentinel() -> None:
    with pytest.raises(WorkflowValidationError, match="sentinels cannot"):
        load_workflow_doc(_doc(edges=[{"from": "done", "to": "a"}, {"from": "a", "to": "done"}]))


def test_edge_to_unknown_target_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="not a node id or terminal"):
        load_workflow_doc(_doc(edges=[{"from": "a", "to": "ghost"}, {"from": "b", "to": "done"}]))


def test_terminal_edge_required() -> None:
    with pytest.raises(WorkflowValidationError, match="terminal sentinel"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b"}, {"from": "b", "to": "a"}])
        )


def test_self_loop_edge_rejected() -> None:
    """M17: a self-loop can never fire — the engine discards a node from
    `active` only after its own edges are already evaluated, so `a->a`
    always finds `a` still active and coalesces the fire away. Reject at
    load instead of shipping a dead edge."""
    with pytest.raises(WorkflowValidationError, match="self-loop"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "a"}, {"from": "a", "to": "done"}])
        )


def test_self_loop_edge_error_anchors_on_the_edge_index() -> None:
    try:
        load_workflow_doc(
            _doc(edges=[{"from": "b", "to": "b"}, {"from": "b", "to": "done"}])
        )
    except WorkflowValidationError as e:
        anchored = [s for s in e.structured if s.get("edge_index") == 0]
        assert anchored, f"expected an entry anchored on edge[0]: {e.structured}"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_unreachable_node_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="unreachable"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x"},
                    {"id": "b", "type": "action", "action": "y"},
                    {"id": "orphan", "type": "action", "action": "z"},
                ],
                edges=[
                    {"from": "a", "to": "b"},
                    {"from": "b", "to": "done"},
                    {"from": "orphan", "to": "done"},
                ],
            )
        )


def test_start_defaults_to_first_node_and_must_exist() -> None:
    assert load_workflow_doc(_doc()).start == "a"
    with pytest.raises(WorkflowValidationError, match="does not exist"):
        load_workflow_doc(_doc(start="ghost"))


def test_bad_condition_fails_at_load() -> None:
    with pytest.raises(WorkflowValidationError, match="failed to compile"):
        load_workflow_doc(
            _doc(
                edges=[
                    {"from": "a", "to": "b", "if": "nodes.a.status =="},
                    {"from": "b", "to": "done"},
                ]
            )
        )


def test_limits_are_required_and_validated() -> None:
    raw = _doc()
    del raw["limits"]
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(raw)
    with pytest.raises(WorkflowValidationError, match="max_duration"):
        load_workflow_doc(
            _doc(limits={"max_node_executions": 1, "max_duration": "soonish", "max_llm_calls": 0})
        )


# ---------------------------------------------------------------------------
#  M13 / decision #8: retry.max > 0 on a NEVER_RERUN action is rejected
#  at load time. `gitlab.post_mr_comment` (NEVER_RERUN) and
#  `gitlab.create_mr` (REPLAY_SAFE) are real builtin actions so the
#  check exercises the actual registry, not a stand-in.
# ---------------------------------------------------------------------------


def test_retry_on_never_rerun_action_rejected_at_load() -> None:
    with pytest.raises(WorkflowValidationError, match="never_rerun") as exc_info:
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "a", "type": "action", "action": "gitlab.post_mr_comment",
                        "retry": {"max": 1},
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ],
            )
        )
    assert exc_info.value.structured
    entry = exc_info.value.structured[0]
    assert entry["node_id"] == "a"
    assert entry["field"] == "retry.max"
    assert entry["loc"] == ["nodes", 0, "retry", "max"]


def test_retry_zero_on_never_rerun_action_is_fine() -> None:
    load_workflow_doc(
        _doc(
            nodes=[
                {"id": "a", "type": "action", "action": "gitlab.post_mr_comment"},
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )


def test_retry_on_replay_safe_action_is_allowed() -> None:
    """REPLAY_SAFE keeps its retry.max — the engine restricts what it
    covers (pre-issue failures only; see core/workflow/engine.py) but
    the schema does not reject it."""
    load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "a", "type": "action", "action": "gitlab.create_mr",
                    "retry": {"max": 2},
                    "with": {"source_branch": "b", "title": "t", "body": "b"},
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )


def test_retry_on_retry_safe_action_is_allowed() -> None:
    load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "a", "type": "action", "action": "repo.check_mr",
                    "retry": {"max": 2},
                    "with": {"repo_host": "h", "repo_path": "ns/n", "mr_id": "1"},
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )


def test_retry_on_http_request_never_rerun_is_rejected() -> None:
    """PR 5.3: `http.request` (any method, NEVER_RERUN — no dedup key for
    an arbitrary POST/PUT/PATCH/DELETE) is picked up by
    `_builtin_action_classes` the same as any other builtin."""
    with pytest.raises(WorkflowValidationError, match="never_rerun"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "a", "type": "action", "action": "http.request",
                        "retry": {"max": 1},
                        "with": {"url": "https://example.com", "method": "POST"},
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ],
            )
        )


def test_retry_on_http_fetch_retry_safe_is_allowed() -> None:
    """`http.fetch` (GET/HEAD only) is RETRY_SAFE — keeps its retry.max."""
    load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "a", "type": "action", "action": "http.fetch",
                    "retry": {"max": 2},
                    "with": {"url": "https://example.com"},
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )


def test_retry_on_unregistered_action_is_not_this_checks_job() -> None:
    """An unknown action name is a separate, pre-existing validation
    concern (the builder's own action-name check); this rule only fires
    for actions it can actually classify."""
    load_workflow_doc(
        _doc(
            nodes=[
                {"id": "a", "type": "action", "action": "totally.unknown",
                 "retry": {"max": 1}},
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )


# ---------------------------------------------------------------------------
#  Numeric ceilings (M2) — one over the cap, one at the cap, for each field
# ---------------------------------------------------------------------------


def test_retry_max_capped() -> None:
    NodeRetry.model_validate({"max": RETRY_MAX_CAP})
    with pytest.raises(ValueError, match="less_than_equal|less than or equal"):
        NodeRetry.model_validate({"max": RETRY_MAX_CAP + 1})


def test_retry_backoff_seconds_capped() -> None:
    NodeRetry.model_validate({"backoff_seconds": BACKOFF_SECONDS_CAP})
    with pytest.raises(ValueError, match="less_than_equal|less than or equal"):
        NodeRetry.model_validate({"backoff_seconds": BACKOFF_SECONDS_CAP + 1})


def test_node_timeout_seconds_capped() -> None:
    NodeSpec.model_validate(
        {"id": "n", "type": "action", "action": "a.b", "timeout_seconds": NODE_TIMEOUT_SECONDS_CAP}
    )
    with pytest.raises(ValueError):
        NodeSpec.model_validate(
            {
                "id": "n", "type": "action", "action": "a.b",
                "timeout_seconds": NODE_TIMEOUT_SECONDS_CAP + 1,
            }
        )


def test_agent_node_timeout_seconds_has_tighter_cap() -> None:
    """Agent nodes cap per-attempt timeout tighter than the generic node
    ceiling (an agent turn is bounded work; a shell action can legitimately
    run longer)."""
    NodeSpec.model_validate(
        {"id": "n", "type": "agent", "agent": "x", "timeout_seconds": AGENT_TIMEOUT_SECONDS_CAP}
    )
    with pytest.raises(ValueError, match="per-attempt cap"):
        NodeSpec.model_validate(
            {
                "id": "n", "type": "agent", "agent": "x",
                "timeout_seconds": AGENT_TIMEOUT_SECONDS_CAP + 1,
            }
        )
    # still within the generic node cap, but over the agent-specific one
    assert AGENT_TIMEOUT_SECONDS_CAP < NODE_TIMEOUT_SECONDS_CAP


def test_timer_duration_capped() -> None:
    NodeSpec.model_validate({"id": "n", "type": "timer", "duration": f"{TIMER_DURATION_CAP_DAYS}d"})
    with pytest.raises(ValueError, match="cap"):
        NodeSpec.model_validate(
            {"id": "n", "type": "timer", "duration": f"{TIMER_DURATION_CAP_DAYS + 1}d"}
        )


def test_edge_if_length_capped() -> None:
    EdgeSpec.model_validate({"from": "a", "to": "b", "if": "x" * CONDITION_MAX_LEN})
    with pytest.raises(ValueError):
        EdgeSpec.model_validate({"from": "a", "to": "b", "if": "x" * (CONDITION_MAX_LEN + 1)})


def test_edge_max_fires_capped() -> None:
    EdgeSpec.model_validate({"from": "a", "to": "b", "max_fires": MAX_FIRES_CAP})
    with pytest.raises(ValueError):
        EdgeSpec.model_validate({"from": "a", "to": "b", "max_fires": MAX_FIRES_CAP + 1})


def test_limits_max_node_executions_capped() -> None:
    load_workflow_doc(
        _doc(limits={"max_node_executions": MAX_NODE_EXECUTIONS_CAP, "max_duration": "1h", "max_llm_calls": 0})
    )
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(
            _doc(
                limits={
                    "max_node_executions": MAX_NODE_EXECUTIONS_CAP + 1,
                    "max_duration": "1h",
                    "max_llm_calls": 0,
                }
            )
        )


def test_limits_max_llm_calls_capped() -> None:
    load_workflow_doc(
        _doc(limits={"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": MAX_LLM_CALLS_CAP})
    )
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(
            _doc(
                limits={
                    "max_node_executions": 10,
                    "max_duration": "1h",
                    "max_llm_calls": MAX_LLM_CALLS_CAP + 1,
                }
            )
        )


def test_limits_max_duration_capped() -> None:
    load_workflow_doc(
        _doc(limits={"max_node_executions": 10, "max_duration": f"{MAX_DURATION_CAP_DAYS}d", "max_llm_calls": 0})
    )
    with pytest.raises(WorkflowValidationError, match=f"{MAX_DURATION_CAP_DAYS}d cap"):
        load_workflow_doc(
            _doc(
                limits={
                    "max_node_executions": 10,
                    "max_duration": f"{MAX_DURATION_CAP_DAYS + 1}d",
                    "max_llm_calls": 0,
                }
            )
        )


def test_absurd_max_duration_rejected_at_load_not_overflow_at_runtime() -> None:
    """M2: `max_duration: 99999999999999d` used to raise OverflowError out
    of `timedelta` deep inside the engine (a run stuck `running` under its
    lease); now it never gets past load."""
    with pytest.raises(WorkflowValidationError, match="cap"):
        load_workflow_doc(
            _doc(
                limits={
                    "max_node_executions": 10,
                    "max_duration": "99999999999999d",
                    "max_llm_calls": 0,
                }
            )
        )


def test_trigger_required_inputs_and_defaults() -> None:
    doc = load_workflow_doc(
        _doc(trigger={"type": "manual", "inputs": {"mr_id": "!required", "note": "hi"}})
    )
    assert doc.trigger.required_inputs() == ["mr_id"]
    assert doc.trigger.defaults() == {"note": "hi"}


def test_workspace_plus_timer_warns(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "workspace.setup"},
                    {"id": "b", "type": "timer", "duration": "5m"},
                ],
                edges=[{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
            )
        )
    assert any("does not survive resume" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
#  Undeclared-output-reference warning (informational, never an error)
# ---------------------------------------------------------------------------


def _undeclared_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if "`outputs:` declaration" in r.message
    ]


def test_params_ref_to_node_declaring_no_outputs_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "agent", "agent": "diag"},
                    {"id": "b", "type": "action", "action": "x.z",
                     "with": {"body": "$nodes.a.outputs.summary"}},
                ],
            )
        )
    msgs = _undeclared_warnings(caplog)
    assert len(msgs) == 1
    assert "$nodes.a.outputs.summary" in msgs[0]
    assert "node 'b' with" in msgs[0]


def test_embedded_params_ref_to_undeclared_key_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Interpolation tokens inside longer strings feed the same warning."""
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "agent", "agent": "diag"},
                    {"id": "b", "type": "action", "action": "x.z",
                     "with": {"body": "Result: $nodes.a.outputs.summary (auto)"}},
                ],
            )
        )
    msgs = _undeclared_warnings(caplog)
    assert len(msgs) == 1
    assert "$nodes.a.outputs.summary" in msgs[0]


def test_embedded_params_ref_to_declared_key_is_quiet(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "agent", "agent": "diag",
                     "outputs": ["summary"]},
                    {"id": "b", "type": "action", "action": "x.z",
                     "with": {"body": "Result: $nodes.a.outputs.summary (auto)"}},
                ],
            )
        )
    assert _undeclared_warnings(caplog) == []


def test_edge_condition_ref_to_undeclared_key_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y",
                     "outputs": ["mr_state"]},
                    {"id": "b", "type": "action", "action": "x.z"},
                ],
                edges=[
                    {"from": "a", "to": "b",
                     "if": "$nodes.a.outputs.ci_status | default('') == 'failed'"},
                    {"from": "a", "to": "done"},
                    {"from": "b", "to": "done"},
                ],
            )
        )
    msgs = _undeclared_warnings(caplog)
    assert len(msgs) == 1
    assert "edge[0] if: $nodes.a.outputs.ci_status" in msgs[0]


def test_agent_inputs_ref_to_undeclared_key_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y",
                     "outputs": ["ticket"]},
                    {"id": "b", "type": "agent", "agent": "reader",
                     "inputs": {"nested": {"deep": "$nodes.a.outputs.tikcet"}}},
                ],
            )
        )
    msgs = _undeclared_warnings(caplog)
    assert len(msgs) == 1
    assert "node 'b' inputs: $nodes.a.outputs.tikcet" in msgs[0]


def test_declared_and_structural_refs_do_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "agent", "agent": "diag",
                     "outputs": ["summary"]},
                    {"id": "b", "type": "action", "action": "x.z",
                     "with": {
                         # declared key: fine
                         "body": "$nodes.a.outputs.summary",
                         # deeper path under a declared key: fine
                         "detail": "$nodes.a.outputs.summary.text",
                         # whole-outputs / status / error refs: no key to check
                         "all": "$nodes.a.outputs",
                         "state": "$nodes.a.status",
                         # unknown node id is a runtime concern, not this warning's
                         "ghost": "$nodes.nope.outputs.x",
                     }},
                ],
                edges=[
                    {"from": "a", "to": "b", "if": "$nodes.a.status == 'ok'"},
                    {"from": "a", "to": "done"},
                    {"from": "b", "to": "done"},
                ],
            )
        )
    assert _undeclared_warnings(caplog) == []


# ---------------------------------------------------------------------------
#  Loaders
# ---------------------------------------------------------------------------


def test_yaml_loader_with_env_expansion(tmp_path: Path) -> None:
    p = tmp_path / "wf.yaml"
    p.write_text(
        textwrap.dedent(
            """
            workflow: yamltest
            nodes:
              - {id: a, type: action, action: x.y, with: {msg: "${GREETING}"}}
            edges:
              - {from: a, to: done}
            limits: {max_node_executions: 5, max_duration: 1h, max_llm_calls: 0}
            """
        )
    )
    doc = load_workflow_yaml(p, env={"GREETING": "hello"})
    assert doc.workflow == "yamltest"
    assert doc.nodes[0].with_["msg"] == "hello"


def test_yaml_loader_rejects_non_mapping(tmp_path: Path) -> None:
    p = tmp_path / "wf.yaml"
    p.write_text("- just\n- a list\n")
    with pytest.raises(WorkflowValidationError, match="must be a mapping"):
        load_workflow_yaml(p)


def test_edges_from_returns_doc_order_with_indices() -> None:
    doc = load_workflow_doc(
        _doc(
            edges=[
                {"from": "a", "to": "done", "if": "false"},
                {"from": "b", "to": "done"},
                {"from": "a", "to": "b"},
            ]
        )
    )
    out = doc.edges_from("a")
    assert [(i, e.to) for i, e in out] == [(0, "done"), (2, "b")]


# ---------------------------------------------------------------------------
#  Unknown `$` reference roots (an error: a typo can never resolve)
# ---------------------------------------------------------------------------


def test_unknown_ref_root_in_params_is_an_error() -> None:
    with pytest.raises(WorkflowValidationError, match=r"\$tirgger"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "a",
                        "type": "action",
                        "action": "x.y",
                        "with": {"branch": "d3bs/$tirgger.ticket_id"},
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ]
            )
        )


def test_unknown_ref_root_error_anchors_on_the_node() -> None:
    try:
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y"},
                    {
                        "id": "b",
                        "type": "agent",
                        "agent": "some_agent",
                        "inputs": {"nested": ["$stages.x.outputs.y"]},
                    },
                ]
            )
        )
    except WorkflowValidationError as e:
        anchored = [s for s in e.structured if s.get("node_id") == "b"]
        assert anchored, f"expected an entry anchored on node 'b': {e.structured}"
        assert anchored[0]["field"] == "inputs"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_known_roots_and_non_ref_dollars_do_not_error() -> None:
    # $trigger/$nodes/$run resolve; dotless `$` forms are not references,
    # and `$$` escapes text that only looks like one.
    doc = load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "a",
                    "type": "action",
                    "action": "x.y",
                    "with": {
                        "branch": "d3bs/$trigger.ticket_id",
                        "status": "$nodes.b.status",
                        "run": "$run.id",
                        "shell": "echo $HOME && $(make test)",
                        "docs": "$$stages.x.outputs.y",
                        "price": "costs $5",
                    },
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ]
        )
    )
    assert doc.workflow == "t"


def test_trigger_map_payload_refs_are_not_flagged() -> None:
    # `trigger.map` speaks $payload.* (trigger_map.py), a different
    # resolver — this is the shipped pr_triage_hook.yaml shape.
    doc = load_workflow_doc(
        _doc(
            trigger={
                "type": "webhook",
                "provider": "github",
                "events": ["pull_request.opened"],
                "map": {
                    "repo_path": "$payload.repository.full_name",
                    "mr_id": "$payload.pull_request.number",
                },
                "inputs": {"repo_path": "!required", "mr_id": "!required"},
            }
        )
    )
    assert doc.trigger.map["mr_id"] == "$payload.pull_request.number"


# ---------------------------------------------------------------------------
#  H5: ${secret:KEY} / ${VAR} reference placement — with: only
# ---------------------------------------------------------------------------


def test_secret_ref_under_with_is_allowed_and_never_substituted() -> None:
    doc = load_workflow_doc(
        _doc(
            nodes=[
                {
                    "id": "a",
                    "type": "action",
                    "action": "x.y",
                    "with": {"token": "${secret:GITLAB_TOKEN}", "url": "${D3BS_WF_URL}"},
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ]
        )
    )
    assert doc.nodes[0].with_ == {
        "token": "${secret:GITLAB_TOKEN}",
        "url": "${D3BS_WF_URL}",
    }
    # never resolved — the literal reference round-trips through dump too.
    dumped = doc.model_dump_json(by_alias=True)
    assert "${secret:GITLAB_TOKEN}" in dumped
    assert "${D3BS_WF_URL}" in dumped


def test_secret_ref_under_agent_inputs_rejected_and_anchored() -> None:
    try:
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "a",
                        "type": "agent",
                        "agent": "some_agent",
                        "inputs": {"tok": "${secret:GITLAB_TOKEN}"},
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ]
            )
        )
    except WorkflowValidationError as e:
        assert "only allowed in action arguments" in str(e)
        anchored = [s for s in e.structured if s.get("node_id") == "a"]
        assert anchored, f"expected an entry anchored on node 'a': {e.structured}"
        assert anchored[0]["field"] == "inputs"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_secret_ref_under_human_prompt_rejected_and_anchored() -> None:
    try:
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "gate",
                        "type": "human",
                        "prompt": "token is ${secret:GITLAB_TOKEN}",
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ],
                edges=[
                    {"from": "gate", "to": "b"},
                    {"from": "b", "to": "done"},
                ],
            )
        )
    except WorkflowValidationError as e:
        assert "only allowed in action arguments" in str(e)
        anchored = [s for s in e.structured if s.get("node_id") == "gate"]
        assert anchored, f"expected an entry anchored on node 'gate': {e.structured}"
        assert anchored[0]["field"] == "prompt"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_env_ref_under_agent_inputs_rejected_too() -> None:
    with pytest.raises(WorkflowValidationError, match="only allowed in action arguments"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {
                        "id": "a",
                        "type": "agent",
                        "agent": "some_agent",
                        "inputs": {"tok": "${D3BS_WF_URL}"},
                    },
                    {"id": "b", "type": "action", "action": "x.z"},
                ]
            )
        )


def test_secret_ref_in_description_rejected() -> None:
    try:
        load_workflow_doc(_doc(description="uses ${secret:X} for auth"))
    except WorkflowValidationError as e:
        anchored = [s for s in e.structured if s.get("field") == "description"]
        assert anchored, f"expected a description-anchored entry: {e.structured}"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_secret_ref_in_edge_if_rejected_and_anchors_on_edge_index() -> None:
    try:
        load_workflow_doc(
            _doc(
                edges=[
                    {"from": "a", "to": "b", "if": "'${secret:X}' == $trigger.x"},
                    {"from": "b", "to": "done"},
                ]
            )
        )
    except WorkflowValidationError as e:
        anchored = [s for s in e.structured if s.get("edge_index") == 0]
        assert anchored, f"expected an entry anchored on edge[0]: {e.structured}"
    else:  # pragma: no cover - the load must fail
        raise AssertionError("expected WorkflowValidationError")


def test_secret_ref_in_trigger_map_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="only allowed in action arguments"):
        load_workflow_doc(
            _doc(
                trigger={
                    "type": "webhook",
                    "provider": "github",
                    "map": {"token": "${secret:X}"},
                }
            )
        )


def test_secret_ref_in_trigger_inputs_default_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="only allowed in action arguments"):
        load_workflow_doc(_doc(trigger={"inputs": {"token": "${secret:X}"}}))


def test_secret_ref_placement_checked_before_condition_compile() -> None:
    # A ref inside `if:` would otherwise blow up inside compile_condition
    # with a confusing syntax error — the placement check must win.
    with pytest.raises(WorkflowValidationError, match="only allowed in action arguments"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "${secret:X}"}, {"from": "b", "to": "done"}])
        )


def test_secret_ref_regex_does_not_match_env_syntax() -> None:
    assert SECRET_REF.match("${secret:FOO_BAR.baz-1}")
    assert not SECRET_REF.match("${FOO_BAR}")


# ---------------------------------------------------------------------------
#  PR 3.3 / decision #4: restricted grammar `if:` validation + node-id
#  typo catch (the restricted grammar is null-safe — see expr.py — so a
#  typo'd $nodes.<id> would otherwise silently evaluate false forever;
#  caught statically here instead).
# ---------------------------------------------------------------------------


def test_edge_condition_unknown_node_id_rejected_at_load() -> None:
    with pytest.raises(WorkflowValidationError, match="unknown node id 'ghost'"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "$nodes.ghost.status == 'ok'"}, {"from": "b", "to": "done"}])
        )


def test_edge_condition_jinja_fallback_still_warns_not_errors_on_unknown_node(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # A BARE (non-$) ref never parses under the restricted grammar, so it
    # always falls back to the deprecated Jinja evaluator — which still
    # only catches a typo'd node id at RUNTIME (StrictUndefined), same as
    # before PR 3.3. Loading must still succeed (with a warning).
    with caplog.at_level("WARNING"):
        doc = load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "nodes.ghost.status == 'ok'"}, {"from": "b", "to": "done"}])
        )
    assert doc.workflow == "t"
    assert any("deprecated Jinja fallback" in r.getMessage() for r in caplog.records)


def test_edge_condition_restricted_grammar_loads_with_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "$nodes.a.status == 'ok'"}, {"from": "b", "to": "done"}])
        )
    assert caplog.records == []


def test_edge_condition_strict_mode_rejects_jinja_fallback_at_load(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("D3BS_CONDITIONS_STRICT", "1")
    with pytest.raises(WorkflowValidationError, match="D3BS_CONDITIONS_STRICT"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "nodes.a.status == 'ok'"}, {"from": "b", "to": "done"}])
        )


def test_edge_condition_genuinely_broken_still_a_load_error() -> None:
    with pytest.raises(WorkflowValidationError, match="failed to compile"):
        load_workflow_doc(
            _doc(edges=[{"from": "a", "to": "b", "if": "nodes.a.status =="}, {"from": "b", "to": "done"}])
        )


# ---------------------------------------------------------------------------
#  PR 3.3: $trigger.payload.<path> (canonical) vs deprecated $payload.<path>
# ---------------------------------------------------------------------------


def test_trigger_map_canonical_form_loads_with_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        doc = load_workflow_doc(
            _doc(
                trigger={
                    "type": "webhook",
                    "provider": "github",
                    "map": {"mr_id": "$trigger.payload.pull_request.number"},
                    "inputs": {"mr_id": "!required"},
                }
            )
        )
    assert doc.trigger.map["mr_id"] == "$trigger.payload.pull_request.number"
    assert caplog.records == []


def test_trigger_map_legacy_payload_form_warns() -> None:
    caplog_records: list[str] = []
    import logging

    class _Handler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            caplog_records.append(record.getMessage())

    logger = logging.getLogger("d3bs.core.workflow.schema")
    handler = _Handler()
    logger.addHandler(handler)
    try:
        load_workflow_doc(
            _doc(
                trigger={
                    "type": "webhook",
                    "provider": "github",
                    "map": {"mr_id": "$payload.pull_request.number"},
                    "inputs": {"mr_id": "!required"},
                }
            )
        )
    finally:
        logger.removeHandler(handler)
    assert any("deprecated $payload" in m for m in caplog_records)


# ---------------------------------------------------------------------------
#  PR 3.3: secrets: block + $secrets.NAME
# ---------------------------------------------------------------------------


def test_secrets_block_declares_a_name_and_with_reference_resolves() -> None:
    doc = load_workflow_doc(
        _doc(
            secrets={"GITLAB_TOKEN": {"secret": "gitlab_token"}, "API_HOST": {"env": "API_HOST"}},
            nodes=[
                {
                    "id": "a", "type": "action", "action": "x.y",
                    "with": {"token": "$secrets.GITLAB_TOKEN", "host": "$secrets.API_HOST"},
                },
                {"id": "b", "type": "action", "action": "x.z"},
            ],
        )
    )
    assert doc.secrets["GITLAB_TOKEN"].secret == "gitlab_token"
    assert doc.secrets["API_HOST"].env == "API_HOST"
    assert doc.nodes[0].with_ == {"token": "$secrets.GITLAB_TOKEN", "host": "$secrets.API_HOST"}


def test_secrets_decl_needs_exactly_one_of_secret_or_env() -> None:
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(_doc(secrets={"X": {}}))
    with pytest.raises(WorkflowValidationError):
        load_workflow_doc(_doc(secrets={"X": {"secret": "a", "env": "B"}}))


def test_secrets_block_invalid_name_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match="invalid name"):
        load_workflow_doc(_doc(secrets={"1bad": {"secret": "a"}}))


def test_undeclared_secrets_reference_rejected() -> None:
    with pytest.raises(WorkflowValidationError, match=r"\$secrets\.GHOST"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y", "with": {"t": "$secrets.GHOST"}},
                    {"id": "b", "type": "action", "action": "x.z"},
                ]
            )
        )


def test_secrets_reference_outside_with_rejected_like_secret_ref() -> None:
    with pytest.raises(WorkflowValidationError, match="only allowed in action arguments"):
        load_workflow_doc(
            _doc(
                secrets={"X": {"secret": "a"}},
                edges=[{"from": "a", "to": "b", "if": "$secrets.X == 'x'"}, {"from": "b", "to": "done"}],
            )
        )


def test_legacy_secret_ref_without_secrets_block_warns(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y", "with": {"t": "${secret:X}"}},
                    {"id": "b", "type": "action", "action": "x.z"},
                ]
            )
        )
    assert any("no secrets: block declared" in r.getMessage() for r in caplog.records)


def test_legacy_secret_ref_with_secrets_block_present_does_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # A doc that HAS declared a secrets: block (for some other name) is
    # still allowed to keep an unrelated ${secret:...} reference around
    # for one release without a warning — only a doc with NO secrets:
    # block at all is treated as pre-PR-3.3.
    with caplog.at_level("WARNING"):
        load_workflow_doc(
            _doc(
                secrets={"OTHER": {"secret": "other"}},
                nodes=[
                    {"id": "a", "type": "action", "action": "x.y", "with": {"t": "${secret:X}"}},
                    {"id": "b", "type": "action", "action": "x.z"},
                ],
            )
        )
    assert not any("no secrets: block declared" in r.getMessage() for r in caplog.records)
