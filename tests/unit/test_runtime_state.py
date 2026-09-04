"""RunStateFile: init/resume/fresh, node recording, budgets, atomicity."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.runtime.graph import GraphGuide
from d3bs.runtime.state import RunStateFile, StateError
from tests.unit.test_runtime_graph import DEMO_DOC


@pytest.fixture
def state(tmp_path: Path) -> RunStateFile:
    return RunStateFile(tmp_path / ".d3bs-run.json")


@pytest.fixture
def graph_state(tmp_path: Path) -> RunStateFile:
    """RunStateFile with DEMO_DOC's graph loaded (see test_runtime_graph.py
    for the doc's shape: `check` (edge_mode first) -> done|fix|failed,
    `fix` -> check, `check->fix` capped at 2 fires)."""
    guide = GraphGuide(load_workflow_doc(DEMO_DOC))
    return RunStateFile(tmp_path / ".d3bs-run.json", guide=guide)


async def test_init_record_read_cycle(state: RunStateFile) -> None:
    s = await state.init("ci_babysitter", inputs={"mr_id": "7"},
                         limits={"max_node_executions": 100})
    assert s["status"] == "running" and s["run_id"].startswith("exp-")
    assert s["trigger"] == {"mr_id": "7"}

    out = await state.record_node("check", "ok", outputs={"mr_state": "opened"})
    assert out["recorded"] is True and out["counts"]["node_executions"] == 1
    assert "budget_exceeded" not in out

    view = await state.read()
    assert view["nodes"]["check"] == {
        "status": "ok", "outputs": {"mr_state": "opened"}, "error": None,
        "executions": 1, "last_at": view["nodes"]["check"]["last_at"],
    }
    assert view["history"][0]["node_id"] == "check"


async def test_reinit_same_workflow_resumes(state: RunStateFile) -> None:
    first = await state.init("ci_babysitter")
    await state.record_node("check", "ok")
    resumed = await state.init("ci_babysitter")
    assert resumed["run_id"] == first["run_id"]
    assert resumed["nodes"]["check"]["status"] == "ok"


async def test_reinit_after_terminal_starts_fresh(state: RunStateFile, tmp_path: Path) -> None:
    first = await state.init("ci_babysitter")
    await state.record_node("check", "ok", run_status="done")
    second = await state.init("ci_babysitter")
    assert second["run_id"] != first["run_id"]
    assert second["nodes"] == {}
    assert list(tmp_path.glob(".d3bs-run.json.bak-*"))  # old run archived


async def test_fresh_archives_running_state(state: RunStateFile, tmp_path: Path) -> None:
    first = await state.init("ci_babysitter")
    second = await state.init("ci_babysitter", fresh=True)
    assert second["run_id"] != first["run_id"]
    assert list(tmp_path.glob(".d3bs-run.json.bak-*"))


async def test_wrong_workflow_rejected(state: RunStateFile) -> None:
    await state.init("ci_babysitter")
    with pytest.raises(StateError, match="belongs to workflow 'ci_babysitter'"):
        await state.init("ticket_to_mr")


async def test_validation_errors(state: RunStateFile) -> None:
    await state.init("wf")
    with pytest.raises(StateError, match="invalid node status"):
        await state.record_node("check", "sorta-ok")
    with pytest.raises(StateError, match="invalid node_id"):
        await state.record_node("Not Valid!", "ok")
    with pytest.raises(StateError, match="invalid run_status"):
        await state.record_node("check", "ok", run_status="finished")


async def test_record_without_init_rejected(state: RunStateFile) -> None:
    with pytest.raises(StateError, match="checkpoint_init first"):
        await state.record_node("check", "ok")


async def test_budget_warning_not_brick(state: RunStateFile) -> None:
    await state.init("wf", limits={"max_node_executions": 2})
    assert "budget_exceeded" not in await state.record_node("a", "ok")
    out = await state.record_node("a", "ok")
    assert out["budget_exceeded"] is True
    assert "stop now" in out["warning"]
    # still records past the budget — warn, don't brick
    out = await state.record_node("a", "failed")
    assert out["recorded"] is True and out["counts"]["node_executions"] == 3


async def test_run_status_terminal(state: RunStateFile) -> None:
    await state.init("wf")
    out = await state.record_node("check", "ok", run_status="done")
    assert out["run_status"] == "done"
    assert (await state.read())["status"] == "done"


async def test_no_tmp_residue_and_history_cap(state: RunStateFile, tmp_path: Path) -> None:
    await state.init("wf")
    for _ in range(510):
        await state.record_node("spin", "ok")
    assert not list(tmp_path.glob("*.tmp-*"))
    view = await state.read()
    assert len(view["history"]) == 500
    assert view["history"][-1]["seq"] == 510
    assert view["nodes"]["spin"]["executions"] == 510


async def test_read_before_init(state: RunStateFile) -> None:
    view = await state.read()
    assert view == {"status": "no_run", "note": "call checkpoint_init first"}


def test_current_run_id_sync(tmp_path: Path) -> None:
    state = RunStateFile(tmp_path / "s.json")
    assert state.current_run_id() is None


async def test_generated_run_id_matches_shape_check(state: RunStateFile) -> None:
    """Whatever the sidecar generates must satisfy the same regex
    builtin_actions.git_commit_all validates ctx.run_id against (C1)."""
    from d3bs.runtime.state import _RUN_ID_RE

    s = await state.init("wf")
    assert _RUN_ID_RE.match(s["run_id"])


async def test_invalid_run_id_in_state_file_rejected(tmp_path: Path) -> None:
    """C1: the harness's model can edit .d3bs-run.json; a run_id that
    doesn't match the shape git_commit_all requires must be rejected on
    load rather than silently handed to callers."""
    path = tmp_path / ".d3bs-run.json"
    path.write_text(
        json.dumps(
            {
                "version": 0,
                "workflow": "wf",
                "run_id": "x'; echo INJECTED; echo '",
                "status": "running",
                "trigger": {},
                "limits": {},
                "counts": {"node_executions": 0},
                "nodes": {},
                "history": [],
            }
        ),
        encoding="utf-8",
    )
    state = RunStateFile(path)
    with pytest.raises(StateError, match="invalid run_id"):
        await state.read()
    with pytest.raises(StateError, match="invalid run_id"):
        await state.init("wf")
    with pytest.raises(StateError, match="invalid run_id"):
        state.current_run_id()


# ---------------------------------------------------------------------------
#  Graph mode (RunStateFile(path, guide=GraphGuide(doc))) — see
#  test_runtime_graph.py's DEMO_DOC for the fixture graph's shape.
# ---------------------------------------------------------------------------


async def test_graph_init_rejects_wrong_workflow_name(graph_state: RunStateFile) -> None:
    with pytest.raises(StateError, match="does not match the loaded graph"):
        await graph_state.init("some_other_workflow", inputs={"target": "t"})


async def test_graph_init_rejects_missing_required_input(graph_state: RunStateFile) -> None:
    with pytest.raises(StateError, match=r"missing required trigger inputs: \['target'\]"):
        await graph_state.init("graph_demo")


async def test_graph_init_lists_entry_node_as_eligible(graph_state: RunStateFile) -> None:
    s = await graph_state.init("graph_demo", inputs={"target": "t"})
    assert s["eligible"] == ["check"]
    assert s["limits"] == {
        "max_node_executions": 20, "max_duration": "1h", "max_llm_calls": 0,
    }


async def test_graph_init_explicit_limits_override_doc_defaults(graph_state: RunStateFile) -> None:
    s = await graph_state.init(
        "graph_demo", inputs={"target": "t"}, limits={"max_node_executions": 3}
    )
    assert s["limits"]["max_node_executions"] == 3
    assert s["limits"]["max_duration"] == "1h"  # un-overridden doc default


async def test_graph_record_non_eligible_node_rejected(graph_state: RunStateFile) -> None:
    """The refusal must name a concrete recovery action (a small model
    following it verbatim, not just being told a fact, is the point)."""
    await graph_state.init("graph_demo", inputs={"target": "t"})
    with pytest.raises(
        StateError,
        match=r"not eligible.*do not retry it.*node_id='check'.*eligible node id\(s\): \['check'\]",
    ):
        await graph_state.record_node("fix", "ok")


async def test_graph_record_no_node_eligible_message_distinct(
    graph_state: RunStateFile,
) -> None:
    """When NOTHING is eligible (the run already reached a terminal
    status), the refusal says so instead of pointing at an empty list."""
    await graph_state.init("graph_demo", inputs={"target": "t"})
    await graph_state.record_node("check", "ok", outputs={"state": "merged"})  # -> done
    with pytest.raises(StateError, match=r"no node is currently eligible.*terminal status"):
        await graph_state.record_node("fix", "ok")


async def test_graph_record_unknown_node_rejected(graph_state: RunStateFile) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    with pytest.raises(StateError, match="not in workflow"):
        await graph_state.record_node("ghost", "ok")


async def test_graph_record_computes_next_from_condition(graph_state: RunStateFile) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    out = await graph_state.record_node("check", "ok", outputs={"state": "broken"})
    assert out["next"] == ["fix"]
    assert out["eligible"] == ["fix"]
    assert out["budget"] == {"used": 1, "max": 20}
    assert out["run_status"] == "running"  # not terminal yet


async def test_graph_edge_mode_first_stops_at_first_true_edge(graph_state: RunStateFile) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    out = await graph_state.record_node("check", "ok", outputs={"state": "merged"})
    # "done" (idx0) wins even though the unconditional catch-all (idx2)
    # would also be true — edge_mode "first" stops at the first match.
    assert out["next"] == ["done"]
    assert out["run_status"] == "done"  # terminal sentinel auto-detected


async def test_graph_max_fires_exhausts_loop_back(graph_state: RunStateFile) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    for _ in range(2):
        out = await graph_state.record_node("check", "ok", outputs={"state": "broken"})
        assert out["next"] == ["fix"]
        fix_out = await graph_state.record_node("fix", "ok")
        assert fix_out["next"] == ["check"]
    # third time: the check->fix edge (max_fires=2) is exhausted, so
    # `check` falls through to the unconditional catch-all instead.
    out = await graph_state.record_node("check", "ok", outputs={"state": "broken"})
    assert out["next"] == ["failed"]
    assert out["run_status"] == "failed"
    assert out["eligible"] == []


async def test_graph_terminal_sentinel_sets_run_status_automatically(
    graph_state: RunStateFile,
) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    out = await graph_state.record_node("check", "ok", outputs={"state": "merged"})
    assert out["run_status"] == "done"
    view = await graph_state.read()
    assert view["status"] == "done"


async def test_graph_budget_hard_stop_only_escalated_accepted(
    graph_state: RunStateFile,
) -> None:
    await graph_state.init(
        "graph_demo", inputs={"target": "t"}, limits={"max_node_executions": 1}
    )
    await graph_state.record_node("check", "ok", outputs={"state": "in_progress"})
    # budget already exhausted (1/1) — a normal record is refused...
    with pytest.raises(StateError, match="execution budget exhausted"):
        await graph_state.record_node("fix", "ok")
    # ...but an explicit escalation is always accepted, bypassing the
    # eligibility gate too (fix is not eligible per the graph).
    out = await graph_state.record_node("fix", "escalated", run_status="escalated")
    assert out["recorded"] is True
    assert out["run_status"] == "escalated"


async def test_graph_checkpoint_next_matches_state_and_survives_reopen(
    graph_state: RunStateFile, tmp_path: Path,
) -> None:
    await graph_state.init("graph_demo", inputs={"target": "t"})
    out = await graph_state.record_node("check", "ok", outputs={"state": "broken"})
    view = await graph_state.frontier()
    assert view == {
        "status": "running",
        "eligible": out["eligible"],
        "last_node": "check",
        "budget": {"used": 1, "max": 20},
    }
    # Crash-resume: a FRESH RunStateFile re-reading the same file (a new
    # process, same as a killed-and-restarted harness session) must
    # compute the identical eligible set — everything it needs is
    # persisted, not in-memory.
    guide = GraphGuide(load_workflow_doc(DEMO_DOC))
    reopened = RunStateFile(tmp_path / ".d3bs-run.json", guide=guide)
    assert await reopened.frontier() == view


async def test_graph_legacy_mode_checkpoint_next_has_no_eligible(
    state: RunStateFile,
) -> None:
    await state.init("wf")
    view = await state.frontier()
    assert view["eligible"] == []
    assert view["budget"] == {"used": 0, "max": None}


# ---------------------------------------------------------------------------
#  Graph mode + human nodes (PR 5.1, `type: human`, merged into main):
#  outputs.decision validation before a human node's record is accepted.
# ---------------------------------------------------------------------------


def _human_doc(*, timeout: str | None) -> dict[str, Any]:
    node: dict[str, Any] = {
        "id": "gate", "type": "human",
        "prompt": "Ship it?",
        "choices": ["approve", "reject"],
        "edge_mode": "first",  # the catch-all (gate->failed) must not
        # co-fire alongside gate->ship — same pattern as ci_babysitter's
        # `check` node.
    }
    if timeout is not None:
        node["timeout"] = timeout
    return {
        "workflow": "approval_demo",
        "start": "gate",
        "nodes": [
            node,
            {"id": "ship", "type": "action", "action": "demo.ship", "with": {}},
        ],
        "edges": [
            {"from": "gate", "to": "ship",
             "if": "$nodes.gate.outputs.decision == 'approve'"},
            {"from": "gate", "to": "failed"},
            {"from": "ship", "to": "done"},
        ],
        "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
    }


def _human_state(tmp_path: Path, *, timeout: str | None = "2h") -> RunStateFile:
    guide = GraphGuide(load_workflow_doc(_human_doc(timeout=timeout)))
    return RunStateFile(tmp_path / ".d3bs-run.json", guide=guide)


async def test_graph_human_node_missing_decision_rejected(tmp_path: Path) -> None:
    state = _human_state(tmp_path)
    await state.init("approval_demo")
    with pytest.raises(
        StateError,
        match=r"human node 'gate' requires outputs\.decision to be one of "
              r"\['approve', 'reject', 'timeout'\]; got None",
    ):
        await state.record_node("gate", "ok")


async def test_graph_human_node_invalid_decision_rejected(tmp_path: Path) -> None:
    state = _human_state(tmp_path)
    await state.init("approval_demo")
    with pytest.raises(StateError, match="do not guess or invent one"):
        await state.record_node("gate", "ok", outputs={"decision": "maybe"})


async def test_graph_human_node_valid_decision_accepted(tmp_path: Path) -> None:
    state = _human_state(tmp_path)
    await state.init("approval_demo")
    out = await state.record_node("gate", "ok", outputs={"decision": "approve"})
    assert out["next"] == ["ship"]


async def test_graph_human_node_timeout_decision_accepted_when_declared(
    tmp_path: Path,
) -> None:
    state = _human_state(tmp_path, timeout="2h")
    await state.init("approval_demo")
    out = await state.record_node("gate", "ok", outputs={"decision": "timeout"})
    assert out["next"] == ["failed"]  # the catch-all — "timeout" != "approve"
    assert out["run_status"] == "failed"


async def test_graph_human_node_timeout_rejected_when_not_declared(
    tmp_path: Path,
) -> None:
    state = _human_state(tmp_path, timeout=None)
    await state.init("approval_demo")
    with pytest.raises(StateError, match=r"one of \['approve', 'reject'\]; got 'timeout'"):
        await state.record_node("gate", "ok", outputs={"decision": "timeout"})


async def test_graph_human_node_budget_escalation_bypasses_decision_check(
    tmp_path: Path,
) -> None:
    """Same bypass as the eligibility gate: a budget-forced escalation
    must always be reachable, even mid-human-node with no real decision."""
    guide = GraphGuide(load_workflow_doc(_human_doc(timeout="2h")))
    state = RunStateFile(tmp_path / ".d3bs-run.json", guide=guide)
    await state.init("approval_demo", limits={"max_node_executions": 0})
    out = await state.record_node("gate", "escalated", run_status="escalated")
    assert out["run_status"] == "escalated"
