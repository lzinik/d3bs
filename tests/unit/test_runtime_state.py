"""RunStateFile: init/resume/fresh, node recording, budgets, atomicity."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from d3bs.runtime.state import RunStateFile, StateError


@pytest.fixture
def state(tmp_path: Path) -> RunStateFile:
    return RunStateFile(tmp_path / ".d3bs-run.json")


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
