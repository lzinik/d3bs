"""ci_babysitter decision matrix against scripted check states + fake clock."""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.pipeline import StageResult
from d3bs.core.workflow.actions import ActionContext, ActionError, ActionRegistry
from d3bs.core.workflow.engine import RunHandle, WorkflowEngine
from d3bs.core.workflow.schema import load_workflow
from d3bs.workflows import BUILTIN_WORKFLOWS

from .test_workflow_engine import FakeClock, ScriptedRunner, _engine

TRIGGER = {"repo_host": "github.com", "repo_path": "lzinik/d3bs", "mr_id": "5"}


def _check(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "provider": "github",
        "mr_state": "opened",
        "ci_status": "success",
        "has_conflicts": False,
        "approved": None,
        "behind_count": 0,
    }
    base.update(overrides)
    return base


class Script:
    """Feeds repo.check_mr a scripted sequence; records comment posts."""

    def __init__(self, states: list[dict[str, Any] | Exception]) -> None:
        self.states = list(states)
        self.checks = 0
        self.comments: list[str] = []

    def install(self, registry: ActionRegistry) -> None:
        async def check_mr(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
            self.checks += 1
            state = self.states.pop(0) if self.states else _check()
            if isinstance(state, Exception):
                raise state
            return state

        async def post(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
            self.comments.append(args["body"])
            return {"posted": True}

        registry.register("repo.check_mr", check_mr, idempotent=True)
        registry.register("repo.post_mr_comment", post, idempotent=False)


async def _drive_to_terminal(
    engine: WorkflowEngine, clock: FakeClock, run_id: str, *, max_wakes: int = 50
) -> RunHandle:
    handle = await engine.execute(run_id)
    wakes = 0
    while handle.status == "parked":
        wakes += 1
        assert wakes <= max_wakes, "babysitter never terminated"
        clock.advance(301)
        handle = await engine.resume(run_id)
    return handle


def _setup(states: list[dict[str, Any] | Exception], *, runner: ScriptedRunner | None = None):
    engine, store, registry, runner_out, clock = _engine(runner=runner)
    script = Script(states)
    script.install(registry)
    doc = load_workflow("ci_babysitter")
    return engine, store, clock, script, doc, runner_out


# ---------------------------------------------------------------------------


def test_builtin_doc_validates() -> None:
    doc = load_workflow("ci_babysitter")
    assert doc.workflow == "ci_babysitter"
    assert doc.start == "check"
    assert BUILTIN_WORKFLOWS["ci_babysitter"]["limits"]["max_duration"] == "14d"


async def test_green_then_merged_terminates_done() -> None:
    engine, store, clock, script, doc, _ = _setup(
        [_check(), _check(), _check(mr_state="merged")]
    )
    run_id = await engine.start_run(doc, TRIGGER)
    handle = await _drive_to_terminal(engine, clock, run_id)
    assert handle.status == "done"
    assert script.checks == 3
    assert script.comments == []
    counts = await store.counts(run_id)
    assert counts["llm_calls"] == 0  # deterministic spine: no LLM on green


async def test_failed_ci_diagnoses_once_and_reports() -> None:
    runner = ScriptedRunner(
        {"diagnose": [StageResult(status="ok", outputs={"summary": "CI is red: conflicts."})]}
    )
    engine, store, clock, script, doc, _ = _setup(
        [
            _check(ci_status="failed", has_conflicts=True),
            _check(ci_status="failed", has_conflicts=True),  # still red: NO re-diagnose
            _check(mr_state="merged"),
        ],
        runner=runner,
    )
    run_id = await engine.start_run(doc, TRIGGER)
    handle = await _drive_to_terminal(engine, clock, run_id)
    assert handle.status == "done"
    assert script.comments == ["CI is red: conflicts."]
    assert len(runner.calls) == 1  # diagnose ran exactly once
    assert (await store.counts(run_id))["llm_calls"] == 1


async def test_failed_diagnose_never_blocks_the_watch() -> None:
    runner = ScriptedRunner({"diagnose": [StageResult(status="failed", error="no api key")]})
    engine, _, clock, script, doc, _ = _setup(
        [_check(ci_status="failed"), _check(ci_status="failed"), _check(mr_state="closed")],
        runner=runner,
    )
    run_id = await engine.start_run(doc, TRIGGER)
    handle = await _drive_to_terminal(engine, clock, run_id)
    assert handle.status == "done"  # closed also ends the watch
    assert script.comments == []  # nothing posted
    assert len(runner.calls) == 1  # and no diagnose retry storm


async def test_check_api_outage_naps_instead_of_dying() -> None:
    engine, _, clock, script, doc, _ = _setup(
        [
            ActionError("api down"),  # attempt 1
            ActionError("api down"),  # attempt 2 (node retry)
            ActionError("api down"),  # attempt 3 -> node failed
            _check(mr_state="merged"),  # next wake: recovered
        ]
    )
    run_id = await engine.start_run(doc, TRIGGER)
    handle = await _drive_to_terminal(engine, clock, run_id)
    assert handle.status == "done"
    assert script.checks == 4
    # the failed check consumed the retry backoffs on the fake clock
    assert clock.sleeps.count(30.0) == 2


async def test_deadline_escalates_a_stuck_watch() -> None:
    engine, _, clock, script, doc, _ = _setup([])  # always green, never merges
    run_id = await engine.start_run(doc, TRIGGER)
    handle = await engine.execute(run_id)
    assert handle.status == "parked"
    clock.advance(15 * 86400)  # 15 days later
    handle = await engine.resume(run_id)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_duration"


async def test_missing_trigger_inputs_rejected() -> None:
    engine, _, _, _, doc, _ = _setup([])
    with pytest.raises(Exception, match="repo_host"):
        await engine.start_run(doc, {"mr_id": "5"})
