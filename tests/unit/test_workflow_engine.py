"""Engine traversal, limits, retries, timers, park/resume."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest

from d3bs.core.pipeline import StageResult
from d3bs.core.workflow.actions import ActionContext, ActionError, ActionRegistry
from d3bs.core.workflow.engine import Clock, WorkflowEngine, WorkflowEngineError
from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.core.workflow.store import WorkflowStore

# ---------------------------------------------------------------------------
#  Fakes
# ---------------------------------------------------------------------------


class FakeClock(Clock):
    def __init__(self) -> None:
        self.current = datetime(2026, 8, 24, 12, 0, 0, tzinfo=UTC)
        self.sleeps: list[float] = []

    def now(self) -> datetime:
        return self.current

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.current += timedelta(seconds=seconds)

    def advance(self, seconds: float) -> None:
        self.current += timedelta(seconds=seconds)


class ScriptedRunner:
    """StageRunner fake: per-node scripted StageResults, records calls."""

    def __init__(self, script: dict[str, list[StageResult]] | None = None) -> None:
        self.script = script or {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def __call__(self, stage: Any, spec: Any, inputs: dict[str, Any], sandbox: Any) -> StageResult:
        self.calls.append((stage.id, inputs))
        queue = self.script.get(stage.id)
        if queue:
            return queue.pop(0)
        return StageResult(status="ok", outputs={"echo": stage.id})


def _ok(**outputs: Any) -> StageResult:
    return StageResult(status="ok", outputs=outputs)


def _failed(error: str = "boom") -> StageResult:
    return StageResult(status="failed", error=error)


def _limits(**overrides: Any) -> dict[str, Any]:
    base = {"max_node_executions": 50, "max_duration": "1h", "max_llm_calls": 10}
    base.update(overrides)
    return base


def _engine(
    *,
    store: WorkflowStore | None = None,
    registry: ActionRegistry | None = None,
    runner: ScriptedRunner | None = None,
    clock: FakeClock | None = None,
    agent_resolver: Any = None,
) -> tuple[WorkflowEngine, WorkflowStore, ActionRegistry, ScriptedRunner, FakeClock]:
    store = store or WorkflowStore(":memory:")
    registry = registry or ActionRegistry()
    runner = runner or ScriptedRunner()
    clock = clock or FakeClock()
    engine = WorkflowEngine(
        store=store,
        registry=registry,
        stage_runner=runner,  # type: ignore[arg-type]
        agent_resolver=agent_resolver or (lambda name, params: {"agent": name}),
        sandbox_factory=lambda: MagicMock(),
        clock=clock,
    )
    return engine, store, registry, runner, clock


def _register_recorder(registry: ActionRegistry, name: str, *, result: dict[str, Any] | None = None,
                       calls: list[dict[str, Any]] | None = None, idempotent: bool = True) -> list[dict[str, Any]]:
    log: list[dict[str, Any]] = calls if calls is not None else []

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        log.append(args)
        return dict(result or {"done": True})

    registry.register(name, act, idempotent=idempotent)
    return log


async def _run(engine: WorkflowEngine, doc_dict: dict[str, Any], trigger: dict[str, Any] | None = None):
    doc = load_workflow_doc(doc_dict)
    run_id = await engine.start_run(doc, trigger or {})
    handle = await engine.execute(run_id)
    return run_id, handle


# ---------------------------------------------------------------------------
#  Basic traversal
# ---------------------------------------------------------------------------


async def test_linear_run_completes_done() -> None:
    engine, store, registry, runner, _ = _engine()
    calls = _register_recorder(registry, "x.a")
    doc = {
        "workflow": "linear",
        "nodes": [
            {"id": "one", "type": "action", "action": "x.a", "with": {"v": "$trigger.v"}},
            {"id": "two", "type": "agent", "agent": "echoer", "inputs": {"prev": "$nodes.one.outputs.done"}},
        ],
        "edges": [{"from": "one", "to": "two"}, {"from": "two", "to": "done"}],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc, {"v": 42})
    assert handle.status == "done"
    assert calls == [{"v": 42}]
    assert runner.calls == [("two", {"prev": True})]
    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("one", "ok"), ("two", "ok")]


async def test_agent_outputs_flow_undeclared() -> None:
    """Semantics pin: an agent node's StageResult.outputs are stored into
    run state WHOLESALE — the declared `outputs:` list (empty here) is
    informational scaffolding, never a runtime filter. Downstream
    `$nodes.<id>.outputs.<key>` refs resolve against what the stage
    actually produced (the ci_babysitter diagnose->report contract)."""
    runner = ScriptedRunner(
        {"diagnose": [_ok(summary="CI is red: flaky test.", confidence="high")]}
    )
    engine, _, registry, _, _ = _engine(runner=runner)
    posts = _register_recorder(registry, "repo.post")
    doc = {
        "workflow": "undeclared",
        "nodes": [
            # NOTE: no `outputs:` declaration on the agent node.
            {"id": "diagnose", "type": "agent", "agent": "analyst"},
            {"id": "report", "type": "action", "action": "repo.post",
             "with": {"body": "$nodes.diagnose.outputs.summary"}},
        ],
        "edges": [
            {"from": "diagnose", "to": "report"},
            {"from": "report", "to": "done"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert posts == [{"body": "CI is red: flaky test."}]


async def test_conditional_routing_picks_true_edge() -> None:
    engine, _, registry, _, _ = _engine()
    left = _register_recorder(registry, "go.left")
    right = _register_recorder(registry, "go.right")
    _register_recorder(registry, "probe", result={"pick": "right"})
    doc = {
        "workflow": "cond",
        "nodes": [
            {"id": "probe", "type": "action", "action": "probe", "edge_mode": "first"},
            {"id": "left", "type": "action", "action": "go.left"},
            {"id": "right", "type": "action", "action": "go.right"},
        ],
        "edges": [
            {"from": "probe", "to": "left", "if": "$nodes.probe.outputs.pick == 'left'"},
            {"from": "probe", "to": "right", "if": "$nodes.probe.outputs.pick == 'right'"},
            {"from": "left", "to": "done"},
            {"from": "right", "to": "done"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert left == [] and right == [{}]


async def test_fan_out_runs_both_branches_and_or_join_coalesces() -> None:
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "split")
    a = _register_recorder(registry, "branch.a")
    b = _register_recorder(registry, "branch.b")
    joined = _register_recorder(registry, "join.act")
    doc = {
        "workflow": "fan",
        "nodes": [
            {"id": "split", "type": "action", "action": "split"},
            {"id": "left", "type": "action", "action": "branch.a"},
            {"id": "right", "type": "action", "action": "branch.b"},
            {"id": "join", "type": "action", "action": "join.act"},
        ],
        "edges": [
            {"from": "split", "to": "left"},
            {"from": "split", "to": "right"},
            {"from": "left", "to": "join"},
            {"from": "right", "to": "join"},
            {"from": "join", "to": "done"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert a == [{}] and b == [{}]
    # OR-join with coalescing: join ran at least once, at most twice
    # (drop happens only if the second fire lands while join is queued/running)
    assert 1 <= len(joined) <= 2
    rows = await store.list_executions(run_id)
    assert [r.node_id for r in rows].count("split") == 1


async def test_or_join_coalesce_drops_simultaneous_fire(caplog: pytest.LogCaptureFixture) -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "split")
    joined: list[dict[str, Any]] = []
    gate: asyncio.Event = asyncio.Event()

    async def slow_join(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        joined.append(args)
        await gate.wait()  # hold the node "running" so the second fire coalesces
        return {}

    registry.register("join.slow", slow_join, idempotent=True)

    async def release_soon() -> None:
        await asyncio.sleep(0.05)
        gate.set()

    doc = {
        "workflow": "coalesce",
        "nodes": [
            {"id": "split", "type": "action", "action": "split"},
            {"id": "join", "type": "action", "action": "join.slow"},
        ],
        "edges": [
            {"from": "split", "to": "join"},
            {"from": "split", "to": "join"},  # two simultaneous fires
            {"from": "join", "to": "done"},
        ],
        "limits": _limits(),
    }
    with caplog.at_level(logging.INFO):
        releaser = asyncio.create_task(release_soon())
        _, handle = await _run(engine, doc)
        await releaser
    assert handle.status == "done"
    assert len(joined) == 1
    assert any(getattr(r, "reason", "") == "coalesced" for r in caplog.records)


async def test_edge_mode_all_vs_first() -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "src")
    hits_a = _register_recorder(registry, "t.a")
    hits_b = _register_recorder(registry, "t.b")
    doc = {
        "workflow": "modes",
        "nodes": [
            {"id": "src", "type": "action", "action": "src", "edge_mode": "first"},
            {"id": "ta", "type": "action", "action": "t.a"},
            {"id": "tb", "type": "action", "action": "t.b"},
        ],
        "edges": [
            {"from": "src", "to": "ta"},          # first true edge wins
            {"from": "src", "to": "tb"},
            {"from": "ta", "to": "done"},
            {"from": "tb", "to": "done"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert hits_a == [{}] and hits_b == []


# ---------------------------------------------------------------------------
#  Cycles, caps, feedback
# ---------------------------------------------------------------------------


async def test_cycle_hits_max_node_executions_cap() -> None:
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "spin")
    doc = {
        "workflow": "loop",
        "nodes": [
            {"id": "a", "type": "action", "action": "spin"},
            {"id": "b", "type": "action", "action": "spin2"},
        ],
        "edges": [
            {"from": "a", "to": "b"},
            {"from": "b", "to": "a"},
            {"from": "a", "to": "done", "if": "false"},
        ],
        "limits": _limits(max_node_executions=7),
    }
    _register_recorder(registry, "spin2")
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_node_executions"
    assert (await store.counts(run_id))["node_executions"] == 7


async def test_max_fires_feedback_edge_exhausts_then_routes_on() -> None:
    engine, _, registry, runner, _ = _engine()
    # validate fails forever; feedback edge capped at 2; then escalate edge
    runner.script["validate"] = [_failed("tests red")] * 10
    escalated = _register_recorder(registry, "esc")
    doc = {
        "workflow": "feedback",
        "nodes": [
            {"id": "implement", "type": "agent", "agent": "imp"},
            {"id": "validate", "type": "agent", "agent": "val", "edge_mode": "first",
             "inputs": {"feedback": "$nodes.validate.outputs"}},
            {"id": "escalate_node", "type": "action", "action": "esc"},
        ],
        "edges": [
            {"from": "implement", "to": "validate"},
            {"from": "validate", "to": "implement", "max_fires": 2,
             "if": "$nodes.validate.status == 'failed'"},
            {"from": "validate", "to": "escalate_node", "if": "$nodes.validate.status != 'ok'"},
            {"from": "escalate_node", "to": "escalated"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    # implement ran 1 + 2 feedback re-entries; validate 3 times
    assert [c[0] for c in runner.calls].count("implement") == 3
    assert [c[0] for c in runner.calls].count("validate") == 3
    assert escalated == [{}]


# ---------------------------------------------------------------------------
#  Failure routing
# ---------------------------------------------------------------------------


async def test_failed_node_edges_still_evaluated() -> None:
    engine, _, registry, runner, _ = _engine()
    runner.script["worker"] = [_failed("nope")]
    handled = _register_recorder(registry, "handle")
    doc = {
        "workflow": "route-fail",
        "nodes": [
            {"id": "worker", "type": "agent", "agent": "w"},
            {"id": "rescue", "type": "action", "action": "handle",
             "with": {"err": "$nodes.worker.error"}},
        ],
        "edges": [
            {"from": "worker", "to": "rescue", "if": "$nodes.worker.status == 'failed'"},
            {"from": "worker", "to": "done", "if": "$nodes.worker.status == 'ok'"},
            {"from": "rescue", "to": "done"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert handled == [{"err": "nope"}]


async def test_unrouted_failed_node_fails_run() -> None:
    engine, _, _, runner, _ = _engine()
    runner.script["worker"] = [_failed("kaput")]
    doc = {
        "workflow": "unrouted",
        "nodes": [{"id": "worker", "type": "agent", "agent": "w"}],
        "edges": [{"from": "worker", "to": "done", "if": "$nodes.worker.status == 'ok'"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "failed"
    assert handle.reason is not None and "kaput" in handle.reason


async def test_ok_node_with_no_firing_edge_stalls_loudly() -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "fine")
    doc = {
        "workflow": "stall",
        "nodes": [{"id": "a", "type": "action", "action": "fine"}],
        "edges": [{"from": "a", "to": "done", "if": "false"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "failed"
    assert handle.reason is not None and "stalled" in handle.reason


async def test_action_error_is_routable_failure() -> None:
    engine, _, registry, _, _ = _engine()

    async def bad(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        raise ActionError("branch exists")

    registry.register("git.branch", bad, idempotent=True)
    rescue = _register_recorder(registry, "rescue")
    doc = {
        "workflow": "action-fail",
        "nodes": [
            {"id": "a", "type": "action", "action": "git.branch"},
            {"id": "r", "type": "action", "action": "rescue"},
        ],
        "edges": [
            {"from": "a", "to": "r", "if": "$nodes.a.status == 'failed'"},
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "r", "to": "escalated"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert rescue == [{}]


# ---------------------------------------------------------------------------
#  Retries + limits
# ---------------------------------------------------------------------------


async def test_retry_with_backoff_uses_clock() -> None:
    engine, _, registry, runner, clock = _engine()
    runner.script["flaky"] = [_failed("t1"), _failed("t2"), _ok(win=True)]
    doc = {
        "workflow": "retry",
        "nodes": [{"id": "flaky", "type": "agent", "agent": "f",
                   "retry": {"max": 2, "backoff_seconds": 30}}],
        "edges": [{"from": "flaky", "to": "done"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert clock.sleeps == [30.0, 30.0]
    assert len(runner.calls) == 3


async def test_llm_cap_counts_retries_and_escalates() -> None:
    engine, _, _, runner, _ = _engine()
    runner.script["chatty"] = [_failed("x")] * 10
    doc = {
        "workflow": "llmcap",
        "nodes": [{"id": "chatty", "type": "agent", "agent": "c", "retry": {"max": 9}}],
        "edges": [{"from": "chatty", "to": "done"}],
        "limits": _limits(max_llm_calls=3),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_llm_calls"
    assert len(runner.calls) == 3  # 4th attempt never reached the runner


async def test_runner_backed_nodes_do_not_consume_llm_budget() -> None:
    engine, _, _, runner, _ = _engine()
    doc = {
        "workflow": "runnerkind",
        "nodes": [{"id": "diff", "type": "agent", "runner": "builtin:diff_capture"}],
        "edges": [{"from": "diff", "to": "done"}],
        "limits": _limits(max_llm_calls=0),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert len(runner.calls) == 1


async def test_max_duration_breach_escalates() -> None:
    engine, _, registry, _, clock = _engine()

    async def tick(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        clock.advance(3600)  # each execution pushes past the 30m budget
        return {}

    registry.register("tick", tick, idempotent=True)
    doc = {
        "workflow": "slow",
        "nodes": [
            {"id": "a", "type": "action", "action": "tick"},
            {"id": "b", "type": "action", "action": "tick"},
        ],
        "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
        "limits": _limits(max_duration="30m"),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_duration"


# ---------------------------------------------------------------------------
#  Timers: park + resume
# ---------------------------------------------------------------------------


def _nap_doc(**limit_overrides: Any) -> dict[str, Any]:
    return {
        "workflow": "napper",
        "nodes": [
            {"id": "work", "type": "action", "action": "work", "edge_mode": "first"},
            {"id": "nap", "type": "timer", "duration": "5m"},
        ],
        "edges": [
            {"from": "work", "to": "done", "if": "$nodes.work.outputs.finished"},
            {"from": "work", "to": "nap"},
            {"from": "nap", "to": "work"},
        ],
        "limits": _limits(**limit_overrides),
    }


async def test_timer_parks_run_with_wake_at() -> None:
    engine, store, registry, _, clock = _engine()
    _register_recorder(registry, "work", result={"finished": False})
    doc = load_workflow_doc(_nap_doc())
    run_id = await engine.start_run(doc, {})
    handle = await engine.execute(run_id)
    assert handle.status == "parked"
    assert handle.wake_at == clock.now() + timedelta(minutes=5)
    run = await store.get_run(run_id)
    assert run is not None and run.status == "parked"


async def test_resume_before_due_reparks_and_force_fires() -> None:
    engine, _, registry, _, clock = _engine()
    work_calls = _register_recorder(registry, "work", result={"finished": False})
    run_id = await engine.start_run(load_workflow_doc(_nap_doc()), {})
    await engine.execute(run_id)
    assert len(work_calls) == 1

    # not due: reparks without running anything
    handle = await engine.resume(run_id)
    assert handle.status == "parked"
    assert len(work_calls) == 1

    # force: timer fires now
    handle = await engine.resume(run_id, force=True)
    assert handle.status == "parked"  # napped again after another work pass
    assert len(work_calls) == 2

    # naturally due after advancing the clock; work finishes the run
    registry_result_finish = True
    del registry_result_finish
    clock.advance(600)
    # swap the action result by re-registering is not allowed; instead let
    # the scripted result flip via call count:
    handle = await engine.resume(run_id)
    assert len(work_calls) == 3


async def test_park_resume_cycle_until_done() -> None:
    engine, store, registry, _, clock = _engine()
    calls: list[dict[str, Any]] = []

    async def work(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(args)
        return {"finished": len(calls) >= 3}

    registry.register("work", work, idempotent=True)
    run_id = await engine.start_run(load_workflow_doc(_nap_doc()), {})
    handle = await engine.execute(run_id)
    while handle.status == "parked":
        clock.advance(301)
        handle = await engine.resume(run_id)
    assert handle.status == "done"
    assert len(calls) == 3
    run = await store.get_run(run_id)
    assert run is not None and run.status == "done" and run.wake_at is None


async def test_resume_terminal_run_refused() -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "work", result={"finished": True})
    run_id = await engine.start_run(load_workflow_doc(_nap_doc()), {})
    handle = await engine.execute(run_id)
    assert handle.status == "done"
    with pytest.raises(WorkflowEngineError, match="terminal"):
        await engine.resume(run_id)


async def test_resume_past_deadline_escalates() -> None:
    engine, _, registry, _, clock = _engine()
    _register_recorder(registry, "work", result={"finished": False})
    run_id = await engine.start_run(load_workflow_doc(_nap_doc(max_duration="10m")), {})
    handle = await engine.execute(run_id)
    assert handle.status == "parked"
    clock.advance(3600)
    handle = await engine.resume(run_id)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_duration"


async def test_required_trigger_inputs_enforced() -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "work", result={"finished": True})
    doc_dict = _nap_doc()
    doc_dict["trigger"] = {"type": "manual", "inputs": {"mr_id": "!required", "note": "hi"}}
    doc = load_workflow_doc(doc_dict)
    with pytest.raises(WorkflowEngineError, match="mr_id"):
        await engine.start_run(doc, {})
    run_id = await engine.start_run(doc, {"mr_id": "42"})
    store_run = await (engine._store.get_run(run_id))  # noqa: SLF001
    assert store_run is not None
    assert store_run.trigger == {"mr_id": "42", "note": "hi"}


async def test_log_events_carry_run_id(caplog: pytest.LogCaptureFixture) -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "work", result={"finished": True})
    with caplog.at_level(logging.INFO):
        run_id, handle = await _run(engine, _nap_doc())
    assert handle.status == "done"
    events = [
        r for r in caplog.records
        if getattr(r, "event", "") in ("workflow.start", "workflow.complete")
    ]
    assert events and all(getattr(r, "run_id", None) == run_id for r in events)


async def test_resume_run_with_zero_executions_starts_from_top() -> None:
    """Crash window zero: the driver died between start_run and the
    first begin_execution. Resume must behave like execute — previously
    it no-opd and the run hung 'running' forever."""
    engine, store, registry, _, _ = _engine()
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(
        {
            "workflow": "fresh_crash",
            "nodes": [{"id": "one", "type": "action", "action": "x.a"}],
            "edges": [{"from": "one", "to": "done"}],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    # no execute() — simulate the crash, then a resume path (reaper/web restart)
    handle = await engine.resume(run_id)
    assert handle.status == "done"
    assert calls == [{}]
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("one", "ok")]


async def test_node_model_overrides_agent_spec() -> None:
    """nodes[].model overrides the resolved agent's model for that node
    only; drivers read spec.model, so capturing the spec proves the
    override reached the runner seam."""
    from d3bs.core.agent_loader import AgentSpec

    captured: list[Any] = []

    class CapturingRunner(ScriptedRunner):
        async def __call__(
            self, stage: Any, spec: Any, inputs: dict[str, Any], sandbox: Any
        ) -> StageResult:
            captured.append(spec)
            return await super().__call__(stage, spec, inputs, sandbox)

    engine, *_ = _engine(
        runner=CapturingRunner(),
        agent_resolver=lambda name, params: AgentSpec(
            name=name, description="d", prompt="p", model="agent_default"
        ),
    )
    doc = {
        "workflow": "modeled",
        "nodes": [
            {"id": "one", "type": "agent", "agent": "echoer", "model": "special-model"},
            {"id": "two", "type": "agent", "agent": "echoer"},
        ],
        "edges": [{"from": "one", "to": "two"}, {"from": "two", "to": "done"}],
        "limits": _limits(),
    }
    await _run(engine, doc)
    assert [s.model for s in captured] == ["special-model", "agent_default"]
