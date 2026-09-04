"""Engine traversal, limits, retries, timers, park/resume."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from d3bs.core.config import _ENV_PATTERN, DevflowConfig, LLMConfig
from d3bs.core.pipeline import StageResult
from d3bs.core.workflow.actions import ActionContext, ActionError, ActionRegistry, Idempotency
from d3bs.core.workflow.engine import (
    _BIND_REF_RE,
    Clock,
    RunBusyError,
    RunHandle,
    SecretResolutionError,
    SecretResolver,
    StaleOwnerError,
    WorkflowEngine,
    WorkflowEngineError,
)
from d3bs.core.workflow.scheduler import WakeScheduler
from d3bs.core.workflow.schema import SECRET_REF, load_workflow_doc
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
    secret_resolver: SecretResolver | None = None,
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
        secret_resolver=secret_resolver,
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


# ---------------------------------------------------------------------------
#  M1: condition errors (sandbox refusal / timeout) escalate edge
#  evaluation loudly — never a silent `False` routing decision.
# ---------------------------------------------------------------------------


async def test_condition_sandbox_refusal_fails_run_not_silently_false() -> None:
    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "probe")
    doc = {
        "workflow": "cond-refusal",
        "nodes": [{"id": "probe", "type": "action", "action": "probe"}],
        "edges": [
            # a condition the sandbox refuses at evaluation time (not
            # compile time): oversized `*`, M1.
            {"from": "probe", "to": "done", "if": "('a' * 10**10) == 'x'"},
        ],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "failed"
    assert handle.reason is not None
    assert handle.reason.startswith("condition_error:probe->done[0]")


async def test_condition_timeout_fails_run_not_silently_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time as time_mod

    import d3bs.core.workflow.engine as engine_mod

    # Kept deliberately short: `asyncio.wait_for` only detaches the
    # AWAIT from the underlying `asyncio.to_thread` job on timeout — it
    # cannot stop the real OS thread mid-`time.sleep` (Python threads
    # aren't forcibly cancellable). That thread keeps running in the
    # background past this test's `await`, so it must finish (and this
    # test must wait for it) before the test function returns; otherwise
    # it can still be running when a LATER test's pytest capture closes,
    # and any attempt to touch stdout/stderr from it then raises
    # "ValueError: I/O operation on closed file" — seen once in CI from
    # an earlier version of this test that used a much longer sleep and
    # never waited it out.
    _SLEEP = 0.05
    _TIMEOUT = 0.01
    assert _TIMEOUT < _SLEEP  # the test is meaningless otherwise

    def _slow_eval(expr: str, *, trigger: Any, nodes: Any, run: Any) -> bool:
        time_mod.sleep(_SLEEP)
        return True

    monkeypatch.setattr(engine_mod, "evaluate_condition", _slow_eval)
    monkeypatch.setattr(engine_mod, "_CONDITION_TIMEOUT_SECONDS", _TIMEOUT)

    engine, _, registry, _, _ = _engine()
    _register_recorder(registry, "probe")
    doc = {
        "workflow": "cond-timeout",
        "nodes": [{"id": "probe", "type": "action", "action": "probe"}],
        "edges": [{"from": "probe", "to": "done", "if": "true"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "failed"
    assert handle.reason is not None
    assert handle.reason.startswith("condition_error:probe->done[0]")
    assert "exceeded" in handle.reason
    # Drain the orphaned worker thread (see comment above) before this
    # test — and its monkeypatches — go out of scope.
    await asyncio.sleep(_SLEEP * 3)


# ---------------------------------------------------------------------------
#  M1 regression: a node's own condition evaluation must not create a
#  window where a cycle's next lap silently coalesces away instead of
#  running. See _fire_edges' docstring (two-pass: resolve every
#  condition before scheduling any successor) for the mechanism.
# ---------------------------------------------------------------------------


async def test_condition_await_does_not_let_a_cycle_coalesce_away(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pins the ordering directly: an edge evaluator seam that yields
    control mid-evaluation (a real ``asyncio.sleep`` inside the worker
    thread's synchronous call, forcing a genuine thread hop) used to let
    the OTHER branch of this two-node cycle (``a -> b -> a``) race ahead,
    complete, and fire ``b -> a`` while ``a``'s own `_fire_edges` call —
    evaluating its unrelated ``a -> done`` condition — had not returned
    yet. That found ``a`` still `active` and coalesced the re-entry away,
    silently stalling the cycle after 2 executions instead of escalating
    at the configured cap of 7 (`failed: stalled: nothing to run` instead
    of `escalated: limit_breached:max_node_executions`) — this is the
    exact CI flake on `test_cycle_hits_max_node_executions_cap`,
    reproduced deterministically here via the seam instead of relying on
    real system load."""
    import time as time_mod

    import d3bs.core.workflow.engine as engine_mod

    _SLEEP = 0.02

    def _yielding_eval(expr: str, *, trigger: Any, nodes: Any, run: Any) -> bool:
        time_mod.sleep(_SLEEP)  # force a real thread hop, every call
        return False  # a -> done never fires; only a -> b / b -> a cycle

    monkeypatch.setattr(engine_mod, "evaluate_condition", _yielding_eval)

    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "spin")
    _register_recorder(registry, "spin2")
    doc = {
        "workflow": "loop-seam",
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
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_node_executions"
    assert (await store.counts(run_id))["node_executions"] == 7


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


async def test_retry_attempts_count_toward_max_node_executions() -> None:
    """M2: a hot-retrying node's later attempts pay into
    max_node_executions too, not just max_llm_calls — otherwise
    `retry.max=9` could keep re-invoking a node well past the run's own
    execution budget within ONE `_execute_with_retry` call."""
    engine, _, _, runner, _ = _engine()
    runner.script["chatty"] = [_failed("x")] * 10
    doc = {
        "workflow": "execcap",
        "nodes": [{"id": "chatty", "type": "agent", "agent": "c", "retry": {"max": 9}}],
        "edges": [{"from": "chatty", "to": "done"}],
        # max_llm_calls generously high so max_node_executions trips first.
        "limits": _limits(max_node_executions=3, max_llm_calls=100),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_node_executions"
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


# ---------------------------------------------------------------------------
#  M13 / decision #8: idempotency classes govern in-execution retry,
#  timeout, and crash-resume.
# ---------------------------------------------------------------------------


async def test_retry_safe_action_retries_after_issue() -> None:
    """RETRY_SAFE keeps today's behaviour: retried regardless of whether
    the failure happened before or after the action was issued."""
    engine, _, registry, _, _ = _engine()
    calls: list[int] = []

    async def flaky(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(1)
        if len(calls) < 3:
            raise ActionError(f"boom {len(calls)}")
        return {"ok": True}

    registry.register("check.flaky", flaky, idempotency=Idempotency.RETRY_SAFE)
    doc = {
        "workflow": "retry-safe",
        "nodes": [{"id": "a", "type": "action", "action": "check.flaky",
                   "retry": {"max": 5}}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert len(calls) == 3


async def test_replay_safe_action_does_not_retry_after_issue() -> None:
    """M13: once the journal `pending` row is written (the action was
    issued), a REPLAY_SAFE action must NOT be blindly retried within the
    same execution — only a fresh crash-resume attempt (which its
    external key protects) may re-run it."""
    engine, store, registry, _, _ = _engine()
    calls: list[int] = []

    async def flaky(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(1)
        raise ActionError("always fails after issue")

    registry.register("mr.replay", flaky, idempotency=Idempotency.REPLAY_SAFE)
    doc = {
        "workflow": "replay-safe-no-retry",
        "nodes": [{"id": "a", "type": "action", "action": "mr.replay",
                   "retry": {"max": 5}}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "escalated", "if": "$nodes.a.status == 'failed'"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert len(calls) == 1  # no retry once issued
    journal = await store.journal_get(run_id, "a:1")
    assert journal is not None and journal.status == "failed"


async def test_never_rerun_action_does_not_retry_after_issue() -> None:
    engine, store, registry, _, _ = _engine()
    calls: list[int] = []

    async def flaky(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(1)
        raise ActionError("always fails after issue")

    registry.register("comment.never", flaky, idempotency=Idempotency.NEVER_RERUN)
    doc = {
        "workflow": "never-rerun-no-retry",
        "nodes": [{"id": "a", "type": "action", "action": "comment.never",
                   "retry": {"max": 5}}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "escalated", "if": "$nodes.a.status == 'failed'"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert len(calls) == 1
    journal = await store.journal_get(run_id, "a:1")
    assert journal is not None and journal.status == "failed"


async def test_replay_safe_action_pre_issue_failure_still_retries() -> None:
    """A pre-issue failure — secret resolution fails before
    `journal_begin` ever runs, so nothing was issued yet — is NOT gated
    by M13's no-retry-after-issue rule: the ordinary retry loop still
    applies. The schema itself rejects `retry.max>0` on a NEVER_RERUN
    node (`_check_retry_vs_idempotency`), so REPLAY_SAFE is the
    interesting class to prove this for — it's the one whose POST-issue
    retries are restricted."""
    calls: list[int] = []

    async def resolver(kind: str, key: str) -> str:
        calls.append(1)
        if len(calls) < 2:
            raise SecretResolutionError("credential not ready yet")
        return "resolved-value"

    engine, _, registry, _, _ = _engine(secret_resolver=resolver)

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {"ok": True}

    registry.register("mr.replay_preissue", act, idempotency=Idempotency.REPLAY_SAFE)
    doc = {
        "workflow": "replay-safe-pre-issue-retry",
        "nodes": [{"id": "a", "type": "action", "action": "mr.replay_preissue",
                   "with": {"t": "${secret:X}"}, "retry": {"max": 2}}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert len(calls) == 2  # attempt 1's resolution failed pre-issue; retried


async def test_replay_safe_action_timeout_after_issue_escalates() -> None:
    """M13: a timeout that fires AFTER the action was issued must not be
    treated as an ordinary retryable failure for a REPLAY_SAFE action —
    the engine cannot tell whether the side effect landed, so it
    escalates instead of silently re-running (or letting `retry.max`
    re-invoke) something that might have already happened."""
    engine, store, registry, _, _ = _engine()

    async def hang(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(10)
        return {}  # pragma: no cover — never reached

    registry.register("mr.hang", hang, idempotency=Idempotency.REPLAY_SAFE)
    doc = {
        "workflow": "replay-safe-timeout",
        "nodes": [{"id": "a", "type": "action", "action": "mr.hang",
                   "timeout_seconds": 0.01, "retry": {"max": 3}}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "escalated", "if": "$nodes.a.status == 'escalated'"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    # A routed edge into a terminal sentinel always nulls `handle.reason`
    # (see `_fire_edges`'s `rs.set_terminal(target, None)`) — the node's
    # OWN error is on its execution row instead.
    execs = await store.list_executions(run_id)
    node_a = next(e for e in execs if e.node_id == "a")
    assert node_a.status == "escalated"
    assert node_a.error is not None
    assert "timeout:unknown_side_effect_state" in node_a.error
    journal = await store.journal_get(run_id, "a:1")
    assert journal is not None and journal.status == "failed"  # not left pending


async def test_retry_safe_action_timeout_retries_as_today() -> None:
    engine, _, registry, _, _ = _engine()
    calls: list[int] = []

    async def slow_then_fast(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(10)
        return {"ok": True}

    registry.register("check.slow", slow_then_fast, idempotency=Idempotency.RETRY_SAFE)
    doc = {
        "workflow": "retry-safe-timeout",
        "nodes": [{"id": "a", "type": "action", "action": "check.slow",
                   "timeout_seconds": 0.01, "retry": {"max": 2}}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }
    _, handle = await _run(engine, doc)
    assert handle.status == "done"
    assert len(calls) == 2


async def test_never_rerun_action_timeout_after_issue_journal_marked_failed() -> None:
    """A `wait_for`-driven timeout reaching `_execute_action` (here, on
    a NEVER_RERUN action) must mark the journal row it began `failed`
    rather than leaving it `pending` forever — a `pending` row with no
    live driver is exactly the state crash-resume exists to clean up,
    and this node has already resolved (`escalated`), so nothing else
    would ever revisit it."""
    engine, store, registry, _, _ = _engine()

    async def hang(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(10)
        return {}  # pragma: no cover

    registry.register("hang.action", hang, idempotency=Idempotency.NEVER_RERUN)
    doc = {
        "workflow": "cancelled-journal",
        "nodes": [{"id": "a", "type": "action", "action": "hang.action",
                   "timeout_seconds": 0.01}],
        "edges": [
            {"from": "a", "to": "done", "if": "$nodes.a.status == 'ok'"},
            {"from": "a", "to": "escalated", "if": "$nodes.a.status == 'escalated'"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    journal = await store.journal_get(run_id, "a:1")
    assert journal is not None and journal.status == "failed"


async def test_never_rerun_pending_journal_escalates_on_resume() -> None:
    """M13 crash-resume matrix: a `pending` journal row for a
    NEVER_RERUN action must escalate rather than be re-run — simulated
    here by cancelling the drive mid-action (same technique as
    `test_edge_fires_survive_a_crash_before_any_park_or_finalize`)."""
    store = WorkflowStore(":memory:")
    registry = ActionRegistry()
    gate = asyncio.Event()
    started = asyncio.Event()

    async def never(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("post.never", never, idempotency=Idempotency.NEVER_RERUN)
    doc = load_workflow_doc(
        {
            "workflow": "never-rerun-crash",
            "nodes": [{"id": "a", "type": "action", "action": "post.never"}],
            "edges": [{"from": "a", "to": "done"}],
            "limits": _limits(),
        }
    )
    engine1, *_ = _engine(store=store, registry=registry)
    run_id = await engine1.start_run(doc, {})
    drive_task = asyncio.create_task(engine1.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)
    drive_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drive_task
    gate.set()

    engine2, *_ = _engine(store=store, registry=registry)
    handle = await engine2.resume(run_id)
    assert handle.status == "escalated"
    assert handle.reason is not None and "non-idempotent" in handle.reason
    assert "never_rerun" in handle.reason


async def test_replay_safe_pending_journal_reruns_on_resume() -> None:
    """Same crash shape as above, but REPLAY_SAFE: the resumed run must
    re-execute the interrupted action rather than escalate."""
    store = WorkflowStore(":memory:")
    registry = ActionRegistry()
    gate = asyncio.Event()
    started = asyncio.Event()
    calls: list[int] = []

    async def replay(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        calls.append(1)
        if len(calls) == 1:
            started.set()
            await gate.wait()
        return {}

    registry.register("mr.replay_resume", replay, idempotency=Idempotency.REPLAY_SAFE)
    doc = load_workflow_doc(
        {
            "workflow": "replay-safe-crash",
            "nodes": [{"id": "a", "type": "action", "action": "mr.replay_resume"}],
            "edges": [{"from": "a", "to": "done"}],
            "limits": _limits(),
        }
    )
    engine1, *_ = _engine(store=store, registry=registry)
    run_id = await engine1.start_run(doc, {})
    drive_task = asyncio.create_task(engine1.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)
    drive_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drive_task
    gate.set()

    engine2, *_ = _engine(store=store, registry=registry)
    handle = await engine2.resume(run_id)
    assert handle.status == "done"
    assert len(calls) == 2  # interrupted attempt + the resumed re-run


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


# ---------------------------------------------------------------------------
#  Human/approval nodes: park + decision routing + timeout (PR 5.1)
# ---------------------------------------------------------------------------


def _gate_doc(**human_overrides: Any) -> dict[str, Any]:
    # edge_mode "first": switch semantics over the decision — otherwise
    # the unconditional catch-all edge (below) would fire ALONGSIDE
    # whichever decision-specific edge matched under the "all" default,
    # racing a non-terminal sibling against an immediate terminal winner.
    node: dict[str, Any] = {
        "id": "gate", "type": "human", "prompt": "Ship $trigger.change?", "edge_mode": "first",
        "outputs": ["decision"],
    }
    node.update(human_overrides)
    return {
        "workflow": "approval",
        "nodes": [
            node,
            {"id": "ship", "type": "action", "action": "ship.it"},
            {"id": "notify", "type": "action", "action": "notify.reject"},
        ],
        "edges": [
            {"from": "gate", "to": "ship", "if": "$nodes.gate.outputs.decision == 'approve'"},
            {"from": "gate", "to": "notify", "if": "$nodes.gate.outputs.decision == 'reject'"},
            {"from": "gate", "to": "failed"},
            {"from": "ship", "to": "done"},
            {"from": "notify", "to": "done"},
        ],
        "limits": _limits(),
    }


async def test_human_node_parks_with_wake_at_none_when_no_timeout() -> None:
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "ship.it")
    _register_recorder(registry, "notify.reject")
    run_id = await engine.start_run(load_workflow_doc(_gate_doc()), {"change": "c1"})
    handle = await engine.execute(run_id)
    assert handle.status == "parked"
    assert handle.wake_at is None
    run = await store.get_run(run_id)
    assert run is not None and run.status == "parked" and run.wake_at is None
    waiting = await store.waiting_inputs(run_id)
    assert len(waiting) == 1
    assert waiting[0].node_id == "gate"
    assert waiting[0].outputs == {"prompt": "Ship c1?", "choices": ["approve", "reject"]}


@pytest.mark.parametrize("decision,expected_node", [("approve", "ship"), ("reject", "notify")])
async def test_human_node_decision_routes_the_matching_edge(
    decision: str, expected_node: str
) -> None:
    engine, store, registry, _, _ = _engine()
    ship_calls = _register_recorder(registry, "ship.it")
    notify_calls = _register_recorder(registry, "notify.reject")
    run_id = await engine.start_run(load_workflow_doc(_gate_doc()), {"change": "c1"})
    await engine.execute(run_id)

    updated = await store.submit_node_input(
        run_id, "gate", {"decision": decision, "comment": "looks good", "submitted_by": "alice"}
    )
    assert updated is not None
    assert updated.outputs["decision"] == decision

    handle = await engine.resume(run_id)
    assert handle.status == "done"
    if expected_node == "ship":
        assert len(ship_calls) == 1 and notify_calls == []
    else:
        assert len(notify_calls) == 1 and ship_calls == []
    channels = await store.channels(run_id)
    assert channels["gate"].status == "ok"
    assert channels["gate"].outputs["decision"] == decision
    assert channels["gate"].outputs["comment"] == "looks good"
    assert channels["gate"].outputs["submitted_by"] == "alice"
    assert channels["gate"].outputs["prompt"] == "Ship c1?"


async def test_human_node_timeout_fires_via_list_due_and_wake_scheduler() -> None:
    engine, store, registry, _, clock = _engine()
    _register_recorder(registry, "ship.it")
    notify_calls = _register_recorder(registry, "notify.reject")
    doc = load_workflow_doc(_gate_doc(timeout="30m"))
    run_id = await engine.start_run(doc, {"change": "c1"})
    handle = await engine.execute(run_id)
    assert handle.status == "parked"
    assert handle.wake_at == clock.now() + timedelta(minutes=30)

    # not yet due: nothing scheduled
    assert await store.list_due(now=clock.now()) == []
    clock.advance(1801)
    due = await store.list_due(now=clock.now())
    assert [r.run_id for r in due] == [run_id]

    scheduler = WakeScheduler(store=store, engine=engine)
    resumed = await scheduler.tick()
    assert resumed == 1
    run = await store.get_run(run_id)
    # only the unconditional catch-all edge ("gate" -> failed) matches a
    # 'timeout' decision — the doc's approve/reject conditions do not.
    assert run is not None and run.status == "failed"
    channels = await store.channels(run_id)
    assert channels["gate"].outputs["decision"] == "timeout"
    assert channels["gate"].outputs["timed_out"] is True
    assert notify_calls == []


async def test_human_node_resume_force_never_fabricates_a_decision() -> None:
    """Unlike a timer (whose `force=True` treats it as due immediately,
    see `test_resume_before_due_reparks_and_force_fires`), `force` on a
    human node must never accelerate its `timeout:` — only genuinely
    elapsed time may complete it, with or without `force`."""
    engine, store, registry, _, clock = _engine()
    _register_recorder(registry, "ship.it")
    _register_recorder(registry, "notify.reject")
    doc = load_workflow_doc(_gate_doc(timeout="30m"))
    run_id = await engine.start_run(doc, {"change": "c1"})
    await engine.execute(run_id)

    # not yet due: force=True must NOT invent a decision.
    handle = await engine.resume(run_id, force=True)
    assert handle.status == "parked"
    waiting = await store.waiting_inputs(run_id)
    assert len(waiting) == 1 and "decision" not in waiting[0].outputs

    # once genuinely due, resume() completes it with a timeout decision
    # regardless of force — the timeout elapsing, not force, decides.
    clock.advance(1801)
    handle = await engine.resume(run_id, force=True)
    assert handle.status == "failed"  # only the catch-all edge matches
    channels = await store.channels(run_id)
    assert channels["gate"].outputs["decision"] == "timeout"


async def test_submit_node_input_refused_when_run_not_parked() -> None:
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "ship.it")
    _register_recorder(registry, "notify.reject")
    run_id = await engine.start_run(load_workflow_doc(_gate_doc()), {"change": "c1"})
    # Never executed: the run is still 'running', not 'parked'.
    result = await store.submit_node_input(run_id, "gate", {"decision": "approve"})
    assert result is None

    await engine.execute(run_id)
    ok = await store.submit_node_input(run_id, "gate", {"decision": "approve"})
    assert ok is not None
    # Already decided: a second submission is refused.
    again = await store.submit_node_input(run_id, "gate", {"decision": "reject"})
    assert again is None


async def test_cancel_while_waiting_on_human_node() -> None:
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "ship.it")
    _register_recorder(registry, "notify.reject")
    run_id = await engine.start_run(load_workflow_doc(_gate_doc()), {"change": "c1"})
    handle = await engine.execute(run_id)
    assert handle.status == "parked"

    new_status = await store.request_cancel(run_id, reason="cancelled:test")
    assert new_status == "cancelled"  # parked, no driver -> immediate
    run = await store.get_run(run_id)
    assert run is not None and run.status == "cancelled"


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
    store_run = await (engine._store.get_run(run_id))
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


# ---------------------------------------------------------------------------
#  H7: cancelling the drive must stop in-flight node tasks too
# ---------------------------------------------------------------------------


async def test_cancel_drive_stops_the_graph_not_just_the_driver() -> None:
    """An external CancelledError on the drive (hosted lease loss, `d3bs
    web` shutdown) must stop every in-flight node task, not just unwind
    the awaiting driver — otherwise a node that finishes after the
    "cancelled" driver was reaped keeps firing edges and spawning
    successors with no parent watching, silently continuing the graph."""
    engine, store, registry, _, _ = _engine()
    gate = asyncio.Event()
    started = asyncio.Event()

    async def slow(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("slow", slow, idempotent=True)
    next_calls = _register_recorder(registry, "next.act")
    doc = load_workflow_doc(
        {
            "workflow": "cancel",
            "nodes": [
                {"id": "slow", "type": "action", "action": "slow"},
                {"id": "next", "type": "action", "action": "next.act"},
            ],
            "edges": [{"from": "slow", "to": "next"}, {"from": "next", "to": "done"}],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    drive_task = asyncio.create_task(engine.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)
    drive_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drive_task
    # Release the slow action AFTER the driver was cancelled. If H7 were
    # unfixed, "slow"'s task would keep running independently and its
    # completion would fire the edge to "next" with no parent driver.
    gate.set()
    await asyncio.sleep(0.05)
    assert next_calls == []
    run = await store.get_run(run_id)
    assert run is not None and run.status == "running"  # never finalized


# ---------------------------------------------------------------------------
#  PR 2.3: run cancel/stop
# ---------------------------------------------------------------------------


class _FakeSandbox:
    def __init__(self) -> None:
        self.destroyed = False

    async def destroy(self) -> None:
        self.destroyed = True


async def test_cancel_requested_stops_graph_and_writes_terminal_cancelled() -> None:
    """Unlike the H7 test just above (an external cancellation with NO
    cancel request on file, which leaves the row 'running' so it stays
    resumable elsewhere), a driver whose outer task is cancelled AFTER a
    cancel request was durably recorded must: stop the in-flight node,
    never schedule its successor, fail the journal row the cancelled
    action left `pending` (reason `cancelled`), destroy the live
    workspace, and write terminal status `cancelled` — and the outer
    `execute()` coroutine returns that RunHandle normally rather than
    propagating the cancellation (it was requested, not accidental)."""
    engine, store, registry, _, _ = _engine()
    sandbox = _FakeSandbox()

    async def ws_setup(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        ctx.state["workspace_handle"] = sandbox
        return {}

    registry.register("ws.setup", ws_setup, idempotent=True)
    gate = asyncio.Event()
    started = asyncio.Event()

    async def slow(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("slow", slow, idempotent=True)
    next_calls = _register_recorder(registry, "next.act")
    doc = load_workflow_doc(
        {
            "workflow": "cancel-request",
            "nodes": [
                {"id": "setup", "type": "action", "action": "ws.setup"},
                {"id": "slow", "type": "action", "action": "slow"},
                {"id": "next", "type": "action", "action": "next.act"},
            ],
            "edges": [
                {"from": "setup", "to": "slow"},
                {"from": "slow", "to": "next"},
                {"from": "next", "to": "done"},
            ],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    drive_task = asyncio.create_task(engine.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)

    new_status = await store.request_cancel(run_id, reason="cancelled:test")
    assert new_status == "running"  # a driver is holding it; flag only

    drive_task.cancel()
    # The engine sees the flag and swallows its own cancellation —
    # execute() returns a RunHandle normally instead of raising.
    handle = await asyncio.wait_for(drive_task, timeout=5)
    assert handle.status == "cancelled"
    assert handle.reason == "cancelled:driver"

    gate.set()  # release the (now-cancelled) hung action's closure; harmless
    await asyncio.sleep(0.05)
    assert next_calls == []  # no successor ever ran

    run = await store.get_run(run_id)
    assert run is not None
    assert run.status == "cancelled"
    assert run.status_reason == "cancelled:driver"

    # 'setup' ran seq 1, 'slow' seq 2 — its journal row was left
    # `pending` by the cancellation and must now read `failed`.
    journal = await store.journal_get(run_id, "slow:2")
    assert journal is not None
    assert journal.status == "failed"
    assert journal.result == {"error": "cancelled"}

    assert sandbox.destroyed is True


async def test_resume_refuses_when_cancel_already_requested() -> None:
    """A cancel request can land on a 'running' row with no driver
    around to notice at the time (crash, or a driver that never reaches
    a checkpoint before exiting some other way). `resume()` must check
    the flag BEFORE doing any replay/scheduling work — a parked-then-
    cancelled run must not resume."""
    engine, store, registry, _, _ = _engine()
    d_calls = _register_recorder(registry, "act.d")
    doc = load_workflow_doc(
        {
            "workflow": "cancel-resume",
            "nodes": [{"id": "d", "type": "action", "action": "act.d"}],
            "edges": [{"from": "d", "to": "done"}],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    new_status = await store.request_cancel(run_id, reason="cancelled:test")
    assert new_status == "running"

    handle = await engine.resume(run_id)
    assert handle.status == "cancelled"
    assert handle.reason == "cancelled:driver"
    assert d_calls == []  # never scheduled

    run = await store.get_run(run_id)
    assert run is not None and run.status == "cancelled"


# ---------------------------------------------------------------------------
#  H8: crash-resume must always replay unfired edges
# ---------------------------------------------------------------------------


async def test_resume_replays_edges_when_sibling_in_flight() -> None:
    """H8: A -> {B, C}; B completed but its edge to D never fired
    (crash between complete_execution and scheduling D); C is still
    `started` (in the frontier). The old code skipped
    _replay_unfired_edges whenever the frontier loop scheduled
    anything — here it reschedules C, so D was silently dropped and the
    run ended `done` without ever running D."""
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "act.c")
    d_calls = _register_recorder(registry, "act.d")
    e_calls = _register_recorder(registry, "act.e")
    doc = load_workflow_doc(
        {
            "workflow": "h8-sibling",
            "nodes": [
                {"id": "a", "type": "action", "action": "act.a"},
                {"id": "b", "type": "action", "action": "act.b"},
                {"id": "c", "type": "action", "action": "act.c"},
                {"id": "d", "type": "action", "action": "act.d"},
                {"id": "e", "type": "action", "action": "act.e"},
            ],
            "edges": [
                {"from": "a", "to": "b"},
                {"from": "a", "to": "c"},
                {"from": "b", "to": "d"},
                {"from": "c", "to": "e"},
                {"from": "d", "to": "done"},
                {"from": "e", "to": "done"},
            ],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    # Craft the crash snapshot directly: A and B completed (B's edge to D
    # never fired — the crash window this finding is about), C left
    # `started` in the frontier.
    seq_a = await store.begin_execution(run_id=run_id, node_id="a", node_kind="action", epoch=0)
    await store.complete_execution(run_id, seq_a, status="ok", outputs={}, epoch=0)
    seq_b = await store.begin_execution(run_id=run_id, node_id="b", node_kind="action", epoch=0)
    await store.complete_execution(run_id, seq_b, status="ok", outputs={}, epoch=0)
    await store.begin_execution(run_id=run_id, node_id="c", node_kind="action", epoch=0)

    handle = await engine.resume(run_id)
    assert handle.status == "done"
    assert d_calls == [{}]
    assert e_calls == [{}]


async def test_resume_replays_edges_with_open_timer_elsewhere() -> None:
    """H8 (open-timer variant): same shape, but instead of C being a
    crashed in-flight action it is a timer not yet due. The old guard
    (`not scheduled_any and rs.open_timers == 0`) skipped replay
    entirely whenever ANY open timer existed anywhere in the graph, so
    D was dropped forever even though nothing about D's own branch was
    parked."""
    engine, store, registry, _, clock = _engine()
    d_calls = _register_recorder(registry, "act.d")
    doc = load_workflow_doc(
        {
            "workflow": "h8-timer",
            "nodes": [
                {"id": "a", "type": "action", "action": "act.a"},
                {"id": "b", "type": "action", "action": "act.b"},
                {"id": "t", "type": "timer", "duration": "1h"},
                {"id": "d", "type": "action", "action": "act.d"},
            ],
            "edges": [
                {"from": "a", "to": "b"},
                {"from": "a", "to": "t"},
                {"from": "b", "to": "d"},
                {"from": "d", "to": "done"},
                {"from": "t", "to": "done"},
            ],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    seq_a = await store.begin_execution(run_id=run_id, node_id="a", node_kind="action", epoch=0)
    await store.complete_execution(run_id, seq_a, status="ok", outputs={}, epoch=0)
    seq_b = await store.begin_execution(run_id=run_id, node_id="b", node_kind="action", epoch=0)
    await store.complete_execution(run_id, seq_b, status="ok", outputs={}, epoch=0)
    # 't' still open, far from due — resume() must not treat that as a
    # reason to skip replaying b's unfired edge to d.
    await store.begin_execution(
        run_id=run_id, node_id="t", node_kind="timer",
        wake_at=clock.now() + timedelta(hours=1), epoch=0,
    )

    handle = await engine.resume(run_id)
    # d->done reaches a terminal sentinel once replay lets d run, which
    # takes priority over the still-open (undue) timer — the real proof
    # here is that d ran at all: under the old guard, the open timer
    # alone was enough to skip _replay_unfired_edges entirely and d
    # would never have been scheduled.
    assert d_calls == [{}]
    assert handle.status == "done"


# ---------------------------------------------------------------------------
#  M10/2.2: edge fires (max_fires cycle cap) must be durable per-completion
# ---------------------------------------------------------------------------


async def test_edge_fires_survive_a_crash_before_any_park_or_finalize() -> None:
    """Before this fix, edge_fires synced to the store only at
    park/finalize — a crash mid-drive (neither reached) lost every fire
    recorded since the last one, resetting a feedback edge's max_fires
    cap to zero on resume. Now every node completion inserts fire ROWS
    (2.2) in the SAME call — trivially durable, since there is no
    separate map to lose."""
    store = WorkflowStore(":memory:")
    registry = ActionRegistry()
    gate = asyncio.Event()
    started = asyncio.Event()

    async def a(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    async def b(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        started.set()
        await gate.wait()
        return {}

    registry.register("loop.a", a, idempotent=True)
    registry.register("loop.b", b, idempotent=True)
    doc = load_workflow_doc(
        {
            "workflow": "fires-crash",
            "nodes": [
                {"id": "a", "type": "action", "action": "loop.a"},
                {"id": "b", "type": "action", "action": "loop.b"},
            ],
            "edges": [
                {"from": "a", "to": "b", "max_fires": 1},
                {"from": "b", "to": "a", "max_fires": 1},
                {"from": "a", "to": "done", "if": "false"},
            ],
            "limits": _limits(max_node_executions=10),
        }
    )
    engine1, *_ = _engine(store=store, registry=registry)
    run_id = await engine1.start_run(doc, {})
    drive_task = asyncio.create_task(engine1.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)
    # 'a' has completed and fired a->b (persisted mid-drive by the fix —
    # 'b' is still hanging, no park/finalize has happened). Simulate a
    # crash: cancel the driver, as H7's fix would leave it.
    drive_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await drive_task
    gate.set()  # let the (now-cancelled) hung action's closure go, harmless

    fires = await store.edge_fire_counts(run_id)
    assert fires.get("a->b[0]") == 1  # NOT lost by the crash

    # Fresh engine ("new process"), same store: resume must not reset
    # a->b's cap back to zero.
    engine2, *_ = _engine(store=store, registry=registry)
    handle = await engine2.resume(run_id)
    # b re-runs (idempotent, journal was `pending`), fires b->a (fresh);
    # a re-runs, but a->b is already spent (1/1, persisted) and a->done
    # is always false — nothing fires from a, so the run stalls. That
    # stall IS the proof: if the cap had reset to zero, a->b would have
    # fired again instead.
    assert handle.status == "failed"
    assert handle.reason is not None and "stalled" in handle.reason
    fires = await store.edge_fire_counts(run_id)
    assert fires.get("a->b[0]") == 1


# ---------------------------------------------------------------------------
#  M11: fan-out must not overshoot max_node_executions / max_llm_calls
# ---------------------------------------------------------------------------


async def test_schedule_reserves_exec_slot_atomically_across_fan_out() -> None:
    """The old code checked exec_count in _schedule but only incremented
    it later inside _run_node (once the task actually started running).
    Fan-out schedules every sibling back to back with no `await` in
    between, so N siblings all read the same stale counter and all
    passed. Reproduced directly here: cap 2, three back-to-back
    _schedule() calls — the third must see the first two's reservations."""
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "noop")
    doc = load_workflow_doc(
        {
            "workflow": "raw-schedule",
            "nodes": [
                {"id": "a", "type": "action", "action": "noop"},
                {"id": "b", "type": "action", "action": "noop"},
                {"id": "c", "type": "action", "action": "noop"},
            ],
            "edges": [
                {"from": "a", "to": "b"},
                {"from": "a", "to": "c"},
                {"from": "b", "to": "done"},
                {"from": "c", "to": "done"},
            ],
            "limits": _limits(max_node_executions=2),
        }
    )
    run_id = await engine.start_run(doc, {})
    rs = await engine._load(run_id)
    assert engine._schedule(rs, "a") is True
    assert rs.exec_count == 1
    assert engine._schedule(rs, "b") is True
    assert rs.exec_count == 2
    assert engine._schedule(rs, "c") is False
    assert rs.exec_count == 2
    assert rs.terminal == ("escalated", "limit_breached:max_node_executions")
    for t in rs.tasks:
        t.cancel()
    await asyncio.gather(*rs.tasks, return_exceptions=True)


async def test_schedule_reserves_llm_slot_atomically_across_fan_out() -> None:
    engine, store, registry, runner, _ = _engine()
    doc = load_workflow_doc(
        {
            "workflow": "raw-schedule-llm",
            "nodes": [
                {"id": "a", "type": "agent", "agent": "x"},
                {"id": "b", "type": "agent", "agent": "y"},
                {"id": "c", "type": "agent", "agent": "z"},
            ],
            "edges": [
                {"from": "a", "to": "b"},
                {"from": "a", "to": "c"},
                {"from": "b", "to": "done"},
                {"from": "c", "to": "done"},
            ],
            "limits": _limits(max_llm_calls=2),
        }
    )
    run_id = await engine.start_run(doc, {})
    rs = await engine._load(run_id)
    assert engine._schedule(rs, "a") is True
    assert rs.llm_calls == 1
    assert engine._schedule(rs, "b") is True
    assert rs.llm_calls == 2
    assert engine._schedule(rs, "c") is False
    assert rs.llm_calls == 2
    assert rs.terminal == ("escalated", "limit_breached:max_llm_calls")
    for t in rs.tasks:
        t.cancel()
    await asyncio.gather(*rs.tasks, return_exceptions=True)


async def test_fan_out_overshoot_end_to_end_max_node_executions() -> None:
    """Behavioral (timing-independent) companion to the white-box test
    above: with the fix the run must escalate on the breach; under the
    old code it silently ran all four nodes to `done`."""
    engine, store, registry, _, _ = _engine()
    _register_recorder(registry, "split")
    _register_recorder(registry, "b.act")
    _register_recorder(registry, "c.act")
    _register_recorder(registry, "d.act")
    doc = {
        "workflow": "overshoot-e2e",
        "nodes": [
            {"id": "split", "type": "action", "action": "split"},
            {"id": "b", "type": "action", "action": "b.act"},
            {"id": "c", "type": "action", "action": "c.act"},
            {"id": "d", "type": "action", "action": "d.act"},
        ],
        "edges": [
            {"from": "split", "to": "b"},
            {"from": "split", "to": "c"},
            {"from": "split", "to": "d"},
            {"from": "b", "to": "done"},
            {"from": "c", "to": "done"},
            {"from": "d", "to": "done"},
        ],
        "limits": _limits(max_node_executions=2),
    }
    run_id, handle = await _run(engine, doc)
    assert handle.status == "escalated"
    assert handle.reason == "limit_breached:max_node_executions"
    assert (await store.counts(run_id))["node_executions"] <= 2


# ---------------------------------------------------------------------------
#  Phase 2.1: owner-epoch fencing (replaces the old in-process "one
#  active run per engine instance" guard — see RunBusyError/
#  StaleOwnerError's docstrings in engine.py for the two-mechanism
#  split this section pins).
# ---------------------------------------------------------------------------


async def test_second_acquirer_fences_the_first_which_stops_cleanly() -> None:
    """Two ``WorkflowEngine`` instances sharing one SQLite store: the
    second acquires (via `resume()`) while the first is still mid-drive
    (H7/H10, by construction). The FIRST driver is not prevented from
    starting a second lap of the SAME node — it is fenced the instant
    it tries to WRITE with its now-stale epoch: that write raises
    StaleOwnerError, the driver cancels its own remaining tasks and
    stops without writing a terminal status (the second driver already
    did), and the run reaches `done` exactly once."""
    store = WorkflowStore(":memory:")
    registry = ActionRegistry()
    gate = asyncio.Event()
    started = asyncio.Event()
    calls = 0

    async def slow(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await gate.wait()  # the FIRST (engine1) invocation hangs here
            return {}
        return {}  # the SECOND (engine2's resume) invocation completes at once

    registry.register("slow", slow, idempotent=True)
    doc = load_workflow_doc(
        {
            "workflow": "fenced",
            "nodes": [{"id": "a", "type": "action", "action": "slow"}],
            "edges": [{"from": "a", "to": "done"}],
            "limits": _limits(),
        }
    )
    engine1, *_ = _engine(store=store, registry=registry)
    engine2, *_ = _engine(store=store, registry=registry)
    run_id = await engine1.start_run(doc, {})
    drive1 = asyncio.create_task(engine1.execute(run_id))
    await asyncio.wait_for(started.wait(), timeout=5)

    # engine2 acquires (epoch 1 -> 2) and re-drives node "a" (its
    # journal is `pending`, `slow` is registered idempotent) as a
    # SEPARATE task under its OWN _RunState — the second `slow` call
    # returns immediately, fires a->done, and engine2 finalizes.
    handle2 = await engine2.resume(run_id)
    assert handle2.status == "done"

    # NOW release engine1's stuck task. Its completion write carries
    # epoch=1 (what it acquired), but the store's current epoch is 2 —
    # StaleOwnerError, not a silent double-write of the terminal status.
    gate.set()
    with pytest.raises(StaleOwnerError):
        await drive1

    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"  # written exactly once
    rows = await store.list_executions(run_id)
    assert [r.node_id for r in rows] == ["a"]  # same seq reused, not duplicated
    assert rows[0].status == "ok"


async def test_scheduler_tick_vs_direct_resume_exactly_one_drives() -> None:
    """H10: a scheduler tick and a direct `resume()` call (standing in
    for a concurrent API resume) both racing the SAME parked, due run —
    exactly one wins the acquire (RunBusyError for the other); the run
    is driven exactly once. Forces a genuine simultaneous read-then-CAS
    race deterministically (both callers' `_load()` must complete,
    reading the SAME owner_epoch, before EITHER reaches the acquire) —
    real scheduling would make this only an occasional flake."""
    engine, store, _, _, clock = _engine()
    # A bare timer -> done: parks immediately on execute(), and once due
    # completes the run in a single in-line step on whichever racer's
    # resume() reaches `_resume_frontier_row` — no action/registry
    # involved, so which racer "wins" the acquire has no bearing on
    # whether the run reaches `done` (only on WHICH RunHandle carries
    # that status back to its own caller).
    doc = load_workflow_doc(
        {
            "workflow": "race",
            "nodes": [{"id": "nap", "type": "timer", "duration": "5m"}],
            "edges": [{"from": "nap", "to": "done"}],
            "limits": _limits(),
        }
    )
    run_id = await engine.start_run(doc, {})
    await engine.execute(run_id)  # parks on the nap timer
    clock.advance(301)  # now due

    original_get_run = store.get_run
    release = asyncio.Event()
    calls = 0

    async def gated_get_run(rid: str) -> Any:
        nonlocal calls
        row = await original_get_run(rid)
        calls += 1
        if calls == 1:
            await release.wait()  # first reader: wait for the second
        else:
            release.set()  # second reader: unblock the first, then race on
        return row

    store.get_run = gated_get_run  # type: ignore[method-assign]

    scheduler = WakeScheduler(store=store, engine=engine)
    results = await asyncio.gather(
        scheduler.tick(), engine.resume(run_id), return_exceptions=True
    )
    store.get_run = original_get_run  # type: ignore[method-assign]

    # scheduler.tick() swallows WorkflowEngineError internally (logs
    # `scheduler.skip`) and returns an int; the direct resume() either
    # returns a RunHandle or raises RunBusyError. Exactly one of the
    # two actually drove the run to completion.
    tick_result, resume_result = results
    direct_won = not isinstance(resume_result, Exception)
    if direct_won:
        assert isinstance(resume_result, RunHandle) and resume_result.status == "done"
        assert tick_result == 0  # the scheduler's own resume lost the race
    else:
        assert isinstance(resume_result, RunBusyError)
        assert tick_result == 1  # the scheduler's resume won instead

    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"


# ---------------------------------------------------------------------------
#  H5: ${secret:KEY}/${VAR} resolved at action-BIND time, never before
# ---------------------------------------------------------------------------

FAKE_SECRET = "fake-x-secret-0123456789"


def _secret_doc(with_: dict[str, Any]) -> dict[str, Any]:
    return {
        "workflow": "secret_bind",
        "nodes": [{"id": "a", "type": "action", "action": "x.a", "with": with_}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }


async def test_bind_time_resolver_receives_the_resolved_value() -> None:
    """The action gets the RESOLVED secret; the fake resolver stands in
    for a real credential-store lookup (never a real-looking token in
    this file — see the pattern-shaped-fake-token repo rule)."""

    async def resolver(kind: str, key: str) -> str:
        assert kind == "secret" and key == "GITLAB_TOKEN"
        return FAKE_SECRET

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(_secret_doc({"token": "${secret:GITLAB_TOKEN}"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"
    assert calls == [{"token": FAKE_SECRET}]


async def test_bind_time_resolution_never_reaches_doc_json_journal_or_outputs() -> None:
    """Resolved values must never enter doc_json, node outputs, or the
    journal (H5) — only the reference does. Verified end to end against
    the store, not just the in-memory args the action saw."""

    async def resolver(kind: str, key: str) -> str:
        return FAKE_SECRET

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    _register_recorder(registry, "x.a", result={"echoed": "ok"})
    doc = load_workflow_doc(_secret_doc({"token": "${secret:GITLAB_TOKEN}"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"

    row = await store.get_run(run_id)
    assert FAKE_SECRET not in row.doc_json
    assert "${secret:GITLAB_TOKEN}" in row.doc_json

    execs = await store.list_executions(run_id)
    assert execs, "expected at least one execution row"
    for e in execs:
        assert FAKE_SECRET not in str(e.outputs)
        assert FAKE_SECRET not in str(e.error or "")


async def test_bind_time_resolution_embedded_and_multiple_refs_in_one_leaf() -> None:
    """Matches what the old whole-document textual substitution allowed:
    a ref sitting next to literal text, and more than one ref in a
    single leaf."""

    async def resolver(kind: str, key: str) -> str:
        if kind == "secret":
            return {"TOKEN": FAKE_SECRET}[key]
        return {"D3BS_WF_HOST": "example.com"}[key]

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(
        _secret_doc(
            {
                "header": "Bearer ${secret:TOKEN}",
                "url": "https://${D3BS_WF_HOST}/api/${secret:TOKEN}",
            }
        )
    )
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"
    assert calls == [
        {
            "header": f"Bearer {FAKE_SECRET}",
            "url": f"https://example.com/api/{FAKE_SECRET}",
        }
    ]


async def test_bind_time_resolution_round_trips_colon_space_and_newline() -> None:
    """A resolved secret containing ': ' / '#' / a newline must reach the
    action byte-for-byte — the old design's YAML-injection risk (H5) is
    structurally gone once the document is never re-serialized with the
    value spliced in; this proves the VALUE itself is not mangled either."""
    tricky = "line1: value\n#comment\nline2"

    async def resolver(kind: str, key: str) -> str:
        return tricky

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(_secret_doc({"token": "${secret:X}"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"
    assert calls == [{"token": tricky}]
    # doc structure (keys) is unaffected — only the leaf VALUE ever
    # changes at action-bind time, in memory, never in the document.
    row = await store.get_run(run_id)
    assert "${secret:X}" in row.doc_json


async def test_bind_time_missing_secret_fails_the_node_not_the_process() -> None:
    async def resolver(kind: str, key: str) -> str:
        raise SecretResolutionError(f"tenant credential {key!r} is not set")

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    _register_recorder(registry, "x.a")
    doc = load_workflow_doc(_secret_doc({"t": "${secret:X}"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    execs = await store.list_executions(run_id)
    assert execs[0].status == "failed"
    assert "secret resolution failed" in (execs[0].error or "")
    assert "not set" in (execs[0].error or "")


async def test_no_secret_resolver_configured_fails_node_with_clear_message() -> None:
    engine, store, registry, _, _ = _engine()  # no secret_resolver
    _register_recorder(registry, "x.a")
    doc = load_workflow_doc(_secret_doc({"token": "${secret:X}"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    execs = await store.list_executions(run_id)
    assert execs[0].status == "failed"
    assert "no secret resolver configured" in (execs[0].error or "")


async def test_plain_with_args_unaffected_by_secret_resolution() -> None:
    """No `${...}` present -> resolver is never called; ordinary
    $trigger/$nodes/$run refs keep working exactly as before."""

    async def resolver(kind: str, key: str) -> str:  # pragma: no cover
        raise AssertionError("resolver should not be called")

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(_secret_doc({"branch": "d3bs/$trigger.ticket_id", "plain": "hello"}))
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True), trigger={"ticket_id": "T-1"})
    assert handle.status == "done"
    assert calls == [{"branch": "d3bs/T-1", "plain": "hello"}]


def _secrets_doc(with_: dict[str, Any], secrets: dict[str, Any]) -> dict[str, Any]:
    return {
        "workflow": "secrets_block",
        "secrets": secrets,
        "nodes": [{"id": "a", "type": "action", "action": "x.a", "with": with_}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": _limits(),
    }


async def test_secrets_block_name_resolves_via_declared_secret_key() -> None:
    """`$secrets.NAME` (PR 3.3 / decision #4) resolves through the SAME
    bind-time resolver path `${secret:KEY}` uses — the action sees the
    RESOLVED value, keyed off the doc's own secrets: declaration."""

    async def resolver(kind: str, key: str) -> str:
        assert kind == "secret" and key == "gitlab_token"
        return FAKE_SECRET

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(
        _secrets_doc(
            {"token": "$secrets.GITLAB_TOKEN"},
            {"GITLAB_TOKEN": {"secret": "gitlab_token"}},
        )
    )
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"
    assert calls == [{"token": FAKE_SECRET}]


async def test_secrets_block_name_resolves_via_declared_env_var() -> None:
    async def resolver(kind: str, key: str) -> str:
        assert kind == "env" and key == "API_HOST"
        return "example.com"

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    calls = _register_recorder(registry, "x.a")
    doc = load_workflow_doc(
        _secrets_doc(
            {"host": "$secrets.API_HOST"},
            {"API_HOST": {"env": "API_HOST"}},
        )
    )
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"
    assert calls == [{"host": "example.com"}]


async def test_secrets_block_value_never_reaches_doc_json_or_outputs() -> None:
    async def resolver(kind: str, key: str) -> str:
        return FAKE_SECRET

    engine, store, registry, _, _ = _engine(secret_resolver=resolver)
    _register_recorder(registry, "x.a", result={"echoed": "ok"})
    doc = load_workflow_doc(
        _secrets_doc({"token": "$secrets.GITLAB_TOKEN"}, {"GITLAB_TOKEN": {"secret": "gitlab_token"}})
    )
    run_id, handle = await _run(engine, doc.model_dump(by_alias=True))
    assert handle.status == "done"

    row = await store.get_run(run_id)
    assert FAKE_SECRET not in row.doc_json
    assert "$secrets.GITLAB_TOKEN" in row.doc_json

    execs = await store.list_executions(run_id)
    assert execs, "expected at least one execution row"
    for e in execs:
        assert FAKE_SECRET not in str(e.outputs)
        assert FAKE_SECRET not in str(e.error or "")


async def test_bind_ref_regex_mirrors_secret_ref_and_env_pattern() -> None:
    """Kept in sync (per _BIND_REF_RE's docstring) with the two source
    patterns it mirrors: any string either matches, this one matches
    too, with the SAME captured key/name/default."""
    samples = [
        "${secret:FOO}",
        "${secret:foo.bar-baz}",
        "${VAR}",
        "${VAR:-default}",
        "${VAR:-}",
        "prefix-${secret:X}-suffix and ${Y:-z}",
    ]
    for s in samples:
        secret_m = SECRET_REF.search(s)
        env_m = _ENV_PATTERN.search(s)
        bind_m = _BIND_REF_RE.search(s)
        assert secret_m or env_m, f"fixture {s!r} matches neither source pattern"
        assert bind_m, f"_BIND_REF_RE failed to match {s!r}"
        if secret_m:
            assert bind_m.group("skey") == secret_m.group(1)
        elif env_m:
            assert bind_m.group("ename") == env_m.group("name")
            assert bind_m.group("edefault") == env_m.group("default")


# ---------------------------------------------------------------------------
#  fix/phase2-fanout-sibling-exactly-once: a fan-out sibling that already
#  ISSUED its action's side effect when another sibling routes to a
#  terminal sentinel must not be cancelled mid-flight (H7/M13 gap found
#  writing test_workflow_kill9.py's mid_fan_out scenario, PR #65).
# ---------------------------------------------------------------------------


async def test_issued_sibling_completes_naturally_when_run_goes_terminal() -> None:
    """A -> {fast, slow}: fast reaches `done` almost immediately; slow's
    NEVER_RERUN action has already issued (journal `pending` written)
    and is mid-flight (sleeping) when fast's routing sets the run's
    terminal outcome. The old code's `_finalize` cancelled `slow`
    unconditionally right there, abandoning its action between issue
    and durable write. Now `slow` is left to finish on its own: its
    action runs to completion exactly once, its journal reads `done`,
    and its execution row reads `ok` — no re-invocation, no dangling
    `pending` row."""
    engine, store, registry, _, _ = _engine()
    call_log: list[str] = []

    async def slow_action(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        call_log.append("start")
        await asyncio.sleep(0.3)
        call_log.append("end")
        return {"posted": True}

    registry.register("act.slow", slow_action, idempotency=Idempotency.NEVER_RERUN)
    fast_calls = _register_recorder(registry, "act.fast")
    doc_dict = {
        "workflow": "sibling-issued-completes",
        "nodes": [
            {"id": "a", "type": "action", "action": "act.a"},
            {"id": "fast", "type": "action", "action": "act.fast"},
            {"id": "slow", "type": "action", "action": "act.slow"},
        ],
        "edges": [
            {"from": "a", "to": "fast"},
            {"from": "a", "to": "slow"},
            {"from": "fast", "to": "done"},
        ],
        "limits": _limits(),
    }
    _register_recorder(registry, "act.a")
    run_id, handle = await _run(engine, doc_dict)

    assert handle.status == "done"
    assert fast_calls == [{}]
    assert call_log == ["start", "end"]  # ran to completion exactly once

    executions = await store.list_executions(run_id)
    slow_row = next(r for r in executions if r.node_id == "slow")
    assert slow_row.status == "ok"

    journal = await store.journal_get(run_id, f"slow:{slow_row.seq}")
    assert journal is not None
    assert journal.status == "done"
    assert journal.result == {"posted": True}

    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"

    # The run is terminal, so `resume()` correctly refuses outright —
    # there is nothing to replay, and in particular no re-invocation of
    # `slow`'s already-`done` action could ever happen through it.
    with pytest.raises(WorkflowEngineError):
        await engine.resume(run_id)
    assert call_log == ["start", "end"]  # unchanged — proves no re-run


async def test_issued_sibling_escalates_when_bounded_wait_expires() -> None:
    """Same shape, but `slow` never returns within the bound (its node
    has no `timeout_seconds` of its own, so the bound comes from
    `LLMConfig.default_timeout_seconds`, set very low here). Past the
    bound the engine gives up: `slow`'s task is cancelled, its journal
    row reads `failed` (M13's timeout-after-issue convention — outcome
    unknown, never silently re-run), its execution row reads
    `escalated`, and the RUN's own terminal status is overridden to
    `escalated` too — `fast`'s `done` routing must not stand once a
    sibling's side effect outcome is genuinely unknown."""
    store = WorkflowStore(":memory:")
    registry = ActionRegistry()
    runner = ScriptedRunner()
    clock = FakeClock()
    engine = WorkflowEngine(
        store=store,
        registry=registry,
        stage_runner=runner,  # type: ignore[arg-type]
        agent_resolver=lambda name, params: {"agent": name},
        sandbox_factory=lambda: MagicMock(),
        clock=clock,
        config=DevflowConfig(llm=LLMConfig(default_timeout_seconds=0.2)),
    )
    call_log: list[str] = []

    async def slow_action(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        call_log.append("start")
        await asyncio.sleep(5.0)
        call_log.append("end")  # never reached — cancelled well before this
        return {}

    registry.register("act.slow", slow_action, idempotency=Idempotency.NEVER_RERUN)
    fast_calls = _register_recorder(registry, "act.fast")
    _register_recorder(registry, "act.a")
    doc_dict = {
        "workflow": "sibling-issued-expires",
        "nodes": [
            {"id": "a", "type": "action", "action": "act.a"},
            {"id": "fast", "type": "action", "action": "act.fast"},
            {"id": "slow", "type": "action", "action": "act.slow"},
        ],
        "edges": [
            {"from": "a", "to": "fast"},
            {"from": "a", "to": "slow"},
            {"from": "fast", "to": "done"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc_dict)

    assert handle.status == "escalated"
    assert handle.reason is not None
    assert "cancelled_after_issue:unknown_side_effect_state" in handle.reason
    assert "slow" in handle.reason
    assert fast_calls == [{}]
    assert call_log == ["start"]  # issued, then cut off — never completed

    executions = await store.list_executions(run_id)
    slow_row = next(r for r in executions if r.node_id == "slow")
    assert slow_row.status == "escalated"

    journal = await store.journal_get(run_id, f"slow:{slow_row.seq}")
    assert journal is not None
    assert journal.status == "failed"

    run = await store.get_run(run_id)
    assert run is not None and run.status == "escalated"


async def test_settle_siblings_protects_issued_sibling_live_drive(tmp_path: Path) -> None:
    """'Live drive' variant of the race PR #68's ``test_park_kill_handoff``
    caught (``tests/integration/test_worker_two_process.py``) and this fix
    (fix/phase2-engine-replay-settle-regressions) closes. PR #68's own
    deterministic repro drove the window through a RESUMED timer's
    in-line successor scheduling; the underlying bug was never specific
    to resume at all — the two tests above (``test_issued_sibling_
    completes_naturally_when_run_goes_terminal`` /
    ``..._escalates_when_bounded_wait_expires``) keep the sibling's
    ACTION itself sleeping the whole time (journal stays `pending`,
    PR #67's original window). This test targets the narrower window
    ONE STEP LATER instead: ``slow``'s action has already RETURNED and
    its journal already reads `done` — under the pre-fix code,
    ``rs.issued_actions`` was popped at that exact instant, inside
    ``_execute_action``, before ``_run_node`` ever reached its OWN
    ``complete_execution`` write — so a sibling in exactly that gap was
    misclassified 'not issued' and cancelled outright, abandoning its
    ``node_executions`` row at `started` forever while the run finalized
    `done` from the other branch. This forces the gap deterministically,
    entirely within one LIVE ``execute()`` call (no crash, no resume, no
    real race to win): ``slow``'s own ``complete_execution`` write is
    gated open-endedly (never released) via a ``WorkflowStore`` subclass,
    and ``slow`` gets a short ``timeout_seconds`` so ``_settle_siblings``'s
    bounded wait resolves quickly either way. ``slow`` routes to a
    dead-end ``sink`` (never ``done``) so only ``fast`` can ever set the
    run's terminal outcome — eliminating any race for WHICH sibling
    reaches terminal first, isolating the one race this test cares about.

      - pre-fix: ``slow`` cancelled outright the instant `fast` reaches
        `done` — no bounded wait attempted at all, run finalizes `done`
        almost immediately, ``slow``'s execution row never durably
        completes (`started` forever).
      - fixed: ``slow`` is classified 'issued' (the marker survives
        until ITS OWN `complete_execution` lands) and is bounded-waited;
        since the gate never opens, the wait expires and
        ``_escalate_cancelled_sibling`` closes ``slow``'s row out
        `escalated` explicitly, overriding the run's own terminal status
        to `escalated` too — never a silent `done` with a node abandoned
        mid-flight.
    """
    slow_seq: dict[str, int] = {}
    gate = asyncio.Event()
    gate_used = {"once": False}

    class GatedStore(WorkflowStore):  # type: ignore[misc]
        async def begin_execution(  # type: ignore[override]
            self, *, run_id: str, node_id: str, node_kind: Any,
            attempt: int = 1, wake_at: Any = None, epoch: int,
        ) -> int:
            seq = await super().begin_execution(
                run_id=run_id, node_id=node_id, node_kind=node_kind,
                attempt=attempt, wake_at=wake_at, epoch=epoch,
            )
            if node_id == "slow":
                slow_seq["seq"] = seq
            return seq

        async def complete_execution(  # type: ignore[override]
            self, run_id: str, seq: int, **kwargs: Any
        ) -> None:
            if seq == slow_seq.get("seq") and not gate_used["once"]:
                gate_used["once"] = True
                await gate.wait()  # never set — forces the bound to expire
            return await super().complete_execution(run_id, seq, **kwargs)

    store = GatedStore(tmp_path / "wf.db")
    registry = ActionRegistry()

    async def noop(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    registry.register("act.a", noop, idempotency=Idempotency.RETRY_SAFE)
    registry.register("act.fast", noop, idempotency=Idempotency.RETRY_SAFE)
    registry.register("act.slow", noop, idempotency=Idempotency.RETRY_SAFE)
    registry.register("act.sink", noop, idempotency=Idempotency.RETRY_SAFE)
    doc = load_workflow_doc(
        {
            "workflow": "live-settle-siblings",
            "nodes": [
                {"id": "a", "type": "action", "action": "act.a"},
                {"id": "fast", "type": "action", "action": "act.fast"},
                {"id": "slow", "type": "action", "action": "act.slow",
                 "timeout_seconds": 0.2},
                {"id": "sink", "type": "action", "action": "act.sink"},
            ],
            "edges": [
                {"from": "a", "to": "fast"},
                {"from": "a", "to": "slow"},
                {"from": "fast", "to": "done"},
                # deliberately NOT "-> done": only `fast` may ever set
                # the run's terminal outcome in this test.
                {"from": "slow", "to": "sink"},
            ],
            "limits": _limits(),
        }
    )
    engine = WorkflowEngine(
        store=store,
        registry=registry,
        stage_runner=None,  # type: ignore[arg-type]
        agent_resolver=lambda n, p: None,
        sandbox_factory=lambda: None,  # type: ignore[arg-type, return-value]
    )
    run_id = await engine.start_run(doc, {})
    handle = await engine.execute(run_id)

    assert handle.status == "escalated", (handle.status, handle.reason)
    assert handle.reason is not None
    assert "cancelled_after_issue:unknown_side_effect_state" in handle.reason
    assert "slow" in handle.reason

    rows = {r.node_id: r for r in await store.list_executions(run_id)}
    # never permanently 'started' — closed out explicitly, one way or
    # the other, even though the gate never opened.
    assert rows["slow"].status == "escalated"
    assert rows["fast"].status == "ok"
    # M13-style timeout-after-issue (`_escalate_cancelled_sibling`):
    # the action's own side effect genuinely ran (`noop` always
    # succeeds), but since its outcome was never durably confirmed
    # within the bound, the journal is conservatively overwritten
    # `failed` — "unknown", not silently "done".
    journal = await store.journal_get(run_id, f"slow:{rows['slow'].seq}")
    assert journal is not None and journal.status == "failed"

    run = await store.get_run(run_id)
    assert run is not None and run.status == "escalated"


async def test_not_yet_issued_sibling_cancelled_cleanly() -> None:
    """A -> {fast, blocked}: `blocked`'s action node references
    `${secret:GATE}` in `with:`, resolved by a resolver that never
    returns (the test never sets the gate) — so `blocked` is guaranteed
    to be cut off strictly BEFORE `journal_begin` ever runs, no matter
    how the two sibling tasks happen to interleave. This is the safe
    case the fix must not regress: nothing was ever issued, so an
    outright cancel is correct — no journal row, no execution left
    dangling in a way that could be mistaken for an issued side effect,
    and the run's `done` outcome (from `fast`) stands unmodified."""
    gate = asyncio.Event()  # deliberately never set

    async def secret_resolver(kind: str, key: str) -> str:
        assert (kind, key) == ("secret", "GATE")
        await gate.wait()
        return "unused"  # pragma: no cover - unreachable in this test

    engine, store, registry, _, _ = _engine(secret_resolver=secret_resolver)
    fast_calls = _register_recorder(registry, "act.fast")
    blocked_calls = _register_recorder(registry, "act.blocked")
    _register_recorder(registry, "act.a")
    doc_dict = {
        "workflow": "sibling-not-issued",
        "nodes": [
            {"id": "a", "type": "action", "action": "act.a"},
            {"id": "fast", "type": "action", "action": "act.fast"},
            {
                "id": "blocked", "type": "action", "action": "act.blocked",
                "with": {"x": "${secret:GATE}"},
            },
        ],
        "edges": [
            {"from": "a", "to": "fast"},
            {"from": "a", "to": "blocked"},
            {"from": "fast", "to": "done"},
        ],
        "limits": _limits(),
    }
    run_id, handle = await _run(engine, doc_dict)

    assert handle.status == "done"
    assert fast_calls == [{}]
    assert blocked_calls == []  # never invoked — cut off before journal_begin

    executions = await store.list_executions(run_id)
    blocked_row = next(r for r in executions if r.node_id == "blocked")
    journal = await store.journal_get(run_id, f"blocked:{blocked_row.seq}")
    assert journal is None  # no journal row was ever written

    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"
