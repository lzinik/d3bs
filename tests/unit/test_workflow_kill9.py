"""SIGKILL durability: crash at each documented kill point, resume, assert
the documented outcome (PR 2.7 parametrisation of the original two-case
file).

A driver subprocess runs a real engine against a tmp sqlite db file. The
test SIGKILLs it at a chosen point (a marker file appears right before the
process would block on the thing we want it frozen mid-doing), then
resumes IN-PROCESS with a fresh (non-pausing) registry/store and asserts
the outcome ARCHITECTURE.md §4 documents for that crash window:

  - ``before_first_node``   — crash between run creation and the first
    node ever starting: resume is indistinguishable from a fresh
    ``execute()``.
  - ``mid_action`` (RETRY_SAFE / REPLAY_SAFE) — the interrupted action
    re-runs once on resume (M13 / decision #8's crash-resume promise for
    both classes — they only differ in whether an IN-execution retry is
    allowed once the action was issued, not in this crash window).
  - ``mid_action`` (NEVER_RERUN) — resume escalates instead of guessing
    whether the crashed attempt's side effect landed.
  - ``mid_agent``           — agent/runner nodes have no action journal,
    so a crash mid-attempt always naively re-runs once (no idempotency
    check exists to consult).
  - ``after_complete_before_fire`` — crash between a node's durable
    completion and its successor's durable ``begin_execution`` (H8): the
    successor is scheduled exactly once via `_replay_unfired_edges`'s
    second pass (`stranded_fire_targets`, PR #69), which recovers a fire
    row whose target never got an execution row of its own — a real
    regression found by this scenario while rebasing onto PR 2.1+2.2
    (fires-as-rows), fixed in `engine.py` by
    fix/phase2-engine-replay-settle-regressions (PR #69).
  - ``mid_fan_out``         — crash with TWO fan-out siblings genuinely
    in flight together, each with its OWN real ``-> done`` edge: neither
    is lost, each durably completes exactly once (PR #67's
    `_settle_siblings` is what makes this the natural design instead of
    a workaround). A narrower regression in that same mechanism
    (`rs.issued_actions` popped before the sibling's own
    `complete_execution` write landed) was also found by this scenario
    and fixed by PR #69 (moved the pop to right after that write lands).
  - ``while_parked``        — crash after a run has legitimately parked
    on an open timer (nothing "in danger": the durable state already
    reflects the park). Resume (forced) completes the timer and the run.

Kill points 2-3 reuse the ``sidefx.slow`` idempotency-class toggle from
the original file (rebased onto PR 2.4 / M13's 3-way ``Idempotency``
class, replacing the old bare ``idempotent`` bool); the rest use their
own minimal docs. Every scenario shares the SIGKILL-while-a-marker-file-
exists harness below — only the doc, the driver body, and the
resume-time assertions vary per kill point.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.pipeline import StageResult, StageSpec
from d3bs.core.workflow.actions import ActionContext, ActionRegistry, Idempotency
from d3bs.core.workflow.engine import WorkflowEngine
from d3bs.core.workflow.store import WorkflowStore

pytestmark = pytest.mark.slow

_IMPORT_HEADER = textwrap.dedent(
    """
    import asyncio, json, sys
    from pathlib import Path

    from d3bs.core.pipeline import StageResult, StageSpec
    from d3bs.core.workflow.actions import ActionRegistry, Idempotency
    from d3bs.core.workflow.engine import WorkflowEngine
    from d3bs.core.workflow.schema import load_workflow_doc
    from d3bs.core.workflow.store import WorkflowStore

    work = Path(sys.argv[1])
    doc_dict = json.loads((work / "doc.json").read_text())
    sidefx = work / "sidefx.log"

    def _write(name):
        with sidefx.open("a") as f:
            f.write(name + "\\n")
    """
)


def _launch(work: Path, doc: dict[str, Any], driver_body: str) -> subprocess.Popen[bytes]:
    import json

    (work / "doc.json").write_text(json.dumps(doc))
    driver = work / "driver.py"
    driver.write_text(_IMPORT_HEADER + driver_body)
    return subprocess.Popen(
        [sys.executable, str(driver), str(work)],
        cwd=work, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )


def _wait_marker_then_kill(proc: subprocess.Popen[bytes], marker: Path, *, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not marker.exists():
        if time.monotonic() > deadline:
            proc.kill()
            out, err = proc.communicate(timeout=10)
            raise AssertionError(f"driver never reached the marker:\n{err.decode()[-2000:]}")
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError(f"driver exited early:\n{err.decode()[-2000:]}")
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=10)


def _resume_registry(work: Path, names: list[str]) -> ActionRegistry:
    """A fresh idempotent registry writing each action's own name to
    ``sidefx.log``, keyed by ``sidefx.<name>`` action names."""
    reg = ActionRegistry()
    sidefx = work / "sidefx.log"

    def _mk(label: str) -> Any:
        async def fn(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
            with sidefx.open("a") as f:
                f.write(label + "\n")
            return {}

        return fn

    for n in names:
        reg.register(n, _mk(n.split(".")[1]), idempotency=Idempotency.RETRY_SAFE)
    return reg


async def _resume(
    work: Path, *, registry: ActionRegistry, stage_runner: Any = None, force: bool = False
) -> tuple[WorkflowStore, str, Any]:
    store = WorkflowStore(work / "wf.db")
    engine = WorkflowEngine(
        store=store,
        registry=registry,
        stage_runner=stage_runner,  # type: ignore[arg-type]
        agent_resolver=lambda n, p: None,
        sandbox_factory=lambda: None,  # type: ignore[arg-type, return-value]
    )
    run_id = (work / "run-id").read_text()
    handle = await engine.resume(run_id, force=force)
    return store, run_id, handle


# ---------------------------------------------------------------------------
#  1. before_first_node — crash between run creation and the first node.
# ---------------------------------------------------------------------------

_BEFORE_FIRST_DOC = {
    "workflow": "kill9-before-first",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "b", "type": "action", "action": "sidefx.b"},
    ],
    "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}

_BEFORE_FIRST_BODY = textwrap.dedent(
    """
    def build_registry():
        reg = ActionRegistry()
        for name in ("sidefx.a", "sidefx.b"):
            def make(n):
                async def fn(ctx, args):
                    _write(n.split(".")[1])
                    return {}
                return fn
            reg.register(name, make(name), idempotency=Idempotency.RETRY_SAFE)
        return reg

    async def main():
        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=build_registry(), stage_runner=None,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        (work / "marker").touch()
        await asyncio.sleep(30)  # parent SIGKILLs us here — before execute()
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


async def test_kill9_before_first_node(tmp_path: Path) -> None:
    proc = _launch(tmp_path, _BEFORE_FIRST_DOC, _BEFORE_FIRST_BODY)
    _wait_marker_then_kill(proc, tmp_path / "marker")

    assert not (tmp_path / "sidefx.log").exists()
    store, run_id, handle = await _resume(
        tmp_path, registry=_resume_registry(tmp_path, ["sidefx.a", "sidefx.b"])
    )
    assert handle.status == "done"
    assert (tmp_path / "sidefx.log").read_text() == "a\nb\n"
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("a", "ok"), ("b", "ok")]


# ---------------------------------------------------------------------------
#  2-3. mid_action — the ORIGINAL scenario, parametrised over idempotency.
# ---------------------------------------------------------------------------

_MID_ACTION_DOC = {
    "workflow": "kill9-mid-action",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.write"},
        {"id": "slow", "type": "action", "action": "sidefx.slow"},
        {"id": "b", "type": "action", "action": "sidefx.write_b"},
    ],
    "edges": [
        {"from": "a", "to": "slow"},
        {"from": "slow", "to": "b"},
        {"from": "b", "to": "done"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}

_MID_ACTION_BODY = textwrap.dedent(
    """
    def build_registry():
        reg = ActionRegistry()

        async def write(ctx, args):
            _write("a")
            return {}

        async def slow(ctx, args):
            (work / "marker").touch()
            await asyncio.sleep(30)  # parent SIGKILLs us here
            _write("slow")
            return {}

        async def write_b(ctx, args):
            _write("b")
            return {}

        reg.register("sidefx.write", write, idempotency=Idempotency.RETRY_SAFE)
        reg.register("sidefx.slow", slow, idempotency=Idempotency.RETRY_SAFE)
        reg.register("sidefx.write_b", write_b, idempotency=Idempotency.RETRY_SAFE)
        return reg

    async def main():
        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=build_registry(), stage_runner=None,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


def _mid_action_registry(work: Path, *, slow_class: Idempotency) -> ActionRegistry:
    """M13 / decision #8: RETRY_SAFE and REPLAY_SAFE both re-run an
    interrupted (``pending``) action cleanly on resume — the classes
    only differ in whether a blind IN-execution retry is allowed
    (``core/workflow/engine.py::_execute_with_retry``), not in this
    crash-resume behaviour. NEVER_RERUN escalates instead."""
    reg = ActionRegistry()
    sidefx = work / "sidefx.log"

    async def write(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        with sidefx.open("a") as f:
            f.write("a\n")
        return {}

    async def slow(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        with sidefx.open("a") as f:
            f.write("slow\n")
        return {}

    async def write_b(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        with sidefx.open("a") as f:
            f.write("b\n")
        return {}

    reg.register("sidefx.write", write, idempotency=Idempotency.RETRY_SAFE)
    reg.register("sidefx.slow", slow, idempotency=slow_class)
    reg.register("sidefx.write_b", write_b, idempotency=Idempotency.RETRY_SAFE)
    return reg


@pytest.mark.parametrize(
    "slow_class,expected_status",
    [
        pytest.param(Idempotency.RETRY_SAFE, "done", id="action-retry_safe"),
        pytest.param(Idempotency.REPLAY_SAFE, "done", id="action-replay_safe"),
        pytest.param(Idempotency.NEVER_RERUN, "escalated", id="action-never_rerun"),
    ],
)
async def test_kill9_mid_action(
    tmp_path: Path, slow_class: Idempotency, expected_status: str
) -> None:
    proc = _launch(tmp_path, _MID_ACTION_DOC, _MID_ACTION_BODY)
    _wait_marker_then_kill(proc, tmp_path / "marker")
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    store, run_id, handle = await _resume(
        tmp_path, registry=_mid_action_registry(tmp_path, slow_class=slow_class)
    )
    assert handle.status == expected_status

    if slow_class is not Idempotency.NEVER_RERUN:
        # exactly-once: 'a' adopted from journal (not re-run), slow re-ran
        # once, b ran once.
        assert (tmp_path / "sidefx.log").read_text() == "a\nslow\nb\n"
        rows = await store.list_executions(run_id)
        assert [(r.node_id, r.status) for r in rows] == [
            ("a", "ok"), ("slow", "ok"), ("b", "ok"),
        ]
        assert [r.seq for r in rows] == [1, 2, 3]
        journal_a = await store.journal_get(run_id, "a:1")
        assert journal_a is not None and journal_a.status == "done"
    else:
        assert handle.reason is not None and "non-idempotent" in handle.reason
        assert "never_rerun" in handle.reason
        assert "sidefx.slow" in handle.reason
        assert (tmp_path / "sidefx.log").read_text() == "a\n"
        run = await store.get_run(run_id)
        assert run is not None and run.status == "escalated"
        # the pending journal row is left exactly as the crash left it —
        # for a human to check, not silently discarded or completed.
        journal_slow = await store.journal_get(run_id, "slow:2")
        assert journal_slow is not None and journal_slow.status == "pending"


# ---------------------------------------------------------------------------
#  4. mid_agent — agent/runner nodes have no journal: always naive re-run.
# ---------------------------------------------------------------------------

_MID_AGENT_DOC = {
    "workflow": "kill9-mid-agent",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "ag", "type": "agent", "runner": "pausing"},
        {"id": "b", "type": "action", "action": "sidefx.b"},
    ],
    "edges": [
        {"from": "a", "to": "ag"},
        {"from": "ag", "to": "b"},
        {"from": "b", "to": "done"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 5},
}

_MID_AGENT_BODY = textwrap.dedent(
    """
    def build_registry():
        reg = ActionRegistry()
        for name in ("sidefx.a", "sidefx.b"):
            def make(n):
                async def fn(ctx, args):
                    _write(n.split(".")[1])
                    return {}
                return fn
            reg.register(name, make(name), idempotency=Idempotency.RETRY_SAFE)
        return reg

    async def pausing_runner(stage, spec, params, workspace):
        (work / "marker").touch()
        await asyncio.sleep(30)  # parent SIGKILLs us here — never returns
        return StageResult(status="ok", outputs={}, error=None, token_usage=None)

    async def main():
        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=build_registry(), stage_runner=pausing_runner,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


async def test_kill9_mid_agent_reruns_once(tmp_path: Path) -> None:
    proc = _launch(tmp_path, _MID_AGENT_DOC, _MID_AGENT_BODY)
    _wait_marker_then_kill(proc, tmp_path / "marker")
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    write_count = {"n": 0}

    async def resume_runner(stage: StageSpec, spec: Any, params: dict[str, Any], workspace: Any) -> StageResult:
        write_count["n"] += 1
        return StageResult(status="ok", outputs={"attempt": write_count["n"]}, error=None, token_usage=None)

    store, run_id, handle = await _resume(
        tmp_path,
        registry=_resume_registry(tmp_path, ["sidefx.a", "sidefx.b"]),
        stage_runner=resume_runner,
    )
    assert handle.status == "done"
    assert write_count["n"] == 1  # the agent node ran exactly once on resume
    assert (tmp_path / "sidefx.log").read_text() == "a\nb\n"
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("a", "ok"), ("ag", "ok"), ("b", "ok")]


# ---------------------------------------------------------------------------
#  5. after_complete_before_fire — H8's own crash window: a completed node
#     whose successor never got a durable begin_execution row.
# ---------------------------------------------------------------------------

_AFTER_COMPLETE_DOC = {
    "workflow": "kill9-after-complete",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "b", "type": "action", "action": "sidefx.b"},
    ],
    "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}

_AFTER_COMPLETE_BODY = textwrap.dedent(
    """
    class PausingStore(WorkflowStore):
        '''Pauses the SUCCESSOR's begin_execution BEFORE it durably
        writes — 'a' has already completed (and its edge_fires persisted)
        by the time this fires, since _run_node's own complete_execution
        write happens before b's task is even scheduled to run.'''

        async def begin_execution(self, *, run_id, node_id, node_kind, attempt=1, wake_at=None, epoch):
            if node_id == "b":
                (work / "marker").touch()
                await asyncio.sleep(30)  # parent SIGKILLs us here
            return await super().begin_execution(
                run_id=run_id, node_id=node_id, node_kind=node_kind,
                attempt=attempt, wake_at=wake_at, epoch=epoch,
            )

    def build_registry():
        reg = ActionRegistry()
        for name in ("sidefx.a", "sidefx.b"):
            def make(n):
                async def fn(ctx, args):
                    _write(n.split(".")[1])
                    return {}
                return fn
            reg.register(name, make(name), idempotency=Idempotency.RETRY_SAFE)
        return reg

    async def main():
        store = PausingStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=build_registry(), stage_runner=None,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


async def test_kill9_after_complete_before_fire_successor_fires_once(tmp_path: Path) -> None:
    """H8's crash window (a's complete_execution + edge_fires row landed,
    b's own begin_execution never did) used to permanently strand b: the
    2.1/2.2 structural replay derived 'fired' from the fire row alone, so
    it never re-examined a's edges once the fire row existed — a real
    regression this scenario found while rebasing PR 2.7 onto PR 2.1+2.2.
    Fixed by PR #69 (fix/phase2-engine-replay-settle-regressions):
    `_replay_unfired_edges`'s second pass (`stranded_fire_targets`)
    recovers a fire row whose target never got an execution row of its
    own, regardless of whether the source's OWN edges look 'unfired'."""
    proc = _launch(tmp_path, _AFTER_COMPLETE_DOC, _AFTER_COMPLETE_BODY)
    _wait_marker_then_kill(proc, tmp_path / "marker")

    # 'a' completed and durably fired its edge; 'b' never got a row at all.
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    store, run_id, handle = await _resume(
        tmp_path, registry=_resume_registry(tmp_path, ["sidefx.a", "sidefx.b"])
    )
    assert handle.status == "done"
    # 'b' fired and ran EXACTLY once — not zero (lost), not twice (double
    # counted by the H8 replay).
    assert (tmp_path / "sidefx.log").read_text() == "a\nb\n"
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("a", "ok"), ("b", "ok")]
    run = await store.get_run(run_id)
    assert run is not None
    # Phase 2.1: fires are rows, unique per (run_id, from_execution_seq,
    # edge_index) — the replay re-evaluating a's edges (seq guard skips
    # nothing since b never durably began) re-derives the SAME fire,
    # which is now a structural no-op insert, not a counter bump: exactly
    # one row for a->b, not "at least one" — PLUS the row for b's own
    # (freshly-run) fire to the `done` sentinel: `_fire_edges` stages
    # that into `pending_fires` before its terminal-sentinel check runs,
    # so it is persisted by b's own `complete_execution` like any other
    # fire, terminal or not — a terminal-sentinel fire IS legitimately
    # recorded.
    assert (await store.edge_fire_counts(run_id)) == {"a->b[0]": 1, "b->done[1]": 1}


# ---------------------------------------------------------------------------
#  6. mid_fan_out — two "all"-mode siblings genuinely in flight together.
# ---------------------------------------------------------------------------

_FAN_OUT_DOC = {
    "workflow": "kill9-fan-out",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "b1", "type": "action", "action": "sidefx.slow1"},
        {"id": "b2", "type": "action", "action": "sidefx.slow2"},
    ],
    # b1 -> done AND b2 -> done: the natural shape (each fan-out branch
    # finishes on its own). Before fix/phase2-fanout-sibling-exactly-once
    # (PR #67, landed on the rebase this file went through), the engine
    # had no AND-join (ARCHITECTURE §4's "OR-join with coalescing"), so
    # the FIRST sibling to reach a terminal sentinel set `rs.terminal`
    # and `_finalize` CANCELLED every other still-in-flight task
    # unconditionally — even one that had already issued its action's
    # side effect. #67 fixed this: `_finalize` now partitions in-flight
    # siblings into not-yet-issued (safe to cancel) and issued (given a
    # bounded wait for their own durable write instead). This scenario
    # now exercises exactly that on RESUME: b1/b2 are both re-scheduled
    # fresh, one of them wins the race to fire its `-> done` edge first,
    # and the fix's bounded wait is what keeps the other from being cut
    # off mid-write.
    "edges": [
        {"from": "a", "to": "b1"},
        {"from": "a", "to": "b2"},
        {"from": "b1", "to": "done"},
        {"from": "b2", "to": "done"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}

_FAN_OUT_BODY = textwrap.dedent(
    """
    async def main():
        reg = ActionRegistry()

        async def a(ctx, args):
            _write("a")
            return {}

        def mk_slow(n):
            async def fn(ctx, args):
                (work / f"marker-{n}").touch()
                await asyncio.sleep(30)  # parent SIGKILLs us here
                _write(n)
                return {}
            return fn

        reg.register("sidefx.a", a, idempotency=Idempotency.RETRY_SAFE)
        reg.register("sidefx.slow1", mk_slow("b1"), idempotency=Idempotency.RETRY_SAFE)
        reg.register("sidefx.slow2", mk_slow("b2"), idempotency=Idempotency.RETRY_SAFE)

        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=reg, stage_runner=None,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


def _wait_both_markers_then_kill(proc: subprocess.Popen[bytes], m1: Path, m2: Path, *, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not (m1.exists() and m2.exists()):
        if time.monotonic() > deadline:
            proc.kill()
            out, err = proc.communicate(timeout=10)
            raise AssertionError(f"driver never reached both markers:\n{err.decode()[-2000:]}")
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError(f"driver exited early:\n{err.decode()[-2000:]}")
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=10)


async def test_kill9_mid_fan_out_no_successor_lost(tmp_path: Path) -> None:
    """PR #67's `_settle_siblings` fix closed the window where the FIRST
    sibling to finish cancelled every other in-flight sibling outright,
    even one that had already issued its side effect. Exercising this
    scenario with two REAL siblings racing to completion (real `->done`
    edges on both, once #67 made that the natural design) found a
    narrower, later regression in that same mechanism: `rs.
    issued_actions` was popped the instant `_execute_action`'s own
    `journal_complete` succeeded, before `_run_node` made its OWN
    `complete_execution` write — so a sibling that had FULLY finished its
    side effect and journal, but not yet that last write, was still
    misclassified 'not issued' and cancelled outright. Fixed by PR #69
    (fix/phase2-engine-replay-settle-regressions): the pop moved to right
    after `_run_node`'s own `complete_execution` lands."""
    proc = _launch(tmp_path, _FAN_OUT_DOC, _FAN_OUT_BODY)
    _wait_both_markers_then_kill(proc, tmp_path / "marker-b1", tmp_path / "marker-b2")
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    reg = ActionRegistry()
    sidefx = tmp_path / "sidefx.log"

    def _mk(name: str) -> Any:
        async def fn(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
            with sidefx.open("a") as f:
                f.write(name + "\n")
            return {}

        return fn

    reg.register("sidefx.a", _mk("a"), idempotency=Idempotency.RETRY_SAFE)
    reg.register("sidefx.slow1", _mk("b1"), idempotency=Idempotency.RETRY_SAFE)
    reg.register("sidefx.slow2", _mk("b2"), idempotency=Idempotency.RETRY_SAFE)

    store, run_id, handle = await _resume(tmp_path, registry=reg)
    # PR #67 (_settle_siblings): whichever of b1/b2 fires its `-> done`
    # edge first sets the run terminal; the OTHER — already re-scheduled
    # and, being a fast in-memory write here, very likely to have issued
    # (or even finished) its own action by then — gets a bounded wait
    # instead of being cancelled outright. The run reaches a clean "done",
    # not "escalated" (which would mean the bounded wait expired) and not
    # "failed: stalled" (the pre-#67 workaround this test used to need).
    assert handle.status == "done", (handle.status, handle.reason)
    log_lines = (tmp_path / "sidefx.log").read_text().splitlines()
    # 'a' already had its one write from the crashed attempt; b1/b2 each
    # get EXACTLY one write from the resumed attempt — neither lost, neither
    # duplicated.
    assert log_lines.count("a") == 1
    assert log_lines.count("b1") == 1
    assert log_lines.count("b2") == 1
    rows = await store.list_executions(run_id)
    assert {r.node_id for r in rows} == {"a", "b1", "b2"}
    assert all(r.status == "ok" for r in rows), [(r.node_id, r.seq, r.status, r.error) for r in rows]
    assert len({r.seq for r in rows}) == 3  # no seq reused across nodes


# ---------------------------------------------------------------------------
#  7. while_parked — crash after the run has legitimately parked on an
#     open timer. Nothing "in danger": durable state already reflects the
#     park; resume (forced) just completes the timer and the rest.
# ---------------------------------------------------------------------------

_WHILE_PARKED_DOC = {
    "workflow": "kill9-while-parked",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "nap", "type": "timer", "duration": "5s"},
        {"id": "b", "type": "action", "action": "sidefx.b"},
    ],
    "edges": [
        {"from": "a", "to": "nap"},
        {"from": "nap", "to": "b"},
        {"from": "b", "to": "done"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}

_WHILE_PARKED_BODY = textwrap.dedent(
    """
    def build_registry():
        reg = ActionRegistry()
        for name in ("sidefx.a", "sidefx.b"):
            def make(n):
                async def fn(ctx, args):
                    _write(n.split(".")[1])
                    return {}
                return fn
            reg.register(name, make(name), idempotency=Idempotency.RETRY_SAFE)
        return reg

    async def main():
        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store, registry=build_registry(), stage_runner=None,
            agent_resolver=lambda n, p: None, sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        handle = await engine.execute(run_id)
        assert handle.status == "parked", handle.status
        (work / "marker").touch()
        await asyncio.sleep(30)  # parent SIGKILLs an already-parked process

    asyncio.run(main())
    """
)


async def test_kill9_while_parked_resumes_and_completes(tmp_path: Path) -> None:
    proc = _launch(tmp_path, _WHILE_PARKED_DOC, _WHILE_PARKED_BODY)
    _wait_marker_then_kill(proc, tmp_path / "marker")
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    store, run_id, handle = await _resume(
        tmp_path, registry=_resume_registry(tmp_path, ["sidefx.a", "sidefx.b"]), force=True
    )
    assert handle.status == "done"
    assert (tmp_path / "sidefx.log").read_text() == "a\nb\n"
    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [("a", "ok"), ("nap", "ok"), ("b", "ok")]
