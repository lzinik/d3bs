"""SIGKILL durability: crash mid-action, resume, assert exactly-once.

A driver subprocess runs a real engine against a tmp db file. The test
SIGKILLs it while an action is deliberately sleeping (journal row is
``pending``), then resumes in-process with the same action set and
asserts, per M13 / decision #8 idempotency class: RETRY_SAFE and
REPLAY_SAFE both re-run the interrupted action cleanly on resume (its
side effect appears exactly once — the crashed attempt never got to
write); NEVER_RERUN escalates instead, leaving the journal row
untouched for a human to check.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.workflow.actions import ActionContext, ActionRegistry, Idempotency
from d3bs.core.workflow.engine import WorkflowEngine
from d3bs.core.workflow.store import WorkflowStore

pytestmark = pytest.mark.slow

_DOC = {
    "workflow": "kill9",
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

_DRIVER = textwrap.dedent(
    """
    import asyncio, json, sys
    from pathlib import Path

    from d3bs.core.workflow.actions import ActionRegistry
    from d3bs.core.workflow.engine import WorkflowEngine
    from d3bs.core.workflow.schema import load_workflow_doc
    from d3bs.core.workflow.store import WorkflowStore

    work = Path(sys.argv[1])
    doc_dict = json.loads((work / "doc.json").read_text())

    def build_registry():
        reg = ActionRegistry()
        sidefx = work / "sidefx.log"

        async def write(ctx, args):
            with sidefx.open("a") as f:
                f.write("a\\n")
            return {}

        async def slow(ctx, args):
            (work / "slow-started").touch()
            await asyncio.sleep(30)          # parent SIGKILLs us here
            with sidefx.open("a") as f:
                f.write("slow\\n")
            return {}

        async def write_b(ctx, args):
            with sidefx.open("a") as f:
                f.write("b\\n")
            return {}

        reg.register("sidefx.write", write, idempotent=True)
        reg.register("sidefx.slow", slow, idempotent=True)
        reg.register("sidefx.write_b", write_b, idempotent=True)
        return reg

    async def main():
        store = WorkflowStore(work / "wf.db")
        engine = WorkflowEngine(
            store=store,
            registry=build_registry(),
            stage_runner=None,          # no agent nodes in this doc
            agent_resolver=lambda n, p: None,
            sandbox_factory=lambda: None,
        )
        doc = load_workflow_doc(doc_dict)
        run_id = await engine.start_run(doc, {})
        (work / "run-id").write_text(run_id)
        await engine.execute(run_id)

    asyncio.run(main())
    """
)


def _registry(work: Path, *, slow_class: Idempotency) -> ActionRegistry:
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


def _crash_driver(work: Path) -> None:
    """Start the driver, SIGKILL it while the slow action is running."""
    import json

    (work / "doc.json").write_text(json.dumps(_DOC))
    driver = work / "driver.py"
    driver.write_text(_DRIVER)
    proc = subprocess.Popen(
        [sys.executable, str(driver), str(work)],
        cwd=work,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    marker = work / "slow-started"
    deadline = time.monotonic() + 30
    while not marker.exists():
        if time.monotonic() > deadline:
            proc.kill()
            out, err = proc.communicate(timeout=10)
            raise AssertionError(
                f"driver never reached the slow action:\n{err.decode()[-2000:]}"
            )
        if proc.poll() is not None:
            out, err = proc.communicate()
            raise AssertionError(f"driver exited early:\n{err.decode()[-2000:]}")
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=10)


async def _resume(work: Path, *, slow_class: Idempotency):
    store = WorkflowStore(work / "wf.db")
    engine = WorkflowEngine(
        store=store,
        registry=_registry(work, slow_class=slow_class),
        stage_runner=None,  # type: ignore[arg-type]
        agent_resolver=lambda n, p: None,
        sandbox_factory=lambda: None,  # type: ignore[arg-type, return-value]
    )
    run_id = (work / "run-id").read_text()
    handle = await engine.resume(run_id)
    return store, run_id, handle


@pytest.mark.parametrize("slow_class", [Idempotency.RETRY_SAFE, Idempotency.REPLAY_SAFE])
async def test_sigkill_mid_action_resume_exactly_once(
    tmp_path: Path, slow_class: Idempotency
) -> None:
    """M13 crash-resume matrix: both RETRY_SAFE and REPLAY_SAFE re-run
    an interrupted (`pending`) action cleanly on resume — the classes
    only differ in whether a blind IN-execution retry is allowed
    (`core/workflow/engine.py::_execute_with_retry`), not in this
    crash-resume behaviour."""
    await asyncio.to_thread(_crash_driver, tmp_path)

    # Crash state: 'a' journaled done + written; 'slow' journaled pending,
    # nothing written; 'b' never started.
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    store, run_id, handle = await _resume(tmp_path, slow_class=slow_class)
    assert handle.status == "done"
    # exactly-once: 'a' adopted from journal (NOT re-run), slow re-ran once,
    # b ran once.
    assert (tmp_path / "sidefx.log").read_text() == "a\nslow\nb\n"

    rows = await store.list_executions(run_id)
    assert [(r.node_id, r.status) for r in rows] == [
        ("a", "ok"),
        ("slow", "ok"),
        ("b", "ok"),
    ]
    # the interrupted row was reused, not duplicated
    assert [r.seq for r in rows] == [1, 2, 3]
    journal_a = await store.journal_get(run_id, "a:1")
    assert journal_a is not None and journal_a.status == "done"


async def test_sigkill_never_rerun_pending_escalates(tmp_path: Path) -> None:
    await asyncio.to_thread(_crash_driver, tmp_path)

    store, run_id, handle = await _resume(tmp_path, slow_class=Idempotency.NEVER_RERUN)
    assert handle.status == "escalated"
    assert handle.reason is not None and "non-idempotent" in handle.reason
    assert "never_rerun" in handle.reason
    assert "sidefx.slow" in handle.reason
    # nothing was re-executed
    assert (tmp_path / "sidefx.log").read_text() == "a\n"
    run = await store.get_run(run_id)
    assert run is not None and run.status == "escalated"
    # the pending journal row is left exactly as the crash left it — for
    # a human to check, not silently discarded or completed.
    journal_slow = await store.journal_get(run_id, "slow:2")
    assert journal_slow is not None and journal_slow.status == "pending"


# ---------------------------------------------------------------------------
#  Regressions found by PR #65's kill9 property-test parametrisation
#  (test/phase2-7-property-worker-coverage, tests/unit/test_workflow_kill9.py
#  rev with 7 scenarios). Both were landed there as
#  ``@pytest.mark.xfail(strict=True)`` with a full root-cause writeup on the
#  marker; copied here as PLAIN (passing) tests by
#  fix/phase2-engine-replay-settle-regressions, which fixes both in
#  engine.py. If/when PR #65 merges, its own copies of these two scenarios
#  should have their xfail markers removed instead of keeping this
#  duplicate pair — see that PR's module docstring.
# ---------------------------------------------------------------------------

_GENERAL_IMPORT_HEADER = textwrap.dedent(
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


def _launch_scenario(work: Path, doc: dict[str, Any], driver_body: str) -> subprocess.Popen[bytes]:
    import json

    (work / "doc.json").write_text(json.dumps(doc))
    driver = work / "driver.py"
    driver.write_text(_GENERAL_IMPORT_HEADER + driver_body)
    return subprocess.Popen(
        [sys.executable, str(driver), str(work)],
        cwd=work, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )


def _wait_for_marker_then_kill(
    proc: subprocess.Popen[bytes], marker: Path, *, timeout: float = 30
) -> None:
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


def _wait_for_both_markers_then_kill(
    proc: subprocess.Popen[bytes], m1: Path, m2: Path, *, timeout: float = 30
) -> None:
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


def _general_registry(work: Path, names: list[str]) -> ActionRegistry:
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


async def _resume_run(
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


# -- after_complete_before_fire: H8's own crash window, one step later --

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
    2.1/2.2 structural replay derives 'fired' from the fire row alone, so
    it never re-examined a's edges once the fire row existed. Fixed by
    `_replay_unfired_edges`'s second pass (`stranded_fire_targets`),
    which recovers a fire row whose target never got an execution row of
    its own, regardless of whether the source's OWN edges look
    'unfired'."""
    proc = _launch_scenario(tmp_path, _AFTER_COMPLETE_DOC, _AFTER_COMPLETE_BODY)
    _wait_for_marker_then_kill(proc, tmp_path / "marker")

    # 'a' completed and durably fired its edge; 'b' never got a row at all.
    assert (tmp_path / "sidefx.log").read_text() == "a\n"

    store, run_id, handle = await _resume_run(
        tmp_path, registry=_general_registry(tmp_path, ["sidefx.a", "sidefx.b"])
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
    # which is now a structural no-op insert, not a counter bump. Exactly
    # one row for a->b, not "at least one" — PLUS the row for b's own
    # (freshly-run) fire to the `done` sentinel: `_fire_edges` stages
    # that into `pending_fires` before its terminal-sentinel check runs
    # (engine.py), so it is persisted by b's own `complete_execution`
    # like any other fire, terminal or not.
    assert (await store.edge_fire_counts(run_id)) == {"a->b[0]": 1, "b->done[1]": 1}


# -- mid_fan_out: two "all"-mode siblings genuinely in flight together --

_FAN_OUT_DOC = {
    "workflow": "kill9-fan-out",
    "nodes": [
        {"id": "a", "type": "action", "action": "sidefx.a"},
        {"id": "b1", "type": "action", "action": "sidefx.slow1"},
        {"id": "b2", "type": "action", "action": "sidefx.slow2"},
    ],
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


async def test_kill9_mid_fan_out_no_successor_lost(tmp_path: Path) -> None:
    """PR #67's `_settle_siblings` fix closed the window where the FIRST
    sibling to finish cancelled every other in-flight sibling outright,
    even one that had already issued its side effect. This scenario
    exercises a narrower, later window in that same mechanism: `rs.
    issued_actions` used to be popped the instant `_execute_action`'s own
    `journal_complete` succeeded, before `_run_node` made its OWN
    `complete_execution` write — so a sibling that had FULLY finished its
    side effect and journal, but not yet that last write, was still
    misclassified 'not issued' and cancelled outright. Fixed by moving
    the pop to right after `_run_node`'s own `complete_execution` lands
    (engine.py, `_run_node`/`_execute_action`)."""
    proc = _launch_scenario(tmp_path, _FAN_OUT_DOC, _FAN_OUT_BODY)
    _wait_for_both_markers_then_kill(
        proc, tmp_path / "marker-b1", tmp_path / "marker-b2"
    )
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

    store, run_id, handle = await _resume_run(tmp_path, registry=reg)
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
