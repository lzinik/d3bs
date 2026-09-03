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
