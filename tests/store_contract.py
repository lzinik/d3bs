"""Backend-agnostic WorkflowStore contract tests.

Every store backend (SQLite today, Postgres in Phase 5) must pass this
mixin verbatim: subclass it as ``class TestXxxStoreContract(
StoreContractMixin)`` and provide a ``store`` fixture. Behavior
divergence between backends is a red build, not a hosted-only surprise.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from d3bs.core.workflow.store_protocol import WorkflowStore


async def _mk_run(store: WorkflowStore, run_id: str = "r1") -> str:
    await store.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger={"mr_id": "42"}
    )
    return run_id


class StoreContractMixin:
    async def test_create_get_run_round_trip(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        run = await store.get_run("r1")
        assert run is not None
        assert run.status == "running"
        assert run.trigger == {"mr_id": "42"}
        assert run.edge_fires == {}
        assert run.wake_at is None
        assert await store.get_run("ghost") is None

    async def test_set_status_and_edge_fires(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.set_run_status("r1", "escalated", reason="limit_breached:max_duration")
        await store.set_edge_fires("r1", {"validate->implement[12]": 2})
        run = await store.get_run("r1")
        assert run is not None
        assert run.status == "escalated"
        assert run.status_reason == "limit_breached:max_duration"
        assert run.edge_fires == {"validate->implement[12]": 2}

    async def test_seq_monotonic_per_run(self, store: WorkflowStore) -> None:
        # The CONTRACT is monotonically-increasing per run — gaps are
        # fine, reuse is not. (SQLite restarts each run at 1; Postgres
        # draws from a global sequence. Both satisfy this.)
        await _mk_run(store, "r1")
        await _mk_run(store, "r2")
        a1 = await store.begin_execution(run_id="r1", node_id="a", node_kind="action")
        a2 = await store.begin_execution(run_id="r1", node_id="b", node_kind="agent")
        b1 = await store.begin_execution(run_id="r2", node_id="a", node_kind="action")
        b2 = await store.begin_execution(run_id="r2", node_id="b", node_kind="action")
        assert a2 > a1 >= 1
        assert b2 > b1 >= 1

    async def test_frontier_and_channels_derivation(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(run_id="r1", node_id="a", node_kind="action")
        s2 = await store.begin_execution(run_id="r1", node_id="b", node_kind="agent")
        assert [e.seq for e in await store.frontier("r1")] == [s1, s2]

        await store.complete_execution("r1", s1, status="ok", outputs={"x": 1})
        frontier = await store.frontier("r1")
        assert [e.seq for e in frontier] == [s2]

        # channel = latest completed row per node: re-run node a
        s3 = await store.begin_execution(run_id="r1", node_id="a", node_kind="action", attempt=1)
        await store.complete_execution("r1", s3, status="failed", error="boom")
        channels = await store.channels("r1")
        assert channels["a"].status == "failed"
        assert channels["a"].seq == s3
        assert "b" not in channels  # still in flight

    async def test_counts_llm_only_counts_agent_kind(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(run_id="r1", node_id="ag", node_kind="agent", attempt=1)
        await store.update_execution_attempt("r1", s1, 3)  # retried twice
        await store.begin_execution(run_id="r1", node_id="rn", node_kind="runner")
        await store.begin_execution(run_id="r1", node_id="ac", node_kind="action")
        counts = await store.counts("r1")
        assert counts["node_executions"] == 3
        assert counts["llm_calls"] == 3  # agent attempts only; runner/action excluded

    async def test_refresh_run_wake_is_min_of_open_timers(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        now = datetime.now(UTC)
        late = now + timedelta(minutes=10)
        soon = now + timedelta(minutes=1)
        await store.begin_execution(run_id="r1", node_id="t1", node_kind="timer", wake_at=late)
        s2 = await store.begin_execution(run_id="r1", node_id="t2", node_kind="timer", wake_at=soon)
        wake = await store.refresh_run_wake("r1")
        assert wake == soon

        # completing the soon timer clears its wake_at; min moves to `late`
        await store.complete_execution("r1", s2, status="ok", outputs={})
        wake = await store.refresh_run_wake("r1")
        assert wake == late

    async def test_list_due_only_parked_and_due(self, store: WorkflowStore) -> None:
        now = datetime.now(UTC)
        for rid, delta, status in (
            ("due", -60, "parked"),
            ("future", +600, "parked"),
            ("running", -60, "running"),
        ):
            await _mk_run(store, rid)
            await store.begin_execution(
                run_id=rid, node_id="t", node_kind="timer", wake_at=now + timedelta(seconds=delta)
            )
            await store.refresh_run_wake(rid)
            await store.set_run_status(rid, status)  # type: ignore[arg-type]
        due = await store.list_due(now=now)
        assert [r.run_id for r in due] == ["due"]
        parked = await store.list_parked()
        assert {r.run_id for r in parked} == {"due", "future"}

    async def test_journal_pending_done_round_trip(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.journal_begin(run_id="r1", idem_key="open_mr:3", exec_seq=3, action="gitlab.create_mr")
        row = await store.journal_get("r1", "open_mr:3")
        assert row is not None and row.status == "pending" and row.result is None

        await store.journal_complete(
            run_id="r1", idem_key="open_mr:3", status="done", result={"mr_id": "7"}
        )
        row = await store.journal_get("r1", "open_mr:3")
        assert row is not None and row.status == "done"
        assert row.result == {"mr_id": "7"}

    async def test_journal_retry_overwrites_pending(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.journal_begin(run_id="r1", idem_key="k:1", exec_seq=1, action="a.b")
        await store.journal_complete(run_id="r1", idem_key="k:1", status="failed")
        # node retry re-begins under the same idem_key
        await store.journal_begin(run_id="r1", idem_key="k:1", exec_seq=1, action="a.b")
        row = await store.journal_get("r1", "k:1")
        assert row is not None and row.status == "pending"
        assert await store.journal_get("r1", "ghost") is None

    async def test_executions_listing_order_and_limit(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        for node in ("a", "b", "c"):
            await store.begin_execution(run_id="r1", node_id=node, node_kind="action")
        rows = await store.list_executions("r1")
        assert [r.node_id for r in rows] == ["a", "b", "c"]
        assert len(await store.list_executions("r1", limit=2)) == 2

    async def test_list_runs_filters_and_offset(self, store: WorkflowStore) -> None:
        for i, (wf, status) in enumerate(
            [("alpha", "done"), ("alpha", "running"), ("beta", "done"), ("beta", "failed")]
        ):
            rid = f"r{i}"
            await store.create_run(run_id=rid, workflow_name=wf, doc_json="{}", trigger={})
            await store.set_run_status(rid, status)  # type: ignore[arg-type]

        assert {r.run_id for r in await store.list_runs(status="done")} == {"r0", "r2"}
        assert {r.run_id for r in await store.list_runs(workflow="beta")} == {"r2", "r3"}
        assert [r.run_id for r in await store.list_runs(workflow="beta", status="failed")] == ["r3"]
        assert await store.list_runs(workflow="ghost") == []

        everything = await store.list_runs(limit=100)
        assert len(everything) == 4
        # offset pages through the same ordering
        page1 = await store.list_runs(limit=2, offset=0)
        page2 = await store.list_runs(limit=2, offset=2)
        assert [r.run_id for r in page1 + page2] == [r.run_id for r in everything]

    async def test_run_status_counts(self, store: WorkflowStore) -> None:
        assert await store.run_status_counts() == {}
        for i, status in enumerate(["done", "done", "parked", "failed"]):
            rid = f"c{i}"
            await store.create_run(run_id=rid, workflow_name="wf", doc_json="{}", trigger={})
            await store.set_run_status(rid, status)  # type: ignore[arg-type]
        assert await store.run_status_counts() == {"done": 2, "parked": 1, "failed": 1}

    async def test_workflows_crud_round_trip(self, store: WorkflowStore) -> None:
        from d3bs.core.workflow.store import WorkflowRow

        assert await store.get_workflow("wf") is None
        assert await store.list_workflows() == []

        await store.put_workflow("wf", "workflow: wf\n")
        row = await store.get_workflow("wf")
        assert isinstance(row, WorkflowRow)
        assert row.yaml == "workflow: wf\n" and row.layout is None

        # yaml-only upsert keeps the stored layout
        assert await store.put_workflow_layout("wf", {"a": {"x": 1, "y": 2}})
        await store.put_workflow("wf", "workflow: wf  # v2\n")
        row = await store.get_workflow("wf")
        assert row is not None
        assert row.yaml == "workflow: wf  # v2\n"
        assert row.layout == {"a": {"x": 1, "y": 2}}

        # explicit layout on put replaces it
        await store.put_workflow("wf", row.yaml, layout={"a": {"x": 9, "y": 9}})
        row2 = await store.get_workflow("wf")
        assert row2 is not None and row2.layout == {"a": {"x": 9, "y": 9}}

        await store.put_workflow("other", "workflow: other\n")
        assert [w.name for w in await store.list_workflows()] == ["other", "wf"]

        assert await store.delete_workflow("wf") is True
        assert await store.delete_workflow("wf") is False
        assert await store.put_workflow_layout("ghost", {}) is False
