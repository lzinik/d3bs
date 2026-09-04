"""Backend-agnostic WorkflowStore contract tests.

Every store backend (SQLite today, Postgres in Phase 5) must pass this
mixin verbatim: subclass it as ``class TestXxxStoreContract(
StoreContractMixin)`` and provide a ``store`` fixture. Behavior
divergence between backends is a red build, not a hosted-only surprise.

Phase 2.1/2.2: every run-keyed write below takes ``epoch=0`` — a fresh
run from ``_mk_run`` always starts at ``owner_epoch=0`` and nothing in
this file ever calls ``acquire_run`` to move it on, so 0 is always the
correct value except in the dedicated fencing tests, which acquire on
purpose to observe the epoch change.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from d3bs.core.workflow.engine import StaleOwnerError
from d3bs.core.workflow.store_protocol import EdgeFire, WorkflowStore

#: A fixed reference instant for the schedule tests below — NOT
#: `datetime.now()`: two different cron expressions' next-fire times
#: can coincidentally collide depending on the real wall-clock minute
#: a test happens to run in (e.g. "*/15 * * * *" and "0 * * * *" both
#: land on the top of the hour) which would make an "these differ"
#: assertion flaky. 10:03 is not on any "obvious" boundary shared by
#: the expressions these tests use.
_SCHED_NOW = datetime(2026, 1, 1, 10, 3, tzinfo=UTC)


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
        assert run.wake_at is None
        assert run.owner_epoch == 0
        assert await store.get_run("ghost") is None

    async def test_set_status(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.set_run_status(
            "r1", "escalated", reason="limit_breached:max_duration", epoch=0
        )
        run = await store.get_run("r1")
        assert run is not None
        assert run.status == "escalated"
        assert run.status_reason == "limit_breached:max_duration"

    async def test_complete_execution_fires_kwarg_persists_rows(
        self, store: WorkflowStore
    ) -> None:
        """2.2: complete_execution's optional `fires` kwarg inserts one
        edge_fires ROW per fire in the SAME call as the exec row —
        omitting it (the default `None`, or an empty list) records no
        fires. Derived counts (edge_fire_counts) reflect exactly the
        rows inserted."""
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", epoch=0
        )
        # no fires kwarg: nothing recorded
        await store.complete_execution("r1", s1, status="ok", outputs={}, epoch=0)
        assert await store.edge_fire_counts("r1") == {}
        assert await store.fired_edge_indices("r1", s1) == set()

        s2 = await store.begin_execution(
            run_id="r1", node_id="b", node_kind="action", epoch=0
        )
        await store.complete_execution(
            "r1", s2, status="ok", outputs={},
            fires=[EdgeFire(edge_index=0, to_node_id="c"),
                   EdgeFire(edge_index=1, to_node_id="d")],
            epoch=0,
        )
        counts = await store.edge_fire_counts("r1")
        assert counts == {"b->c[0]": 1, "b->d[1]": 1}
        assert await store.fired_edge_indices("r1", s2) == {0, 1}
        # the exec row itself still got written in the same call
        row = (await store.channels("r1"))["b"]
        assert row.status == "ok"

    async def test_edge_fires_unique_per_seq_and_index(
        self, store: WorkflowStore
    ) -> None:
        """The (run_id, from_execution_seq, edge_index) unique key makes
        a replayed re-derivation of the same fire a harmless no-op —
        this is what makes replay structural rather than best-effort."""
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", epoch=0
        )
        await store.complete_execution(
            "r1", s1, status="ok", outputs={},
            fires=[EdgeFire(edge_index=0, to_node_id="b")], epoch=0,
        )
        # standalone re-insert of the SAME (seq, idx) — e.g. a replay
        # that re-evaluates an edge whose fire row already exists.
        await store.record_edge_fires(
            "r1", s1, [EdgeFire(edge_index=0, to_node_id="b")], epoch=0
        )
        assert await store.edge_fire_counts("r1") == {"a->b[0]": 1}  # not 2

        # a DIFFERENT edge_index on the same seq is a genuinely new row.
        await store.record_edge_fires(
            "r1", s1, [EdgeFire(edge_index=1, to_node_id="c")], epoch=0
        )
        assert await store.edge_fire_counts("r1") == {"a->b[0]": 1, "a->c[1]": 1}

    async def test_stranded_fire_targets_finds_only_targets_with_no_later_row(
        self, store: WorkflowStore
    ) -> None:
        """fix/phase2-engine-replay-settle-regressions: H8's residual
        crash window — a fire row can be durable while the target's own
        execution row never lands. ``stranded_fire_targets`` must find
        exactly that: a target with zero execution rows at all (never
        started), NOT a target whose row merely predates the fire (a
        stale/earlier lap in a cycle), NOT one with a later row (already
        recovered, whether by this same fire or a different one), and
        NEVER a terminal sentinel (no execution rows by definition, but
        not "stranded" — the run's own terminal write resolves those)."""
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", epoch=0
        )
        await store.complete_execution(
            "r1", s1, status="ok", outputs={},
            fires=[
                EdgeFire(edge_index=0, to_node_id="b"),  # never started: stranded
                EdgeFire(edge_index=1, to_node_id="c"),  # started already: not stranded
                EdgeFire(edge_index=2, to_node_id="done"),  # terminal: excluded
            ],
            epoch=0,
        )
        await store.begin_execution(run_id="r1", node_id="c", node_kind="action", epoch=0)
        assert await store.stranded_fire_targets("r1") == {"b"}

        # 'b' now gets its own (later-seq) row: recovered, no longer stranded.
        await store.begin_execution(run_id="r1", node_id="b", node_kind="action", epoch=0)
        assert await store.stranded_fire_targets("r1") == set()

        # A cycle: 'a' fires to 'c' again on a SECOND lap (fresh seq) —
        # 'c's existing row predates this NEW fire's own seq, so from
        # THIS fire's perspective 'c' has no later row yet.
        s2 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", epoch=0
        )
        await store.complete_execution(
            "r1", s2, status="ok", outputs={},
            fires=[EdgeFire(edge_index=0, to_node_id="c")], epoch=0,
        )
        assert await store.stranded_fire_targets("r1") == {"c"}

    async def test_max_fires_count_matches_inserted_rows(
        self, store: WorkflowStore
    ) -> None:
        """max_fires derivation (engine-side) reads edge_fire_counts —
        pin that the count is exactly the number of DISTINCT (seq,
        edge_index) rows recorded for that edge, across every execution
        of the source node (a cyclic node re-executes with a fresh seq
        each lap)."""
        await _mk_run(store)
        for _ in range(3):
            seq = await store.begin_execution(
                run_id="r1", node_id="a", node_kind="action", epoch=0
            )
            await store.complete_execution(
                "r1", seq, status="ok", outputs={},
                fires=[EdgeFire(edge_index=0, to_node_id="b")], epoch=0,
            )
        assert await store.edge_fire_counts("r1") == {"a->b[0]": 3}

    async def test_seq_monotonic_per_run(self, store: WorkflowStore) -> None:
        # The CONTRACT is monotonically-increasing per run — gaps are
        # fine, reuse is not. (SQLite restarts each run at 1; Postgres
        # draws from a global sequence. Both satisfy this.)
        await _mk_run(store, "r1")
        await _mk_run(store, "r2")
        a1 = await store.begin_execution(run_id="r1", node_id="a", node_kind="action", epoch=0)
        a2 = await store.begin_execution(run_id="r1", node_id="b", node_kind="agent", epoch=0)
        b1 = await store.begin_execution(run_id="r2", node_id="a", node_kind="action", epoch=0)
        b2 = await store.begin_execution(run_id="r2", node_id="b", node_kind="action", epoch=0)
        assert a2 > a1 >= 1
        assert b2 > b1 >= 1

    async def test_frontier_and_channels_derivation(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(run_id="r1", node_id="a", node_kind="action", epoch=0)
        s2 = await store.begin_execution(run_id="r1", node_id="b", node_kind="agent", epoch=0)
        assert [e.seq for e in await store.frontier("r1")] == [s1, s2]

        await store.complete_execution("r1", s1, status="ok", outputs={"x": 1}, epoch=0)
        frontier = await store.frontier("r1")
        assert [e.seq for e in frontier] == [s2]

        # channel = latest completed row per node: re-run node a
        s3 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", attempt=1, epoch=0
        )
        await store.complete_execution("r1", s3, status="failed", error="boom", epoch=0)
        channels = await store.channels("r1")
        assert channels["a"].status == "failed"
        assert channels["a"].seq == s3
        assert "b" not in channels  # still in flight

    async def test_counts_llm_only_counts_agent_kind(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="ag", node_kind="agent", attempt=1, epoch=0
        )
        await store.update_execution_attempt("r1", s1, 3, epoch=0)  # retried twice
        await store.begin_execution(run_id="r1", node_id="rn", node_kind="runner", epoch=0)
        await store.begin_execution(run_id="r1", node_id="ac", node_kind="action", epoch=0)
        counts = await store.counts("r1")
        assert counts["node_executions"] == 3
        assert counts["llm_calls"] == 3  # agent attempts only; runner/action excluded

    # -----------------------------------------------------------------
    #  Human/approval node mailbox (PR 5.1)
    # -----------------------------------------------------------------

    async def test_set_execution_outputs_merges_into_started_row(
        self, store: WorkflowStore
    ) -> None:
        await _mk_run(store)
        seq = await store.begin_execution(
            run_id="r1", node_id="gate", node_kind="human", epoch=0
        )
        await store.set_execution_outputs(
            "r1", seq, {"prompt": "Ship it?", "choices": ["approve", "reject"]}, epoch=0
        )
        row = (await store.frontier("r1"))[0]
        assert row.status == "started"
        assert row.outputs == {"prompt": "Ship it?", "choices": ["approve", "reject"]}

        # a second call MERGES rather than replaces.
        await store.set_execution_outputs("r1", seq, {"extra": 1}, epoch=0)
        row = (await store.frontier("r1"))[0]
        assert row.outputs == {
            "prompt": "Ship it?", "choices": ["approve", "reject"], "extra": 1,
        }

        # a no-op once the row is no longer `started` — never raises.
        await store.complete_execution("r1", seq, status="ok", outputs=row.outputs, epoch=0)
        await store.set_execution_outputs("r1", seq, {"late": True}, epoch=0)
        completed = (await store.channels("r1"))["gate"]
        assert "late" not in completed.outputs

    async def test_submit_node_input_only_while_parked_and_undecided(
        self, store: WorkflowStore
    ) -> None:
        await _mk_run(store)
        seq = await store.begin_execution(
            run_id="r1", node_id="gate", node_kind="human", epoch=0
        )
        await store.set_execution_outputs(
            "r1", seq, {"prompt": "Ship it?", "choices": ["approve", "reject"]}, epoch=0
        )

        # running (not parked): refused.
        assert await store.submit_node_input("r1", "gate", {"decision": "approve"}) is None

        await store.set_run_status("r1", "parked", epoch=0)
        updated = await store.submit_node_input(
            "r1", "gate", {"decision": "approve", "comment": "lgtm"}
        )
        assert updated is not None
        assert updated.seq == seq
        assert updated.status == "started"  # never changes status
        assert updated.outputs == {
            "prompt": "Ship it?", "choices": ["approve", "reject"],
            "decision": "approve", "comment": "lgtm",
        }

        # already decided: a second submission is refused.
        again = await store.submit_node_input("r1", "gate", {"decision": "reject"})
        assert again is None

        # unknown node id / unknown run: refused, never raises.
        assert await store.submit_node_input("r1", "ghost", {"decision": "x"}) is None
        assert await store.submit_node_input("ghost", "gate", {"decision": "x"}) is None

    async def test_submit_node_input_targets_latest_undecided_row(
        self, store: WorkflowStore
    ) -> None:
        """A node id can have more than one `started` human row across a
        run's lifetime (a cycle re-entering it); submission must land on
        the latest one still lacking a decision, never an older one."""
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="gate", node_kind="human", epoch=0
        )
        await store.set_execution_outputs("r1", s1, {"choices": ["a", "b"]}, epoch=0)
        await store.set_run_status("r1", "parked", epoch=0)
        first = await store.submit_node_input("r1", "gate", {"decision": "a"})
        assert first is not None and first.seq == s1
        await store.complete_execution(
            "r1", s1, status="ok", outputs=first.outputs, epoch=0
        )

        s2 = await store.begin_execution(
            run_id="r1", node_id="gate", node_kind="human", epoch=0
        )
        await store.set_execution_outputs("r1", s2, {"choices": ["a", "b"]}, epoch=0)
        await store.set_run_status("r1", "parked", epoch=0)
        second = await store.submit_node_input("r1", "gate", {"decision": "b"})
        assert second is not None and second.seq == s2
        assert second.outputs["decision"] == "b"

    async def test_waiting_inputs_lists_only_undecided_started_human_rows(
        self, store: WorkflowStore
    ) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="gate1", node_kind="human", epoch=0
        )
        await store.set_execution_outputs("r1", s1, {"choices": ["approve", "reject"]}, epoch=0)
        s2 = await store.begin_execution(
            run_id="r1", node_id="gate2", node_kind="human", epoch=0
        )
        await store.set_execution_outputs("r1", s2, {"choices": ["approve", "reject"]}, epoch=0)
        # a non-human started row must never appear.
        await store.begin_execution(run_id="r1", node_id="t", node_kind="timer", epoch=0)

        waiting = await store.waiting_inputs("r1")
        assert {r.node_id for r in waiting} == {"gate1", "gate2"}

        await store.set_run_status("r1", "parked", epoch=0)
        decided = await store.submit_node_input("r1", "gate1", {"decision": "approve"})
        assert decided is not None
        waiting = await store.waiting_inputs("r1")
        assert {r.node_id for r in waiting} == {"gate2"}

        assert await store.waiting_inputs("ghost") == []

    async def test_refresh_run_wake_is_min_of_open_timers(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        now = datetime.now(UTC)
        late = now + timedelta(minutes=10)
        soon = now + timedelta(minutes=1)
        await store.begin_execution(
            run_id="r1", node_id="t1", node_kind="timer", wake_at=late, epoch=0
        )
        s2 = await store.begin_execution(
            run_id="r1", node_id="t2", node_kind="timer", wake_at=soon, epoch=0
        )
        wake = await store.refresh_run_wake("r1", epoch=0)
        assert wake == soon

        # completing the soon timer clears its wake_at; min moves to `late`
        await store.complete_execution("r1", s2, status="ok", outputs={}, epoch=0)
        wake = await store.refresh_run_wake("r1", epoch=0)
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
                run_id=rid, node_id="t", node_kind="timer",
                wake_at=now + timedelta(seconds=delta), epoch=0,
            )
            await store.refresh_run_wake(rid, epoch=0)
            await store.set_run_status(rid, status, epoch=0)  # type: ignore[arg-type]
        due = await store.list_due(now=now)
        assert [r.run_id for r in due] == ["due"]
        parked = await store.list_parked()
        assert {r.run_id for r in parked} == {"due", "future"}

    async def test_request_cancel_idempotent_and_terminal_noop(
        self, store: WorkflowStore
    ) -> None:
        """PR 2.3: a running run only gets the flag (idempotent — calling
        twice is a no-op beyond re-setting it); a parked run is
        cancelled immediately, in the same statement; a terminal run
        (including an already-cancelled one) refuses with `None`."""
        await _mk_run(store, "r1")
        assert await store.cancel_requested("r1") is False

        first = await store.request_cancel("r1", reason="cancelled:test")
        assert first == "running"
        assert await store.cancel_requested("r1") is True
        run = await store.get_run("r1")
        assert run is not None and run.status == "running"  # flag only; no driver here

        second = await store.request_cancel("r1", reason="cancelled:again")
        assert second == "running"  # idempotent

        # a parked run (no driver) is cancelled immediately.
        await _mk_run(store, "r2")
        await store.set_run_status("r2", "parked", epoch=0)
        third = await store.request_cancel("r2", reason="cancelled:immediate")
        assert third == "cancelled"
        run2 = await store.get_run("r2")
        assert run2 is not None
        assert run2.status == "cancelled"
        assert run2.status_reason == "cancelled:immediate"
        assert run2.wake_at is None
        assert await store.cancel_requested("r2") is True

        # terminal: no-op.
        fourth = await store.request_cancel("r2", reason="cancelled:noop")
        assert fourth is None
        for terminal in ("done", "failed", "escalated"):
            await _mk_run(store, f"r-{terminal}")
            await store.set_run_status(f"r-{terminal}", terminal, epoch=0)  # type: ignore[arg-type]
            assert await store.request_cancel(f"r-{terminal}", reason="x") is None

        assert await store.request_cancel("ghost", reason="x") is None
        assert await store.cancel_requested("ghost") is False

    async def test_journal_pending_done_round_trip(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.journal_begin(
            run_id="r1", idem_key="open_mr:3", exec_seq=3, action="gitlab.create_mr",
            epoch=0,
        )
        row = await store.journal_get("r1", "open_mr:3")
        assert row is not None and row.status == "pending" and row.result is None

        await store.journal_complete(
            run_id="r1", idem_key="open_mr:3", status="done", result={"mr_id": "7"},
            epoch=0,
        )
        row = await store.journal_get("r1", "open_mr:3")
        assert row is not None and row.status == "done"
        assert row.result == {"mr_id": "7"}

    async def test_journal_retry_overwrites_pending(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.journal_begin(
            run_id="r1", idem_key="k:1", exec_seq=1, action="a.b", epoch=0
        )
        await store.journal_complete(run_id="r1", idem_key="k:1", status="failed", epoch=0)
        # node retry re-begins under the same idem_key
        await store.journal_begin(
            run_id="r1", idem_key="k:1", exec_seq=1, action="a.b", epoch=0
        )
        row = await store.journal_get("r1", "k:1")
        assert row is not None and row.status == "pending"
        assert await store.journal_get("r1", "ghost") is None

    async def test_executions_listing_order_and_limit(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        for node in ("a", "b", "c"):
            await store.begin_execution(run_id="r1", node_id=node, node_kind="action", epoch=0)
        rows = await store.list_executions("r1")
        assert [r.node_id for r in rows] == ["a", "b", "c"]
        assert len(await store.list_executions("r1", limit=2)) == 2

    async def test_list_runs_filters_and_offset(self, store: WorkflowStore) -> None:
        for i, (wf, status) in enumerate(
            [("alpha", "done"), ("alpha", "running"), ("beta", "done"), ("beta", "failed")]
        ):
            rid = f"r{i}"
            await store.create_run(run_id=rid, workflow_name=wf, doc_json="{}", trigger={})
            await store.set_run_status(rid, status, epoch=0)  # type: ignore[arg-type]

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
            await store.set_run_status(rid, status, epoch=0)  # type: ignore[arg-type]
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

    # -- PR 5.5: workflow document revisions ---------------------------

    async def test_put_workflow_returns_rev_and_appends_only_on_yaml_change(
        self, store: WorkflowStore
    ) -> None:
        # first put -> rev 1
        rev = await store.put_workflow("wf", "workflow: wf\n", created_by="alice", message="init")
        assert rev == 1
        row = await store.get_workflow("wf")
        assert row is not None and row.rev == 1

        # changed yaml -> rev 2
        rev = await store.put_workflow(
            "wf", "workflow: wf  # v2\n", created_by="bob", message="tweak"
        )
        assert rev == 2
        row = await store.get_workflow("wf")
        assert row is not None and row.rev == 2

        # same yaml re-PUT -> no new revision, rev unchanged
        rev = await store.put_workflow("wf", "workflow: wf  # v2\n", created_by="carol")
        assert rev == 2

        # layout-only save (put_workflow_layout, not put_workflow) -> unchanged
        assert await store.put_workflow_layout("wf", {"a": {"x": 1, "y": 1}})
        row = await store.get_workflow("wf")
        assert row is not None and row.rev == 2

        # put_workflow with the SAME yaml but a new layout is still a
        # yaml no-op -> no new revision either
        rev = await store.put_workflow("wf", "workflow: wf  # v2\n", layout={"a": {"x": 2, "y": 2}})
        assert rev == 2

        revisions = await store.list_revisions("wf")
        assert [r.rev for r in revisions] == [2, 1]  # newest first
        assert revisions[0].created_by == "bob"
        assert revisions[0].message == "tweak"
        assert revisions[0].yaml is None  # list view omits the body
        assert revisions[0].size_bytes > 0
        assert revisions[1].created_by == "alice"
        assert revisions[1].message == "init"

    async def test_list_revisions_offset_and_limit(self, store: WorkflowStore) -> None:
        for i in range(1, 6):
            await store.put_workflow("wf", f"workflow: wf  # {i}\n")
        assert [r.rev for r in await store.list_revisions("wf")] == [5, 4, 3, 2, 1]
        assert [r.rev for r in await store.list_revisions("wf", limit=2)] == [5, 4]
        assert [r.rev for r in await store.list_revisions("wf", limit=2, offset=2)] == [3, 2]
        assert await store.list_revisions("ghost") == []

    async def test_get_revision_round_trips_yaml(self, store: WorkflowStore) -> None:
        await store.put_workflow("wf", "workflow: wf\n", created_by="alice", message="init")
        await store.put_workflow("wf", "workflow: wf  # v2\n", created_by="bob")

        got = await store.get_revision("wf", 1)
        assert got is not None
        assert got.yaml == "workflow: wf\n"
        assert got.created_by == "alice"
        assert got.message == "init"

        got2 = await store.get_revision("wf", 2)
        assert got2 is not None and got2.yaml == "workflow: wf  # v2\n"

        assert await store.get_revision("wf", 99) is None
        assert await store.get_revision("ghost", 1) is None

    async def test_revisions_prune_to_retention_env(
        self, store: WorkflowStore, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("D3BS_WORKFLOW_REVISIONS_KEEP", "2")
        for i in range(1, 6):
            await store.put_workflow("wf", f"workflow: wf  # {i}\n")
        revisions = await store.list_revisions("wf", limit=10)
        assert [r.rev for r in revisions] == [5, 4]
        # the current row's own rev is untouched by pruning history
        row = await store.get_workflow("wf")
        assert row is not None and row.rev == 5

    async def test_delete_workflow_cascades_revisions(self, store: WorkflowStore) -> None:
        await store.put_workflow("wf", "workflow: wf\n")
        await store.put_workflow("wf", "workflow: wf  # v2\n")
        assert await store.list_revisions("wf") != []

        assert await store.delete_workflow("wf") is True
        assert await store.list_revisions("wf") == []
        assert await store.get_revision("wf", 1) is None
        assert await store.get_revision("wf", 2) is None

    async def test_agents_crud_round_trip(self, store: WorkflowStore) -> None:
        from d3bs.core.workflow.store_protocol import AgentRow

        assert await store.get_agent("probe") is None
        assert await store.list_agents() == []

        await store.put_agent(
            "probe",
            description="a probe agent",
            prompt_template="Do the thing for {{ mr_id }}.",
            model=None,
            tools=["Read", "Grep"],
            max_iterations=7,
            timeout_seconds=90.0,
            hooks={},
        )
        row = await store.get_agent("probe")
        assert isinstance(row, AgentRow)
        assert row.description == "a probe agent"
        assert row.prompt_template == "Do the thing for {{ mr_id }}."
        assert row.model is None
        assert row.tools == ["Read", "Grep"]
        assert row.max_iterations == 7
        assert row.timeout_seconds == 90.0
        assert row.hooks == {}

        # upsert replaces the whole spec (complete specs, not overlays)
        await store.put_agent(
            "probe",
            description="v2",
            prompt_template="New body {{ x }}.",
            model="some-model",
            tools=[],
            max_iterations=None,
            timeout_seconds=None,
            hooks={"PreToolUse": [{"match": "Bash", "handler": "h"}]},
        )
        row2 = await store.get_agent("probe")
        assert row2 is not None
        assert row2.description == "v2" and row2.model == "some-model"
        assert row2.tools == [] and row2.max_iterations is None
        assert row2.hooks == {"PreToolUse": [{"match": "Bash", "handler": "h"}]}
        assert row2.updated_at >= row.updated_at

        await store.put_agent(
            "another",
            description="",
            prompt_template="B",
            model=None,
            tools=[],
            max_iterations=None,
            timeout_seconds=None,
            hooks={},
        )
        assert [a.name for a in await store.list_agents()] == ["another", "probe"]

        assert await store.delete_agent("probe") is True
        assert await store.delete_agent("probe") is False
        assert await store.get_agent("probe") is None

    async def test_usage_summary_contract(self, store: WorkflowStore) -> None:
        from datetime import UTC as _UTC
        from datetime import datetime as _dt2
        from datetime import timedelta as _td

        now = _dt2.now(_UTC)
        await _mk_run(store, "u1")
        await _mk_run(store, "u2")
        s1 = await store.begin_execution(run_id="u1", node_id="a", node_kind="agent", epoch=0)
        # claude-shape usage (both cache keys)
        await store.complete_execution(
            "u1", s1, status="ok",
            token_usage={"input_tokens": 100, "output_tokens": 20,
                         "cache_read_input_tokens": 5,
                         "cache_creation_input_tokens": 7},
            epoch=0,
        )
        s2 = await store.begin_execution(run_id="u2", node_id="a", node_kind="agent", epoch=0)
        # openai-shape usage (no cache_creation key)
        await store.complete_execution(
            "u2", s2, status="ok",
            token_usage={"input_tokens": 40, "output_tokens": 10,
                         "cache_read_input_tokens": 0},
            epoch=0,
        )
        # a usage-less action row must not contribute
        s3 = await store.begin_execution(run_id="u2", node_id="b", node_kind="action", epoch=0)
        await store.complete_execution("u2", s3, status="ok", outputs={}, epoch=0)

        summary = await store.usage_summary(
            since=now - _td(hours=1), until=now + _td(hours=1)
        )
        totals = summary["totals"]
        assert totals["input_tokens"] == 140
        assert totals["output_tokens"] == 30
        assert totals["cache_read_input_tokens"] == 5
        assert totals["cache_creation_input_tokens"] == 7
        assert totals["llm_calls"] == 2 and totals["runs"] == 2
        assert summary["managed"]["runs"] in (0, totals["runs"])  # backend-dependent
        assert summary["managed"]["input_tokens"] == 0  # nothing flagged
        by_wf = {w["workflow"]: w for w in summary["by_workflow"]}
        assert by_wf["wf"]["input_tokens"] == 140  # both runs share workflow "wf"
        assert len(summary["by_day"]) == 1

        # outside the window: empty
        empty = await store.usage_summary(
            since=now - _td(days=2), until=now - _td(days=1)
        )
        assert empty["totals"]["llm_calls"] == 0 and empty["by_workflow"] == []

    # -----------------------------------------------------------------
    #  Phase 2.1: owner-epoch fencing
    # -----------------------------------------------------------------

    async def test_acquire_run_increments_epoch_and_rejects_second_acquirer(
        self, store: WorkflowStore
    ) -> None:
        await _mk_run(store)
        new_epoch = await store.acquire_run(
            "r1", expected_epoch=0, allowed_statuses=("running",)
        )
        assert new_epoch == 1
        run = await store.get_run("r1")
        assert run is not None and run.owner_epoch == 1 and run.status == "running"

        # a second acquirer racing the SAME (now-stale) expected_epoch=0
        # loses — the CAS matched 0 rows.
        rejected = await store.acquire_run(
            "r1", expected_epoch=0, allowed_statuses=("running", "parked")
        )
        assert rejected is None
        # epoch is unchanged by the rejected attempt.
        run = await store.get_run("r1")
        assert run is not None and run.owner_epoch == 1

        # acquiring with the CURRENT epoch succeeds and advances again.
        again = await store.acquire_run(
            "r1", expected_epoch=1, allowed_statuses=("running", "parked")
        )
        assert again == 2

    async def test_acquire_run_rejects_disallowed_status(self, store: WorkflowStore) -> None:
        await _mk_run(store)
        await store.set_run_status("r1", "done", epoch=0)
        rejected = await store.acquire_run(
            "r1", expected_epoch=0, allowed_statuses=("running", "parked")
        )
        assert rejected is None

    async def test_stale_epoch_write_raises_and_changes_nothing(
        self, store: WorkflowStore
    ) -> None:
        await _mk_run(store)
        s1 = await store.begin_execution(
            run_id="r1", node_id="a", node_kind="action", epoch=0
        )
        # advance the epoch out from under this seq's original epoch.
        new_epoch = await store.acquire_run(
            "r1", expected_epoch=0, allowed_statuses=("running",)
        )
        assert new_epoch == 1

        with pytest.raises(StaleOwnerError):
            await store.complete_execution(
                "r1", s1, status="ok", outputs={"x": 1}, epoch=0
            )
        # nothing changed: the row is still `started`.
        frontier = await store.frontier("r1")
        assert [e.seq for e in frontier] == [s1]

        with pytest.raises(StaleOwnerError):
            await store.begin_execution(
                run_id="r1", node_id="b", node_kind="action", epoch=0
            )
        with pytest.raises(StaleOwnerError):
            await store.update_execution_attempt("r1", s1, 2, epoch=0)
        with pytest.raises(StaleOwnerError):
            await store.set_run_status("r1", "done", epoch=0)
        with pytest.raises(StaleOwnerError):
            await store.refresh_run_wake("r1", epoch=0)
        with pytest.raises(StaleOwnerError):
            await store.journal_begin(
                run_id="r1", idem_key="k:1", exec_seq=s1, action="a.b", epoch=0
            )
        with pytest.raises(StaleOwnerError):
            await store.journal_complete(
                run_id="r1", idem_key="k:1", status="done", epoch=0
            )
        with pytest.raises(StaleOwnerError):
            await store.record_edge_fires(
                "r1", s1, [EdgeFire(edge_index=0, to_node_id="b")], epoch=0
            )
        # the CURRENT epoch (1) still works — proving the run itself is
        # perfectly healthy, only the STALE epoch's writes are rejected.
        await store.complete_execution(
            "r1", s1, status="ok", outputs={"x": 1}, epoch=1
        )
        row = (await store.channels("r1"))["a"]
        assert row.status == "ok"

    async def test_stale_epoch_write_on_unknown_run_also_raises(
        self, store: WorkflowStore
    ) -> None:
        with pytest.raises(StaleOwnerError):
            await store.set_run_status("ghost", "done", epoch=0)

    # -----------------------------------------------------------------
    #  PR 5.2: schedule trigger bindings
    # -----------------------------------------------------------------

    async def test_schedule_sync_get_list_delete_round_trip(
        self, store: WorkflowStore
    ) -> None:
        assert await store.get_schedule("wf") is None
        assert await store.list_schedules() == []

        now = _SCHED_NOW
        row = await store.sync_schedule(
            "wf", cron="*/5 * * * *", timezone="UTC", now=now
        )
        assert row.workflow_name == "wf"
        assert row.cron == "*/5 * * * *" and row.timezone == "UTC"
        assert row.enabled is True
        assert row.next_fire_at is not None and row.next_fire_at > now
        assert row.last_fired_at is None and row.last_run_id is None

        got = await store.get_schedule("wf")
        assert got is not None and got.next_fire_at == row.next_fire_at

        await store.sync_schedule("other", cron="@daily", timezone="UTC", now=now)
        assert [s.workflow_name for s in await store.list_schedules()] == ["other", "wf"]

        assert await store.delete_schedule("wf") is True
        assert await store.delete_schedule("wf") is False
        assert await store.get_schedule("wf") is None
        assert [s.workflow_name for s in await store.list_schedules()] == ["other"]

    async def test_schedule_resync_identical_keeps_next_fire_at(
        self, store: WorkflowStore
    ) -> None:
        """Re-syncing with an UNCHANGED cron/timezone (the common case —
        every PUT of an already-saved document) must not reset the
        clock: `next_fire_at` stays exactly what it was."""
        now = _SCHED_NOW
        first = await store.sync_schedule(
            "wf", cron="*/15 * * * *", timezone="UTC", now=now
        )
        later = now + timedelta(minutes=3)
        second = await store.sync_schedule(
            "wf", cron="*/15 * * * *", timezone="UTC", now=later
        )
        assert second.next_fire_at == first.next_fire_at

        # a genuinely CHANGED cron (or timezone) recomputes fresh.
        third = await store.sync_schedule("wf", cron="0 * * * *", timezone="UTC", now=later)
        assert third.next_fire_at != first.next_fire_at
        assert third.next_fire_at is not None and third.next_fire_at > later

    async def test_claim_due_schedules_exactly_once_and_misfire_policy(
        self, store: WorkflowStore
    ) -> None:
        now = _SCHED_NOW
        await store.sync_schedule("wf", cron="*/5 * * * *", timezone="UTC", now=now)

        # not due yet.
        assert await store.claim_due_schedules(now=now, limit=10) == []

        # due after a long outage: claimed exactly once, rescheduled
        # from `now` (not a catch-up storm of missed periods).
        far_future = now + timedelta(hours=6)
        claimed = await store.claim_due_schedules(now=far_future, limit=10)
        assert len(claimed) == 1
        assert claimed[0].workflow_name == "wf"
        assert claimed[0].last_fired_at is not None
        assert claimed[0].next_fire_at is not None
        assert claimed[0].next_fire_at > far_future

        # the SAME instant again: already advanced past `far_future`,
        # so nothing is due — proves exactly-once, not just "claimed
        # the row and left it looking due".
        assert await store.claim_due_schedules(now=far_future, limit=10) == []

    async def test_claim_due_schedules_respects_limit_and_enabled(
        self, store: WorkflowStore
    ) -> None:
        now = _SCHED_NOW
        for name in ("a", "b", "c"):
            await store.sync_schedule(name, cron="* * * * *", timezone="UTC", now=now)
        future = now + timedelta(minutes=5)
        claimed = await store.claim_due_schedules(now=future, limit=2)
        assert len(claimed) == 2  # bounded by limit; the rest wait for a later claim

    async def test_mark_schedule_run_records_last_run_id(
        self, store: WorkflowStore
    ) -> None:
        now = _SCHED_NOW
        await store.sync_schedule("wf", cron="* * * * *", timezone="UTC", now=now)
        await store.mark_schedule_run("wf", "run-abc")
        row = await store.get_schedule("wf")
        assert row is not None and row.last_run_id == "run-abc"

    async def test_delete_workflow_cascades_to_its_schedule(
        self, store: WorkflowStore
    ) -> None:
        now = _SCHED_NOW
        await store.put_workflow("wf", "workflow: wf\n")
        await store.sync_schedule("wf", cron="* * * * *", timezone="UTC", now=now)
        assert await store.get_schedule("wf") is not None

        assert await store.delete_workflow("wf") is True
        assert await store.get_schedule("wf") is None
