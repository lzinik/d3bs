"""Model-based (hypothesis.stateful) `WorkflowStore` contract — PR 2.7.

One `RuleBasedStateMachine` shared by the SQLite unit test
(``tests/unit/test_store_model_based.py``) and the Postgres integration
twin (``tests/integration/test_pg_store_model_based.py``), the same way
``store_contract.StoreContractMixin`` shares one-shot assertions across
both backends — behavior divergence is a red build on EITHER leg.

Rebased (2026-09-03) onto PR 2.1+2.2 (owner-epoch fencing + edge fires as
rows) and PR 2.3 (run cancel), both since landed on `main`:

- **Owner-epoch fencing.** Every run starts at ``owner_epoch=0``.
  ``acquire_run`` is the only way to move it forward (a CAS: matches iff
  the CURRENT epoch equals what the caller expected AND the run's status
  is in the allowed set; on success it bumps the epoch and sets
  ``status='running'``, on failure it changes nothing and returns
  ``None``). Every run-keyed WRITE below now takes ``epoch=`` and must
  carry the model's current epoch to succeed; ``stale_epoch_write_is_
  rejected`` is a dedicated rule proving a MISMATCHED epoch raises
  ``StaleOwnerError`` and changes nothing, for a representative sample of
  the fenced methods, not just one.
- **Edge fires are rows**, not a JSON map (`set_edge_fires` is gone).
  `complete_execution`'s `fires=` kwarg and the standalone
  `record_edge_fires` both insert `EdgeFire` rows unique on
  `(run_id, from_execution_seq, edge_index)` — a re-derivation of the
  same fire is a harmless no-op. The model tracks `(seq, edge_index) ->
  to_node_id` accordingly; `edge_fire_counts()`/`fired_edge_indices()`
  invariants are derived from that dict, matching the store's own
  COUNT-based derivation instead of a denormalized counter.
- `request_cancel`/`cancel_requested` (PR 2.3) are NOT epoch-fenced (see
  their docstrings in `store_protocol.py`) — modeled as before this
  rebase: `request_cancel` on a `parked` run cancels it immediately (no
  driver to notice the flag); on `running` it only sets the flag
  (idempotent); on a terminal run (including already-`cancelled`) it is
  a no-op returning `None`.

Each state-machine INSTANCE (one hypothesis-generated rule sequence) runs
its own private `asyncio` event loop end to end, created and closed in
`__init__`/`teardown` — never via `asyncio.run()` per call, which would
hand an asyncpg pool a fresh loop every call and break it. Run ids are
UUID-namespaced per instance so multiple examples can safely share ONE
Postgres scratch database without cross-example interference; every
invariant that reads a store-global listing (`list_due`) filters down to
this instance's own tracked run ids before comparing against the model.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import strategies as st
from hypothesis.stateful import Bundle, RuleBasedStateMachine, invariant, precondition, rule

from d3bs.core.workflow.engine import StaleOwnerError
from d3bs.core.workflow.store_protocol import EdgeFire, WorkflowStore

_NODE_IDS = ["a", "b", "c"]
_KINDS = ["action", "agent", "runner", "timer"]
_EXEC_STATUSES = ["ok", "failed", "skipped", "escalated"]
_RUN_STATUSES = ["running", "parked", "done", "failed", "escalated", "cancelled"]
_TERMINAL_STATUSES = {"done", "failed", "escalated", "cancelled"}
_EDGE_TARGETS = ["a", "b", "c", "sink"]
_EDGE_INDICES = [0, 1, 2]
#: A representative sample of the epoch-fenced write methods (not all —
#: the full list is pinned once in tests/store_contract.py; this rule
#: exists to prove the FENCING MECHANISM works under arbitrary model
#: sequences, not to re-enumerate every method).
_STALE_EPOCH_OPS = ["begin_execution", "set_run_status", "refresh_run_wake", "journal_begin"]


@dataclass
class _ExecModel:
    seq: int
    node_id: str
    kind: str
    attempt: int = 1
    status: str = "started"
    wake_at: datetime | None = None


@dataclass
class _RunModel:
    run_id: str
    status: str = "running"
    wake_at: datetime | None = None
    epoch: int = 0
    execs: list[_ExecModel] = field(default_factory=list)
    journal: dict[str, str] = field(default_factory=dict)  # idem_key -> status
    cancel_requested: bool = False
    fires: dict[tuple[int, int], str] = field(default_factory=dict)  # (seq, edge_index) -> to_node_id

    def node_of_seq(self, seq: int) -> str:
        for e in self.execs:
            if e.seq == seq:
                return e.node_id
        raise KeyError(seq)

    def edge_fire_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for (seq, idx), to_node_id in self.fires.items():
            key = f"{self.node_of_seq(seq)}->{to_node_id}[{idx}]"
            counts[key] = counts.get(key, 0) + 1
        return counts

    def record_fire(self, seq: int, edge_index: int, to_node_id: str) -> None:
        # ON CONFLICT DO NOTHING semantics: (seq, edge_index) is the
        # unique key — a second insert (even with a different
        # to_node_id) is a no-op, first write wins.
        self.fires.setdefault((seq, edge_index), to_node_id)


class StoreModelMachine(RuleBasedStateMachine):
    """Abstract base: subclasses implement `_make_store()`."""

    runs: Any = Bundle("runs")

    def __init__(self) -> None:
        super().__init__()
        self._loop = asyncio.new_event_loop()
        self._store: WorkflowStore = self._run(self._make_store())
        self._run(self._store.init())
        self.model: dict[str, _RunModel] = {}

    async def _make_store(self) -> WorkflowStore:  # pragma: no cover - overridden
        raise NotImplementedError

    def _run(self, coro: Any) -> Any:
        return self._loop.run_until_complete(coro)

    def teardown(self) -> None:
        try:
            self._run(self._store.close())
        finally:
            self._loop.close()

    # ------------------------------------------------------------------
    #  Rules
    # ------------------------------------------------------------------

    @rule(target=runs)
    def create_run(self) -> str:
        run_id = f"m-{uuid.uuid4().hex[:16]}"
        self._run(
            self._store.create_run(
                run_id=run_id, workflow_name="wf", doc_json="{}", trigger={"x": 1}
            )
        )
        self.model[run_id] = _RunModel(run_id=run_id)
        return run_id

    @rule(
        run_id=runs,
        node_id=st.sampled_from(_NODE_IDS),
        kind=st.sampled_from(_KINDS),
        due_in=st.integers(min_value=-100, max_value=100),
    )
    def begin_execution(self, run_id: str, node_id: str, kind: str, due_in: int) -> None:
        rm = self.model[run_id]
        wake_at = datetime.now(UTC) + timedelta(seconds=due_in) if kind == "timer" else None
        seq = self._run(
            self._store.begin_execution(
                run_id=run_id, node_id=node_id, node_kind=kind, wake_at=wake_at,  # type: ignore[arg-type]
                epoch=rm.epoch,
            )
        )
        rm.execs.append(_ExecModel(seq=seq, node_id=node_id, kind=kind, wake_at=wake_at))

    @rule(run_id=runs, data=st.data())
    def update_execution_attempt(self, run_id: str, data: st.DataObject) -> None:
        rm = self.model[run_id]
        started = [e for e in rm.execs if e.status == "started"]
        if not started:
            return
        ex = data.draw(st.sampled_from(started))
        attempt = data.draw(st.integers(min_value=ex.attempt, max_value=ex.attempt + 5))
        self._run(self._store.update_execution_attempt(run_id, ex.seq, attempt, epoch=rm.epoch))
        ex.attempt = attempt

    @rule(run_id=runs, data=st.data())
    def complete_execution(self, run_id: str, data: st.DataObject) -> None:
        rm = self.model[run_id]
        started = [e for e in rm.execs if e.status == "started"]
        if not started:
            return
        ex = data.draw(st.sampled_from(started))
        status = data.draw(st.sampled_from(_EXEC_STATUSES))
        n_fires = data.draw(st.integers(min_value=0, max_value=2))
        fires: list[EdgeFire] = []
        for _ in range(n_fires):
            idx = data.draw(st.sampled_from(_EDGE_INDICES))
            to_node_id = data.draw(st.sampled_from(_EDGE_TARGETS))
            fires.append(EdgeFire(edge_index=idx, to_node_id=to_node_id))
        self._run(
            self._store.complete_execution(
                run_id, ex.seq, status=status, outputs={"k": 1},  # type: ignore[arg-type]
                fires=fires or None, epoch=rm.epoch,
            )
        )
        ex.status = status
        ex.wake_at = None
        for f in fires:
            rm.record_fire(ex.seq, f.edge_index, f.to_node_id)

    @rule(run_id=runs, data=st.data())
    def record_edge_fires(self, run_id: str, data: st.DataObject) -> None:
        """Standalone fire-row insert (replay's own path — no exec-row
        write to bundle it with)."""
        rm = self.model[run_id]
        completed = [e for e in rm.execs if e.status != "started"]
        if not completed:
            return
        ex = data.draw(st.sampled_from(completed))
        idx = data.draw(st.sampled_from(_EDGE_INDICES))
        to_node_id = data.draw(st.sampled_from(_EDGE_TARGETS))
        self._run(
            self._store.record_edge_fires(
                run_id, ex.seq, [EdgeFire(edge_index=idx, to_node_id=to_node_id)], epoch=rm.epoch
            )
        )
        rm.record_fire(ex.seq, idx, to_node_id)

    @rule(run_id=runs, data=st.data())
    def journal_begin(self, run_id: str, data: st.DataObject) -> None:
        rm = self.model[run_id]
        if not rm.execs:
            return
        ex = data.draw(st.sampled_from(rm.execs))
        idem_key = f"{ex.node_id}:{ex.seq}"
        self._run(
            self._store.journal_begin(
                run_id=run_id, idem_key=idem_key, exec_seq=ex.seq, action="sidefx.write",
                epoch=rm.epoch,
            )
        )
        rm.journal[idem_key] = "pending"

    @rule(run_id=runs, data=st.data())
    def journal_complete(self, run_id: str, data: st.DataObject) -> None:
        rm = self.model[run_id]
        pending = [k for k, v in rm.journal.items() if v == "pending"]
        if not pending:
            return
        idem_key = data.draw(st.sampled_from(pending))
        status = data.draw(st.sampled_from(["done", "failed"]))
        self._run(
            self._store.journal_complete(
                run_id=run_id, idem_key=idem_key, status=status, result={"r": 1},  # type: ignore[arg-type]
                epoch=rm.epoch,
            )
        )
        rm.journal[idem_key] = status

    @rule(run_id=runs, status=st.sampled_from(_RUN_STATUSES))
    def set_run_status(self, run_id: str, status: str) -> None:
        rm = self.model[run_id]
        self._run(self._store.set_run_status(run_id, status, reason=None, epoch=rm.epoch))  # type: ignore[arg-type]
        rm.status = status
        if status != "parked":
            rm.wake_at = None

    @rule(run_id=runs)
    def refresh_run_wake(self, run_id: str) -> None:
        rm = self.model[run_id]
        open_wakes = [e.wake_at for e in rm.execs if e.status == "started" and e.wake_at is not None]
        expected = min(open_wakes) if open_wakes else None
        actual = self._run(self._store.refresh_run_wake(run_id, epoch=rm.epoch))
        rm.wake_at = actual
        if expected is None:
            assert actual is None
        else:
            assert actual is not None
            assert abs((actual - expected).total_seconds()) < 1.0

    @rule(run_id=runs, reason=st.sampled_from(["cancelled:user", "cancelled:test", "cancelled:x"]))
    def request_cancel(self, run_id: str, reason: str) -> None:
        # NOT epoch-fenced (store_protocol.py's docstring) — a
        # control-plane write that must land regardless of who currently
        # drives the run.
        rm = self.model[run_id]
        was_terminal = rm.status in _TERMINAL_STATUSES
        result = self._run(self._store.request_cancel(run_id, reason=reason))
        if was_terminal:
            assert result is None, (run_id, rm.status, result)
            return
        if rm.status == "parked":
            assert result == "cancelled", (run_id, result)
            rm.status = "cancelled"
            rm.wake_at = None
        else:  # running
            assert result == "running", (run_id, result)
        rm.cancel_requested = True

    @rule(run_id=runs, data=st.data())
    def acquire_run(self, run_id: str, data: st.DataObject) -> None:
        """CAS: succeeds iff `expected_epoch` matches AND `rm.status` is
        in the allowed set; bumps the epoch and forces status='running'
        on success, changes NOTHING on rejection (bad epoch or
        disallowed status) — both paths exercised via `data.draw`."""
        rm = self.model[run_id]
        use_correct_epoch = data.draw(st.booleans())
        expected_epoch = rm.epoch if use_correct_epoch else rm.epoch + 1000
        allow_parked_too = data.draw(st.booleans())
        allowed = ("running", "parked") if allow_parked_too else ("running",)
        result = self._run(
            self._store.acquire_run(run_id, expected_epoch=expected_epoch, allowed_statuses=allowed)  # type: ignore[arg-type]
        )
        should_succeed = use_correct_epoch and rm.status in allowed
        if should_succeed:
            assert result == rm.epoch + 1, (run_id, result, rm.epoch)
            rm.epoch = result
            rm.status = "running"
            # acquire_run does NOT touch wake_at (only status/epoch) —
            # a stale wake_at from a prior park is simply ignored by
            # every reader once status != 'parked'.
        else:
            assert result is None, (run_id, result, rm.status, expected_epoch)

    @rule(run_id=runs, data=st.data())
    def stale_epoch_write_is_rejected(self, run_id: str, data: st.DataObject) -> None:
        """A deliberately-wrong epoch on any fenced write raises
        StaleOwnerError and changes NOTHING — proven across a sample of
        the fenced methods, not just one, and regardless of what the
        model's actual current epoch is."""
        rm = self.model[run_id]
        stale_epoch = rm.epoch + 1000
        op = data.draw(st.sampled_from(_STALE_EPOCH_OPS))
        before_run = self._run(self._store.get_run(run_id))
        before_execs = self._run(self._store.list_executions(run_id))
        with pytest.raises(StaleOwnerError):
            if op == "begin_execution":
                self._run(
                    self._store.begin_execution(
                        run_id=run_id, node_id="a", node_kind="action", epoch=stale_epoch  # type: ignore[arg-type]
                    )
                )
            elif op == "set_run_status":
                self._run(
                    self._store.set_run_status(run_id, "done", epoch=stale_epoch)  # type: ignore[arg-type]
                )
            elif op == "refresh_run_wake":
                self._run(self._store.refresh_run_wake(run_id, epoch=stale_epoch))
            else:  # journal_begin
                self._run(
                    self._store.journal_begin(
                        run_id=run_id, idem_key="stale-probe", exec_seq=1,
                        action="a.b", epoch=stale_epoch,
                    )
                )
        # nothing changed: same run row, same execution rows.
        after_run = self._run(self._store.get_run(run_id))
        after_execs = self._run(self._store.list_executions(run_id))
        assert after_run == before_run, run_id
        assert after_execs == before_execs, run_id

    # ------------------------------------------------------------------
    #  Invariants
    # ------------------------------------------------------------------

    @invariant()
    def cancel_requested_matches_model(self) -> None:
        for run_id, rm in self.model.items():
            actual = self._run(self._store.cancel_requested(run_id))
            assert actual == rm.cancel_requested, run_id

    @invariant()
    def seq_strictly_monotonic_per_run(self) -> None:
        for rm in self.model.values():
            seqs = [e.seq for e in rm.execs]
            assert seqs == sorted(seqs), f"{rm.run_id}: seqs not monotonic: {seqs}"
            assert len(seqs) == len(set(seqs)), f"{rm.run_id}: duplicate seq: {seqs}"

    @invariant()
    def frontier_matches_model(self) -> None:
        for run_id, rm in self.model.items():
            frontier = self._run(self._store.frontier(run_id))
            expected = {e.seq for e in rm.execs if e.status == "started"}
            assert {e.seq for e in frontier} == expected, run_id

    @invariant()
    def channels_match_model(self) -> None:
        for run_id, rm in self.model.items():
            channels = self._run(self._store.channels(run_id))
            latest: dict[str, _ExecModel] = {}
            for e in rm.execs:
                if e.status == "started":
                    continue
                if e.node_id not in latest or e.seq > latest[e.node_id].seq:
                    latest[e.node_id] = e
            assert set(channels) == set(latest), run_id
            for node_id, e in latest.items():
                assert channels[node_id].status == e.status, (run_id, node_id)
                assert channels[node_id].seq == e.seq, (run_id, node_id)

    @invariant()
    def edge_fire_counts_match_model(self) -> None:
        for run_id, rm in self.model.items():
            actual = self._run(self._store.edge_fire_counts(run_id))
            assert actual == rm.edge_fire_counts(), run_id
            by_seq: dict[int, set[int]] = {}
            for seq, idx in rm.fires:
                by_seq.setdefault(seq, set()).add(idx)
            for ex in rm.execs:
                expected_idx = by_seq.get(ex.seq, set())
                actual_idx = self._run(self._store.fired_edge_indices(run_id, ex.seq))
                assert actual_idx == expected_idx, (run_id, ex.seq)

    @invariant()
    def owner_epoch_matches_model(self) -> None:
        for run_id, rm in self.model.items():
            run = self._run(self._store.get_run(run_id))
            assert run is not None
            assert run.owner_epoch == rm.epoch, run_id

    @invariant()
    def list_due_is_subset_of_parked_and_due(self) -> None:
        now = datetime.now(UTC)
        due = self._run(self._store.list_due(now=now))
        ours = {r.run_id for r in due if r.run_id in self.model}
        expected = {
            rid
            for rid, rm in self.model.items()
            if rm.status == "parked" and rm.wake_at is not None and rm.wake_at <= now
        }
        assert ours == expected

    @invariant()
    def list_parked_matches_model(self) -> None:
        parked = self._run(self._store.list_parked())
        ours = {r.run_id for r in parked if r.run_id in self.model}
        expected = {rid for rid, rm in self.model.items() if rm.status == "parked"}
        assert ours == expected

    @invariant()
    def journal_reflects_pending_done_transitions(self) -> None:
        for run_id, rm in self.model.items():
            for idem_key, status in rm.journal.items():
                row = self._run(self._store.journal_get(run_id, idem_key))
                assert row is not None, (run_id, idem_key)
                assert row.status == status, (run_id, idem_key, row.status, status)

    @precondition(lambda self: bool(self.model))
    @invariant()
    def run_status_matches_model(self) -> None:
        for run_id, rm in self.model.items():
            run = self._run(self._store.get_run(run_id))
            assert run is not None
            assert run.status == rm.status, run_id
