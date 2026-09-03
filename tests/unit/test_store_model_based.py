"""Model-based WorkflowStore contract test — SQLite backend (PR 2.7).

See `tests/store_model_machine.py` for the shared `RuleBasedStateMachine`
and its docstring for the contract-vs-implementation scoping note (this
targets the CURRENT store contract on `main`; PR 2.1+2.2/2.3 are expected
to change it — adapt at rebase).
"""

from __future__ import annotations

from hypothesis import settings
from hypothesis.stateful import run_state_machine_as_test

from d3bs.core.workflow.store import WorkflowStore
from d3bs.core.workflow.store_protocol import WorkflowStore as WorkflowStoreProtocol

from ..store_model_machine import StoreModelMachine


class SqliteStoreModelMachine(StoreModelMachine):
    async def _make_store(self) -> WorkflowStoreProtocol:
        return WorkflowStore(":memory:")


# Each "example" drives a fresh in-memory SQLite store through a whole rule
# sequence (own event loop, own connection) — cheap, but invariants run
# after every step, so keep the sequence count modest (see the module-level
# time budget in the PR 2.7 brief: the whole suite may grow by ~90s at most).
_MODEL_SETTINGS = settings(max_examples=25, stateful_step_count=15, deadline=None)


def test_sqlite_store_model_based() -> None:
    run_state_machine_as_test(SqliteStoreModelMachine, settings=_MODEL_SETTINGS)
