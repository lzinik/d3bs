"""WorkflowStore: conventions, derivations, journal, wake invariant."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from d3bs.core.workflow.store import WorkflowStore, default_db_path

from ..store_contract import StoreContractMixin


@pytest.fixture
def store() -> WorkflowStore:
    return WorkflowStore(":memory:")



# ---------------------------------------------------------------------------
#  Lifecycle / conventions
# ---------------------------------------------------------------------------


async def test_init_idempotent_and_user_version(tmp_path: Path) -> None:
    db = tmp_path / "wf.db"
    store = WorkflowStore(db)
    await store.init()
    await store.init()
    await store.close()
    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 3
    conn.close()
    # reopen: version already set, no error
    store2 = WorkflowStore(db)
    await store2.init()
    await store2.close()


async def test_newer_schema_version_refused(tmp_path: Path) -> None:
    db = tmp_path / "wf.db"
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA user_version = 99")
    conn.close()
    store = WorkflowStore(db)
    with pytest.raises(RuntimeError, match="newer than supported"):
        await store.init()


def test_default_db_path_env_override(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("D3BS_STATE_DIR", str(tmp_path / "state"))
    p = default_db_path()
    assert p == tmp_path / "state" / "d3bs" / "workflows.db"
    assert p.parent.is_dir()


# ---------------------------------------------------------------------------
#  Runs
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
#  Executions: seq, frontier, channels, counts
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
#  Timers + wake invariant
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
#  Journal
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
#  Web-API additions: filters, paging, counts, busy_timeout
# ---------------------------------------------------------------------------


async def test_busy_timeout_set(tmp_path: Path) -> None:
    store = WorkflowStore(tmp_path / "wf.db")
    await store.init()
    assert store._ensure_conn().execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    await store.close()


async def test_cancelled_op_holds_lock_until_thread_finishes(tmp_path: Path) -> None:
    """Regression: cancelling a store op must not release the lock while
    the worker thread is still inside sqlite3 — close() would then pull
    the connection out from under C code (a segfault on CI, not an
    exception)."""
    import asyncio
    import time

    store = WorkflowStore(tmp_path / "wf.db")
    await store.init()
    entered = asyncio.Event()

    loop = asyncio.get_running_loop()

    def slow_op() -> None:
        # Runs in a to_thread worker; cannot be interrupted.
        store._ensure_conn().execute("SELECT 1").fetchone()
        loop.call_soon_threadsafe(entered.set)
        time.sleep(0.3)

    task = asyncio.create_task(store._run_locked(slow_op))
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    start = time.monotonic()
    with pytest.raises(asyncio.CancelledError):
        await task
    # Cancellation completes only after the worker thread drained — the
    # lifespan's gather() therefore can't reach close() mid-query.
    assert time.monotonic() - start > 0.15
    await store.close()


# ---------------------------------------------------------------------------
#  Workflow documents (schema v2)
# ---------------------------------------------------------------------------


async def test_v1_db_migrates_to_current(tmp_path: Path) -> None:
    """A pre-4C database (user_version 1, no workflows table) upgrades
    in place through every stepwise migration; newer-than-supported
    still refuses."""
    db = tmp_path / "wf.db"
    store = WorkflowStore(db)
    await store.init()
    await store.create_run(run_id="r1", workflow_name="wf", doc_json="{}", trigger={})
    await store.close()

    conn = sqlite3.connect(db)
    conn.execute("DROP TABLE workflows")
    conn.execute("PRAGMA user_version = 1")
    conn.commit()
    conn.close()

    store2 = WorkflowStore(db)
    await store2.init()
    await store2.put_workflow("wf", "workflow: wf\n")  # table restored
    await store2.put_agent(  # v3 table present too
        "a", description="", prompt_template="t", model=None,
        tools=[], max_iterations=None, timeout_seconds=None, hooks={},
    )
    run = await store2.get_run("r1")
    assert run is not None  # existing data intact
    await store2.close()
    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 3
    conn.close()

# ---------------------------------------------------------------------------
#  Backend contract (shared with the Postgres backend in tests/integration)
# ---------------------------------------------------------------------------


class TestSqliteStoreContract(StoreContractMixin):
    @pytest.fixture
    def store(self) -> WorkflowStore:
        return WorkflowStore(":memory:")
