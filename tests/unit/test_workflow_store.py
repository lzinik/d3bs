"""WorkflowStore: conventions, derivations, journal, wake invariant."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from pathlib import Path

import pytest

from d3bs.core.workflow.store import StoreClosedError, WorkflowStore, default_db_path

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
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 4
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
#  Close semantics (M12): shielded init(), single-use after close()
# ---------------------------------------------------------------------------


class _SlowInitConn(sqlite3.Connection):
    """A ``sqlite3.Connection`` subclass whose ``executescript`` signals
    readiness and sleeps before doing the real work — the ``init()``
    analog of ``slow_op`` above, since a plain instance's methods can't
    be monkeypatched (sqlite3.Connection attributes are read-only)."""

    _ready: asyncio.Event
    _loop: asyncio.AbstractEventLoop

    def executescript(self, sql_script: str) -> sqlite3.Cursor:
        self._loop.call_soon_threadsafe(self._ready.set)
        time.sleep(0.3)
        return super().executescript(sql_script)


async def test_cancelled_init_holds_lock_until_thread_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mirrors ``test_cancelled_op_holds_lock_until_thread_finishes`` for
    ``init()`` itself (M12): schema setup now goes through the same
    ``_shielded_thread`` helper as every other store call, so cancelling
    the awaiter mid-``executescript`` must not let a concurrent close()
    free the connection out from under the still-running thread."""
    db = tmp_path / "wf.db"
    store = WorkflowStore(db)
    entered = asyncio.Event()
    loop = asyncio.get_running_loop()
    real_connect = sqlite3.connect

    def slow_connect(*args: object, **kwargs: object) -> sqlite3.Connection:
        kwargs["factory"] = _SlowInitConn  # type: ignore[assignment]
        conn = real_connect(*args, **kwargs)  # type: ignore[arg-type]
        conn._ready = entered  # type: ignore[attr-defined]
        conn._loop = loop  # type: ignore[attr-defined]
        return conn

    monkeypatch.setattr("d3bs.core.workflow.store.sqlite3.connect", slow_connect)

    task = asyncio.create_task(store.init())
    await asyncio.wait_for(entered.wait(), 2)
    task.cancel()
    start = time.monotonic()
    with pytest.raises(asyncio.CancelledError):
        await task
    # Cancellation completes only after the worker thread drained.
    assert time.monotonic() - start > 0.15
    assert store._initialized is False  # never reached the commit line

    # init() (unlike close()) is retryable — CREATE TABLE IF NOT EXISTS
    # makes re-running the schema script idempotent.
    await store.init()
    assert store._initialized is True
    await store.close()


async def test_close_then_call_raises_store_closed_error(tmp_path: Path) -> None:
    store = WorkflowStore(tmp_path / "wf.db")
    await store.init()
    await store.create_run(run_id="r1", workflow_name="wf", doc_json="{}", trigger={})
    await store.close()

    with pytest.raises(StoreClosedError):
        await store.get_run("r1")
    with pytest.raises(StoreClosedError):
        await store.init()
    # the connection was actually released, not silently kept alive
    assert store._conn is None


async def test_close_is_idempotent_and_never_reopens(tmp_path: Path) -> None:
    db = tmp_path / "wf.db"
    store = WorkflowStore(db)
    await store.init()
    await store.close()
    await store.close()  # no error, no reopen
    assert store._conn is None
    with pytest.raises(StoreClosedError):
        await store.create_run(run_id="r2", workflow_name="wf", doc_json="{}", trigger={})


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
    assert run.owner_epoch == 0  # v4 column, backfilled by ALTER TABLE
    # v4's edge_fires table exists and is usable post-migration.
    acquired = await store2.acquire_run(
        "r1", expected_epoch=0, allowed_statuses=("running",)
    )
    assert acquired == 1
    await store2.close()
    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 4
    conn.close()

# ---------------------------------------------------------------------------
#  Backend contract (shared with the Postgres backend in tests/integration)
# ---------------------------------------------------------------------------


class TestSqliteStoreContract(StoreContractMixin):
    @pytest.fixture
    def store(self) -> WorkflowStore:
        return WorkflowStore(":memory:")
