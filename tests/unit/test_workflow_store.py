"""WorkflowStore: conventions, derivations, journal, wake invariant."""

from __future__ import annotations

import asyncio
import sqlite3
import time
from datetime import UTC, datetime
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


#: A literal copy of the ORIGINAL v1 DDL (before the `workflows` and
#: `agents` tables existed at all) — L12's regression test needs a
#: database that never saw the current `_SCHEMA`, not one built by it
#: and then partly torn down (see `test_v1_db_migrates_to_current`
#: above, which — under the pre-fix code — passed for the wrong
#: reason: `_SCHEMA`'s unconditional `CREATE TABLE IF NOT EXISTS`
#: silently recreated the dropped table regardless of whether the
#: version-gated `_MIGRATION_Vk` scripts ran at all).
_V1_DDL = """
CREATE TABLE workflow_runs (
    run_id          TEXT PRIMARY KEY,
    workflow_name   TEXT NOT NULL,
    doc_json        TEXT NOT NULL,
    trigger_json    TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'running',
    status_reason   TEXT,
    edge_fires_json TEXT NOT NULL DEFAULT '{}',
    wake_at         TEXT,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);
CREATE INDEX idx_wf_runs_status ON workflow_runs (status);
CREATE INDEX idx_wf_runs_wake
    ON workflow_runs (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE node_executions (
    run_id          TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    node_id         TEXT NOT NULL,
    node_kind       TEXT NOT NULL,
    attempt         INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL,
    wake_at         TEXT,
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    outputs_json    TEXT,
    error           TEXT,
    token_usage_json TEXT,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX idx_wf_exec_run_node ON node_executions (run_id, node_id);

CREATE TABLE action_journal (
    run_id      TEXT NOT NULL,
    idem_key    TEXT NOT NULL,
    exec_seq    INTEGER NOT NULL,
    action      TEXT NOT NULL,
    status      TEXT NOT NULL,
    result_json TEXT,
    created_at  TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (run_id, idem_key)
);
"""


async def test_v1_ddl_db_migrates_forward(tmp_path: Path) -> None:
    """L12 regression: a database built from the ORIGINAL v1 DDL (no
    `workflows`/`agents` tables at all — captured above, independent
    of whatever `_SCHEMA` currently says) migrates forward through
    every stepwise `_MIGRATION_Vk` when opened by the current store,
    with its pre-existing data intact and the version check happening
    BEFORE any DDL runs (not after, which made the old code's
    migrations no-ops)."""
    db = tmp_path / "v1.db"
    now = datetime.now(UTC).isoformat()
    conn = sqlite3.connect(db)
    conn.executescript(_V1_DDL)
    conn.execute(
        "INSERT INTO workflow_runs (run_id, workflow_name, doc_json, created_at, updated_at)"
        " VALUES ('r1', 'wf', '{}', ?, ?)",
        (now, now),
    )
    conn.execute("PRAGMA user_version = 1")
    conn.commit()
    conn.close()

    # Sanity: the v1 database genuinely lacks the later tables.
    conn = sqlite3.connect(db)
    tables = {
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert "workflows" not in tables and "agents" not in tables
    conn.close()

    store = WorkflowStore(db)
    await store.init()
    run = await store.get_run("r1")
    assert run is not None and run.workflow_name == "wf"  # pre-existing data survived
    await store.put_workflow("wf", "workflow: wf\n")  # v2 migration actually ran
    await store.put_agent(  # v3 migration actually ran
        "a", description="", prompt_template="t", model=None,
        tools=[], max_iterations=None, timeout_seconds=None, hooks={},
    )
    await store.close()

    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 4
    # v4 migration (PR 2.3 run cancel + Phase 2.1/2.2 owner-epoch
    # fencing/fires-as-rows) actually ran too — none of these existed
    # in the v1 DDL above, so this proves _MIGRATION_V4 applied rather
    # than being silently skipped.
    cols = {row[1] for row in conn.execute("PRAGMA table_info(workflow_runs)").fetchall()}
    assert "cancel_requested" in cols
    assert "owner_epoch" in cols
    tables = {
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert "edge_fires" in tables
    conn.close()


# ---------------------------------------------------------------------------
#  Backend contract (shared with the Postgres backend in tests/integration)
# ---------------------------------------------------------------------------


class TestSqliteStoreContract(StoreContractMixin):
    @pytest.fixture
    def store(self) -> WorkflowStore:
        return WorkflowStore(":memory:")
