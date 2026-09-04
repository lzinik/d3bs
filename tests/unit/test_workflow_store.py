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
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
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
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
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
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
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
    # v9 migration (PR 5.2, schedule trigger) also actually ran.
    assert "workflow_schedules" in tables
    # v5 (no-op), v6 (no-op), and v7 (edge_fires_json drop) migrations
    # ran too: the v1 DDL never had `edge_fires_json` (it postdates this
    # snapshot), so there is nothing to assert dropped here specifically
    # — see `test_v4_db_with_edge_fires_json_migrates_to_current` below for
    # the DROP COLUMN path itself.
    conn.close()


#: A snapshot of `_SCHEMA` as it stood at v4 (PR 2.3 + Phase 2.1/2.2,
#: before this PR's v7) — `edge_fires_json` still present alongside the
#: `edge_fires` table, exactly the shape every real pre-this-PR SQLite
#: store is in. Used by `test_v4_db_with_edge_fires_json_migrates_to_current`
#: below to exercise v7's actual DROP COLUMN path (unlike
#: `test_v1_db_migrates_to_current` above, which builds its "old"
#: database FROM the current store — already missing the column — so it
#: cannot exercise a real drop).
_V4_DDL = """
CREATE TABLE workflow_runs (
    run_id          TEXT PRIMARY KEY,
    workflow_name   TEXT NOT NULL,
    doc_json        TEXT NOT NULL,
    trigger_json    TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'running',
    status_reason   TEXT,
    edge_fires_json TEXT NOT NULL DEFAULT '{}',
    wake_at         TEXT,
    owner_epoch     INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0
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

CREATE TABLE workflows (
    name        TEXT PRIMARY KEY,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE agents (
    name            TEXT PRIMARY KEY,
    description     TEXT NOT NULL DEFAULT '',
    prompt_template TEXT NOT NULL,
    model           TEXT,
    tools_json      TEXT NOT NULL DEFAULT '[]',
    max_iterations  INTEGER,
    timeout_seconds REAL,
    hooks_json      TEXT NOT NULL DEFAULT '{}',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL
);

CREATE TABLE edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq INTEGER NOT NULL,
    edge_index         INTEGER NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TEXT NOT NULL,
    epoch              INTEGER NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);
"""


async def test_v4_db_with_edge_fires_json_migrates_to_current(tmp_path: Path) -> None:
    """The Phase 2 follow-up (`edge_fires_json` drop): a database shaped
    EXACTLY like v4 — the real shape of every pre-this-PR SQLite store,
    `edge_fires_json` still present — migrates through v5 and v6 (both
    no-ops — see their docstrings), v7 (drops the column), v8 (PR 5.5's
    workflow document revisions), and v9 (PR 5.2's `workflow_schedules`
    table) cleanly, with pre-existing data intact. On this machine's
    `sqlite3` (>= 3.35, the common case for any current Python) the
    column is actually dropped; see `_apply_migration_v7`'s docstring
    for the pre-3.35 leave-in-place fallback, which this test also
    documents but cannot exercise without an old sqlite3 build."""
    db = tmp_path / "v4.db"
    now = datetime.now(UTC).isoformat()
    conn = sqlite3.connect(db)
    conn.executescript(_V4_DDL)
    conn.execute(
        "INSERT INTO workflow_runs"
        " (run_id, workflow_name, doc_json, edge_fires_json, created_at, updated_at)"
        " VALUES ('r1', 'wf', '{}', '{\"a->b[0]\": 1}', ?, ?)",
        (now, now),
    )
    conn.execute("PRAGMA user_version = 4")
    conn.commit()
    conn.close()

    store = WorkflowStore(db)
    await store.init()
    run = await store.get_run("r1")
    assert run is not None and run.workflow_name == "wf"  # pre-existing data survived
    await store.close()

    conn = sqlite3.connect(db)
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
    cols = {row[1] for row in conn.execute("PRAGMA table_info(workflow_runs)").fetchall()}
    if sqlite3.sqlite_version_info >= (3, 35):
        assert "edge_fires_json" not in cols
    else:
        # documented fallback: left in place, harmless (see
        # _apply_migration_v7's docstring) — nothing reads or writes it.
        assert "edge_fires_json" in cols
    conn.close()


async def test_v7_db_with_stored_workflow_migrates_to_v8_with_revision_backfill(
    tmp_path: Path,
) -> None:
    """PR 5.5: a pre-existing (v7-shaped — the `workflows` table shape
    is identical from v4 through v7, see `_V4_DDL`) database with a
    saved workflow document backfills a synthetic rev-1 history row on
    migration to v8 — `workflows.rev` and `workflow_revisions` both end
    up populated for data that predates this PR, not just newly-saved
    documents (see `_apply_migration_v8`'s docstring)."""
    db = tmp_path / "v7.db"
    now = datetime.now(UTC).isoformat()
    conn = sqlite3.connect(db)
    conn.executescript(_V4_DDL)
    conn.execute(
        "INSERT INTO workflows (name, yaml, created_at, updated_at) VALUES (?, ?, ?, ?)",
        ("wf", "workflow: wf\n", now, now),
    )
    conn.execute("PRAGMA user_version = 7")
    conn.commit()
    conn.close()

    store = WorkflowStore(db)
    await store.init()
    row = await store.get_workflow("wf")
    assert row is not None and row.rev == 1 and row.yaml == "workflow: wf\n"
    revisions = await store.list_revisions("wf")
    assert len(revisions) == 1 and revisions[0].rev == 1
    got = await store.get_revision("wf", 1)
    assert got is not None
    assert got.yaml == "workflow: wf\n"
    assert got.created_by == "migration"
    await store.close()

    conn = sqlite3.connect(db)
    # v9 (PR 5.2, schedule trigger) also ran on the way to current.
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 9
    conn.close()


async def test_migration_v7_is_idempotent_when_rerun(tmp_path: Path) -> None:
    """`_apply_migration_v7` is safe to invoke again against a database
    that already dropped the column (the `_migrate` loop never actually
    does this — `PRAGMA user_version` only advances once — but the
    function's own guard is what makes it correct if it ever did, the
    same idempotence contract every other _apply_migration_vN in this
    module upholds)."""
    from d3bs.core.workflow.store import _apply_migration_v7

    db = tmp_path / "v7.db"
    store = WorkflowStore(db)
    await store.init()  # fresh DB: current _SCHEMA, no edge_fires_json at all
    await store.close()

    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    _apply_migration_v7(conn)  # must not raise even though there's nothing to drop
    conn.close()


async def test_migrations_v5_v6_noop_advance_version_without_changing_schema(
    tmp_path: Path,
) -> None:
    """v5 and v6 exist purely to keep this store's version numbers
    aligned with the hosted Postgres migration numbers (see their
    docstrings) — a v4 database migrated to exactly v6 (not all the way
    to current) must land with an unchanged schema, `edge_fires_json`
    included, proving neither step truly did anything on its own."""
    db = tmp_path / "v4-to-v6.db"
    conn = sqlite3.connect(db)
    conn.executescript(_V4_DDL)
    conn.execute("PRAGMA user_version = 4")
    conn.commit()
    conn.close()

    from d3bs.core.workflow.store import _MIGRATIONS

    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    _MIGRATIONS[5](conn)  # v5 only — must not touch edge_fires_json
    _MIGRATIONS[6](conn)  # v6 only — must not touch edge_fires_json either
    conn.execute("PRAGMA user_version = 6")
    conn.commit()

    cols = {row["name"] for row in conn.execute("PRAGMA table_info(workflow_runs)").fetchall()}
    assert "edge_fires_json" in cols
    assert conn.execute("PRAGMA user_version").fetchone()[0] == 6
    conn.close()


# ---------------------------------------------------------------------------
#  Backend contract (shared with the Postgres backend in tests/integration)
# ---------------------------------------------------------------------------


class TestSqliteStoreContract(StoreContractMixin):
    @pytest.fixture
    def store(self) -> WorkflowStore:
        return WorkflowStore(":memory:")
