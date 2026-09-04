"""Durable run/checkpoint store for the workflow engine.

Connection conventions copied from the legacy ``FollowupStore`` (removed
in Phase 3; it was the one store shape that supported ``":memory:"``
tests): a single lazily-opened persistent
connection in autocommit mode (``isolation_level=None`` — every statement
is a durable checkpoint), WAL, guarded by an ``asyncio.Lock``, sync work
pushed through ``asyncio.to_thread``.

Design rules (see the Phase 1 plan):

- ``workflow_runs.doc_json`` snapshots the full document — resume never
  re-reads doc files.
- Channels, frontier, and limit counters are **derived** from
  ``node_executions``; ``edge_fires`` are rows too (the ``edge_fires``
  table — see ``store_protocol.EdgeFire``), derived the same way. Only
  ``runs.wake_at`` is denormalized (MIN over open timer rows,
  maintained by :meth:`WorkflowStore.refresh_run_wake`). The legacy
  ``edge_fires_json`` column (superseded by the ``edge_fires`` table in
  v4) is dropped in v7 — see ``_apply_migration_v7`` for the SQLite
  version gate (``DROP COLUMN`` needs 3.35+). v5 and v6 are no-ops
  here: they exist only to keep this store's version numbers aligned
  with the hosted Postgres migration numbers (``hosted/migrations/``'s
  0005 is ``tenant_limits``, 0006 is ``claim_cap_index`` — both
  Postgres/hosted-only; no ``tenants``/per-tenant concurrency concept
  exists on this single-tenant backend for either to apply to).
- Exactly-once: a ``started`` execution row is persisted *before* any
  work; action nodes additionally journal ``pending`` before invocation
  and ``done`` + result after, keyed by ``idem_key = "<node_id>:<seq>"``
  which stays stable across crash-resume (resume reuses the seq).
- Owner-epoch fencing (Phase 2.1): every run-keyed write takes an
  ``epoch`` kwarg and is a no-op — 0 rows affected, ``StaleOwnerError``
  — unless it still matches the run's CURRENT ``owner_epoch``. SQLite
  has only one process/connection, so this mostly guards against two
  ``WorkflowEngine`` instances (or two concurrent ``execute``/``resume``
  calls on the same engine) racing the same run — see
  ``store_protocol.py``'s module docstring for the full invariant,
  which is identical across both backends.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import sqlite3
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

_log = logging.getLogger(__name__)

# PR 5.2: `sync_schedule`/`claim_due_schedules` compute `next_fire_at`
# from the cron expression themselves (never trust a caller-supplied
# value) — no cycle: cron.py imports neither this module nor
# store_protocol.
from .cron import CronError, next_after, parse_cron  # noqa: E402

# StaleOwnerError lives on the engine (a WorkflowEngineError subclass —
# see engine.py's docstring for why); the store raises it, the engine
# defines/catches it. No cycle: engine.py never imports this module.
from .engine import StaleOwnerError  # noqa: E402

# `stranded_fire_targets` excludes terminal sentinels (never real
# execution rows) from its NOT-EXISTS check — see that method's
# docstring. No cycle: schema.py imports neither this module nor
# store_protocol.
from .schema import TERMINAL_SENTINELS  # noqa: E402

# Row types + status Literals live in store_protocol (shared with the
# Postgres backend); re-exported here for compatibility.
from .store_protocol import (  # noqa: E402
    DEFAULT_TENANT,
    AgentRow,
    EdgeFire,
    ExecRow,
    ExecStatus,
    JournalRow,
    NodeKind,
    RevisionRow,
    RunRow,
    RunStatus,
    ScheduleRow,
    StoreClosedError,
    WorkflowRow,
    parse_dt,
)

__all__ = [
    "DEFAULT_TENANT",
    "ExecRow",
    "ExecStatus",
    "JournalRow",
    "NodeKind",
    "RevisionRow",
    "RunRow",
    "RunStatus",
    "ScheduleRow",
    "SqliteWorkflowStore",
    "StoreClosedError",
    "WorkflowRow",
    "WorkflowStore",
    "default_db_path",
]

#: v8 = PR 5.5's workflow document revisions (`workflows.rev` +
#: `workflow_revisions`); v9 = PR 5.2's `schedule` trigger binding
#: (`workflow_schedules`) — renumbered from a nominally-earlier slot
#: to 9 at rebase, since 5.5 merged into origin/main first (this
#: repo's "whichever PR merges later renumbers" rule for concurrent
#: worktree agents).
_SCHEMA_VERSION = 9

_SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id          TEXT PRIMARY KEY,
    workflow_name   TEXT NOT NULL,
    doc_json        TEXT NOT NULL,
    trigger_json    TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'running',
    status_reason   TEXT,
    wake_at         TEXT,
    -- v4/2.1: bumped by acquire_run every time a drive starts/resumes;
    -- every run-keyed write below is fenced against it (see the module
    -- docstring and store_protocol.py).
    owner_epoch     INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_wf_runs_status ON workflow_runs (status);
CREATE INDEX IF NOT EXISTS idx_wf_runs_wake
    ON workflow_runs (wake_at) WHERE wake_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS node_executions (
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
CREATE INDEX IF NOT EXISTS idx_wf_exec_run_node ON node_executions (run_id, node_id);

CREATE TABLE IF NOT EXISTS action_journal (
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

-- v2: user-authored workflow documents (web CRUD). YAML text is the
-- stored source of truth; layout_json is the visual editor's position
-- sidecar (never part of the document — NodeSpec is extra="forbid").
-- v8/5.5: `rev` is the document's current revision number — see
-- `workflow_revisions` below and `put_workflow`'s docstring.
CREATE TABLE IF NOT EXISTS workflows (
    name        TEXT PRIMARY KEY,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    rev         INTEGER NOT NULL DEFAULT 1,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

-- v8/5.5: append-only revision history for `workflows` (PR 5.5, plan
-- §3 item 12). One row per (name, rev) — `put_workflow` appends a row
-- here (and bumps `workflows.rev`) exactly when the stored yaml text
-- changes; a layout-only save or a no-op re-PUT does neither. Cascades
-- on `workflows` delete (`ON DELETE CASCADE`, honored because
-- `_ensure_conn` turns on `PRAGMA foreign_keys`). Pruned to the newest
-- `D3BS_WORKFLOW_REVISIONS_KEEP` rows per workflow after each insert
-- (see `_prune_revisions`).
CREATE TABLE IF NOT EXISTS workflow_revisions (
    name        TEXT NOT NULL REFERENCES workflows(name) ON DELETE CASCADE,
    rev         INTEGER NOT NULL,
    yaml        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    created_by  TEXT,
    message     TEXT,
    PRIMARY KEY (name, rev)
);
CREATE INDEX IF NOT EXISTS idx_wf_revisions_name ON workflow_revisions (name, rev DESC);

-- v3: stored agent definitions (web CRUD). Complete specs, not sparse
-- overlays; a row whose name matches a builtin shadows it. parameters
-- are derived from the Jinja template at load time, never stored.
CREATE TABLE IF NOT EXISTS agents (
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

-- v4/2.1: edge fires as rows — one per (run_id, from_execution_seq,
-- edge_index). max_fires and "did this completed execution's edges
-- already fire" are both derived from this table (see
-- store_protocol.EdgeFire / edge_fire_counts / fired_edge_indices).
-- The unique key makes a replayed re-fire a harmless no-op insert.
CREATE TABLE IF NOT EXISTS edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq INTEGER NOT NULL,
    edge_index         INTEGER NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TEXT NOT NULL,
    epoch              INTEGER NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);

-- v9/5.2: the `schedule` trigger's binding — one row per workflow
-- (single-tenant here; the hosted Postgres backend keys on
-- (tenant_id, workflow_name) instead — see _0009_workflow_schedules).
-- `next_fire_at` is the sole scheduling signal the WakeScheduler's
-- schedule pass polls (`claim_due_schedules`); `enabled` is reserved
-- for a future pause/resume toggle (always 1 today).
CREATE TABLE IF NOT EXISTS workflow_schedules (
    workflow_name   TEXT PRIMARY KEY,
    cron            TEXT NOT NULL,
    timezone        TEXT NOT NULL,
    next_fire_at    TEXT,
    last_fired_at   TEXT,
    last_run_id     TEXT,
    enabled         INTEGER NOT NULL DEFAULT 1,
    updated_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wf_schedules_next_fire
    ON workflow_schedules (next_fire_at) WHERE next_fire_at IS NOT NULL;
"""

_MIGRATION_V2 = """
CREATE TABLE IF NOT EXISTS workflows (
    name        TEXT PRIMARY KEY,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
"""

_MIGRATION_V3 = """
-- v3: stored agent definitions (web CRUD). Complete specs, not sparse
-- overlays; a row whose name matches a builtin shadows it. parameters
-- are derived from the Jinja template at load time, never stored.
CREATE TABLE IF NOT EXISTS agents (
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
"""

_MIGRATION_V4 = """
-- v4: run cancel/stop (PR 2.3) + owner-epoch fencing + fires-as-rows
-- (Phase 2.1/2.2), merged into one migration step. `edge_fires` is a
-- genuinely NEW table, so `CREATE TABLE IF NOT EXISTS` is safe to run
-- unconditionally here even for an existing database being migrated
-- forward (unlike `_SCHEMA` above, which only ever runs for a
-- genuinely fresh database — see `_migrate`'s docstring). The
-- `cancel_requested`/`owner_epoch` COLUMNS on the EXISTING
-- `workflow_runs` table are a different story: `IF NOT EXISTS` cannot
-- add a column, and SQLite has no `ADD COLUMN IF NOT EXISTS` — those
-- are guarded explicitly in `_apply_migration_v4` below via a
-- `PRAGMA table_info` check instead.
CREATE TABLE IF NOT EXISTS edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq INTEGER NOT NULL,
    edge_index         INTEGER NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TEXT NOT NULL,
    epoch              INTEGER NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);
"""


_MIGRATION_V9 = """
-- v9/5.2: the `schedule` trigger's binding — see `_SCHEMA` above for
-- the column-by-column rationale (identical DDL; this is the
-- migrated-database path for an EXISTING database that predates PR
-- 5.2).
CREATE TABLE IF NOT EXISTS workflow_schedules (
    workflow_name   TEXT PRIMARY KEY,
    cron            TEXT NOT NULL,
    timezone        TEXT NOT NULL,
    next_fire_at    TEXT,
    last_fired_at   TEXT,
    last_run_id     TEXT,
    enabled         INTEGER NOT NULL DEFAULT 1,
    updated_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wf_schedules_next_fire
    ON workflow_schedules (next_fire_at) WHERE next_fire_at IS NOT NULL;
"""


def _apply_migration_v2(conn: sqlite3.Connection) -> None:
    conn.executescript(_MIGRATION_V2)


def _apply_migration_v3(conn: sqlite3.Connection) -> None:
    conn.executescript(_MIGRATION_V3)


def _apply_migration_v4(conn: sqlite3.Connection) -> None:
    """v4 = run cancel/stop (PR 2.3) + owner-epoch fencing/fires-as-rows
    (Phase 2.1/2.2), merged into one step. ``edge_fires`` is a
    genuinely NEW table, so the unconditional ``CREATE TABLE IF NOT
    EXISTS`` in ``_MIGRATION_V4`` is always safe to run. ``cancel_requested``
    and ``owner_epoch`` are new COLUMNS on the EXISTING ``workflow_runs``
    table — SQLite has no ``ADD COLUMN IF NOT EXISTS``, so each is
    guarded explicitly: a ``workflow_runs`` table created fresh via the
    CURRENT ``_SCHEMA`` (which already declares both) already has them
    even though ``user_version`` was left/forced below 4 (e.g. by a
    test that partially resets a database without recreating every
    table)."""
    conn.executescript(_MIGRATION_V4)
    cols = {
        row["name"] for row in conn.execute("PRAGMA table_info(workflow_runs)").fetchall()
    }
    if "cancel_requested" not in cols:
        conn.execute(
            "ALTER TABLE workflow_runs ADD COLUMN"
            " cancel_requested INTEGER NOT NULL DEFAULT 0"
        )
    if "owner_epoch" not in cols:
        conn.execute(
            "ALTER TABLE workflow_runs ADD COLUMN"
            " owner_epoch INTEGER NOT NULL DEFAULT 0"
        )


def _apply_migration_v5(
    conn: sqlite3.Connection,  # noqa: ARG001 - must match Callable[[sqlite3.Connection], None]
) -> None:
    """v5: a deliberate no-op on this backend. Kept in step with the
    hosted Postgres migration numbering (``hosted/migrations/``'s 0005
    is ``tenant_limits`` — a column on the ``tenants`` table, which
    doesn't exist on this single-tenant SQLite backend) purely so a PR
    that touches both stores can keep saying "PR N is step N" without
    the two numbering schemes silently drifting apart. Nothing to
    apply, nothing to guard."""
    return


def _apply_migration_v6(
    conn: sqlite3.Connection,  # noqa: ARG001 - must match Callable[[sqlite3.Connection], None]
) -> None:
    """v6: also a deliberate no-op, for the same reason as v5.
    ``hosted/migrations/``'s 0006 is ``claim_cap_index`` — a Postgres
    index supporting the per-tenant concurrency cap's running-count
    aggregate (``hosted/lease.py``'s ``claim_due_runs``); this
    single-tenant SQLite backend has no per-tenant concurrency cap and
    no equivalent query to index. Nothing to apply, nothing to guard."""
    return


def _apply_migration_v7(conn: sqlite3.Connection) -> None:
    """v7: drop the legacy ``edge_fires_json`` column — superseded by
    the ``edge_fires`` table in v4 (see ``_apply_migration_v4``); no
    code in this module has read or written it since. SQLite only
    gained ``ALTER TABLE ... DROP COLUMN`` in 3.35.0 (2021-03-12), and
    the bundled ``sqlite3`` module's version tracks the Python
    interpreter it ships with, not something a single install can
    upgrade independently — so this is guarded at runtime: on 3.35+ the
    column is actually dropped; on an older build it is left in place
    (a warning is logged once). Leaving it behind is harmless — it is
    already write-only-by-nobody and read-by-nobody — just cosmetic;
    a database that later runs under a newer Python picks up the drop
    on ITS next migration pass, since ``PRAGMA user_version`` only
    advances once this function actually returns without raising, and
    ``_migrate`` unconditionally re-invokes every step from the
    recorded version forward (idempotent by construction: the
    ``"edge_fires_json" not in cols`` guard below makes a repeat call a
    no-op once the column really is gone)."""
    cols = {
        row["name"] for row in conn.execute("PRAGMA table_info(workflow_runs)").fetchall()
    }
    if "edge_fires_json" not in cols:
        return
    if sqlite3.sqlite_version_info >= (3, 35):
        conn.execute("ALTER TABLE workflow_runs DROP COLUMN edge_fires_json")
    else:
        _log.warning(
            "sqlite3 %s (< 3.35) cannot DROP COLUMN — leaving the unused"
            " edge_fires_json column in place on workflow_runs (harmless:"
            " nothing reads or writes it)",
            sqlite3.sqlite_version,
        )


_MIGRATION_V8_REVISIONS_TABLE = """
CREATE TABLE IF NOT EXISTS workflow_revisions (
    name        TEXT NOT NULL REFERENCES workflows(name) ON DELETE CASCADE,
    rev         INTEGER NOT NULL,
    yaml        TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    created_by  TEXT,
    message     TEXT,
    PRIMARY KEY (name, rev)
);
CREATE INDEX IF NOT EXISTS idx_wf_revisions_name ON workflow_revisions (name, rev DESC);
"""


def _apply_migration_v8(conn: sqlite3.Connection) -> None:
    """v8: workflow document revisions (PR 5.5, plan §3 item 12 —
    see the numbering note on ``_SCHEMA_VERSION`` above).

    Three parts, applied unconditionally/idempotently:

    1. ``workflows.rev`` (new column, ``DEFAULT 1``) — SQLite has no
       ``ADD COLUMN IF NOT EXISTS``, so guarded the same way v4 guards
       ``owner_epoch``/``cancel_requested``: a ``PRAGMA table_info``
       check first.
    2. ``workflow_revisions`` (genuinely new table) — safe to
       ``CREATE TABLE IF NOT EXISTS`` unconditionally, same reasoning
       as v4's ``edge_fires``.
    3. Backfill: every PRE-EXISTING ``workflows`` row gets a synthetic
       rev-1 history row stamped ``created_by='migration'`` — a
       database that had documents saved before this PR must not
       suddenly report "no history" for them. ``INSERT OR IGNORE``
       (the ``(name, rev)`` PK) makes a repeat call of this whole
       function a no-op on the parts already applied, matching every
       other migration step's re-run safety.
    """
    cols = {
        row["name"] for row in conn.execute("PRAGMA table_info(workflows)").fetchall()
    }
    if "rev" not in cols:
        conn.execute("ALTER TABLE workflows ADD COLUMN rev INTEGER NOT NULL DEFAULT 1")
    conn.executescript(_MIGRATION_V8_REVISIONS_TABLE)
    conn.execute(
        "INSERT OR IGNORE INTO workflow_revisions"
        " (name, rev, yaml, created_at, created_by, message)"
        " SELECT name, 1, yaml, updated_at, 'migration', NULL FROM workflows"
    )


def _apply_migration_v9(conn: sqlite3.Connection) -> None:
    """v9/5.2: the `schedule` trigger binding table — see `_MIGRATION_V9`."""
    conn.executescript(_MIGRATION_V9)


#: Applied in order, starting from ``version + 1``, to bring an
#: existing database up to ``_SCHEMA_VERSION`` — see
#: ``SqliteWorkflowStore._migrate``. A NEW schema change always adds a
#: new ``_apply_migration_vN`` entry here and bumps ``_SCHEMA_VERSION``;
#: ``_SCHEMA`` above is the baseline for a fresh database and should
#: also gain the equivalent change so a new install and a migrated one
#: end up identical. Each entry is a callable (not a raw script) so a
#: migration that needs SQLite-specific guarding — v4 has no
#: ``ADD COLUMN IF NOT EXISTS`` to lean on, v7 has no
#: ``DROP COLUMN IF EXISTS`` at all pre-3.35 — can do so without
#: special-casing the loop in ``_migrate``. v5 and v6 are deliberate
#: no-ops (see their own docstrings — numbering-alignment with the
#: hosted Postgres migrations, not real SQLite schema changes).
_MIGRATIONS: dict[int, Callable[[sqlite3.Connection], None]] = {
    2: _apply_migration_v2,
    3: _apply_migration_v3,
    4: _apply_migration_v4,
    5: _apply_migration_v5,
    6: _apply_migration_v6,
    7: _apply_migration_v7,
    8: _apply_migration_v8,
    9: _apply_migration_v9,
}


def default_db_path() -> Path:
    """``${D3BS_STATE_DIR:-$XDG_STATE_HOME:-~/.local/state}/d3bs/workflows.db``.

    Durable by default — deliberately unlike the daemon's tempdir stores.
    """
    root = os.environ.get("D3BS_STATE_DIR")
    if root is None:
        root = os.environ.get("XDG_STATE_HOME") or str(Path.home() / ".local" / "state")
    p = Path(root) / "d3bs"
    p.mkdir(parents=True, exist_ok=True)
    return p / "workflows.db"


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _dt(text: str | None) -> datetime | None:
    return parse_dt(text)


def _run_from_row(row: sqlite3.Row) -> RunRow:
    created = _dt(row["created_at"])
    updated = _dt(row["updated_at"])
    assert created is not None and updated is not None
    return RunRow(
        run_id=row["run_id"],
        workflow_name=row["workflow_name"],
        doc_json=row["doc_json"],
        trigger=json.loads(row["trigger_json"]),
        status=row["status"],
        status_reason=row["status_reason"],
        wake_at=_dt(row["wake_at"]),
        created_at=created,
        updated_at=updated,
        owner_epoch=row["owner_epoch"],
    )


def _exec_from_row(row: sqlite3.Row) -> ExecRow:
    started = _dt(row["started_at"])
    assert started is not None
    return ExecRow(
        run_id=row["run_id"],
        seq=row["seq"],
        node_id=row["node_id"],
        node_kind=row["node_kind"],
        attempt=row["attempt"],
        status=row["status"],
        wake_at=_dt(row["wake_at"]),
        started_at=started,
        finished_at=_dt(row["finished_at"]),
        outputs=json.loads(row["outputs_json"]) if row["outputs_json"] else {},
        error=row["error"],
        token_usage=json.loads(row["token_usage_json"]) if row["token_usage_json"] else None,
    )


def _workflow_from_row(row: sqlite3.Row) -> WorkflowRow:
    return WorkflowRow(
        name=row["name"],
        yaml=row["yaml"],
        layout=json.loads(row["layout_json"]) if row["layout_json"] else None,
        created_at=datetime.fromisoformat(row["created_at"]),
        updated_at=datetime.fromisoformat(row["updated_at"]),
        rev=int(row["rev"]),
    )


def _revision_from_row(row: sqlite3.Row, *, with_yaml: bool = False) -> RevisionRow:
    return RevisionRow(
        name=row["name"],
        rev=int(row["rev"]),
        created_at=datetime.fromisoformat(row["created_at"]),
        created_by=row["created_by"],
        message=row["message"],
        size_bytes=int(row["size_bytes"]),
        yaml=row["yaml"] if with_yaml else None,
    )


def _revisions_keep() -> int:
    """``D3BS_WORKFLOW_REVISIONS_KEEP`` (default 200, floor 1) — read
    fresh on every call (not module-level) so tests can override it via
    ``monkeypatch.setenv`` without reimporting this module (mirrors
    ``core.config.resolve_tenant_max_concurrent_runs``)."""
    raw = os.environ.get("D3BS_WORKFLOW_REVISIONS_KEEP", "200")
    try:
        n = int(raw)
    except ValueError:
        n = 200
    return max(1, n)


def _schedule_from_row(row: sqlite3.Row) -> ScheduleRow:
    return ScheduleRow(
        workflow_name=row["workflow_name"],
        cron=row["cron"],
        timezone=row["timezone"],
        next_fire_at=_dt(row["next_fire_at"]),
        last_fired_at=_dt(row["last_fired_at"]),
        last_run_id=row["last_run_id"],
        enabled=bool(row["enabled"]),
        updated_at=datetime.fromisoformat(row["updated_at"]),
    )


def _check_epoch(conn: sqlite3.Connection, run_id: str, epoch: int) -> None:
    """Fencing precondition for a run-keyed write (Phase 2.1): raise
    StaleOwnerError unless ``run_id`` currently exists with EXACTLY
    ``owner_epoch == epoch``. Called at the top of each fenced write's
    ``_do()`` — SQLite has one connection guarded by the store's
    ``asyncio.Lock``, so this check-then-write is atomic with respect
    to every other coroutine using this store."""
    row = conn.execute(
        "SELECT owner_epoch FROM workflow_runs WHERE run_id = ?", (run_id,)
    ).fetchone()
    if row is None:
        raise StaleOwnerError(f"run {run_id!r} does not exist")
    current = int(row["owner_epoch"])
    if current != epoch:
        raise StaleOwnerError(
            f"run {run_id!r}: stale owner_epoch {epoch} (current {current}) "
            "— a later acquirer already took over this run"
        )


def _agent_from_row(row: sqlite3.Row) -> AgentRow:
    return AgentRow(
        name=row["name"],
        description=row["description"],
        prompt_template=row["prompt_template"],
        model=row["model"],
        tools=json.loads(row["tools_json"]),
        max_iterations=row["max_iterations"],
        timeout_seconds=row["timeout_seconds"],
        hooks=json.loads(row["hooks_json"]),
        created_at=datetime.fromisoformat(row["created_at"]),
        updated_at=datetime.fromisoformat(row["updated_at"]),
    )


class SqliteWorkflowStore:
    """SQLite-backed run/checkpoint store. All methods are async.

    Single-tenant by design: every row belongs to tenant ``"default"``
    and ``scoped()`` returns ``self`` — the self-hosted `d3bs web`
    contract is untouched by hosted-mode tenancy.
    """

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        self._conn: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()
        self._initialized = False
        #: M12: a store instance is single-use — once ``close()`` runs,
        #: every subsequent call (including a re-entrant ``init()``)
        #: raises ``StoreClosedError`` instead of transparently
        #: reopening the database out from under whatever closed it.
        self._closed = False

    def scoped(self, tenant_id: str) -> SqliteWorkflowStore:  # noqa: ARG002 - Protocol parity; single-tenant store
        return self

    async def _raw_execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        """Test seam: one raw statement (dialect-specific; tests only) —
        so tests never reach into the connection object directly."""

        def _do() -> None:
            self._ensure_conn().execute(sql, params)

        await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Lifecycle
    # ------------------------------------------------------------------

    def _ensure_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            if self._closed:
                # M12: never transparently reopen after close() — a
                # caller that reaches here bypassed init()/_run_locked's
                # own guard (e.g. the ``_raw_execute`` test seam) and
                # would otherwise silently resurrect a closed database.
                raise StoreClosedError(
                    "SqliteWorkflowStore is closed; a store instance is single-use"
                )
            # One persistent connection: per-call connections would give
            # ":memory:" tests a private empty DB each call. autocommit
            # (isolation_level=None) makes every statement a checkpoint.
            conn = sqlite3.connect(
                self._db_path, isolation_level=None, check_same_thread=False
            )
            conn.row_factory = sqlite3.Row
            with contextlib.suppress(sqlite3.OperationalError):
                conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")
            # A second process (CLI status alongside `d3bs web`) should wait
            # briefly rather than fail with "database is locked".
            conn.execute("PRAGMA busy_timeout=5000")
            self._conn = conn
        return self._conn

    async def _shielded_thread(self, fn: Any) -> Any:
        """Run ``fn`` in a worker thread, shielding the awaiting
        coroutine from cancellation until the thread actually finishes.

        Shared by ``init``/``close``/``_run_locked`` (M12): a worker
        thread cannot be interrupted, so letting the awaiter be
        cancelled mid-thread would let a concurrent ``close()`` yank the
        sqlite connection out from under still-running C code — a
        segfault, not an exception (seen on CI: scheduler task cancelled
        during list_due, then store.close())."""
        inner = asyncio.ensure_future(asyncio.to_thread(fn))
        try:
            return await asyncio.shield(inner)
        except asyncio.CancelledError:
            await asyncio.wait({inner})
            raise

    async def init(self) -> None:
        if self._closed:
            raise StoreClosedError(
                "SqliteWorkflowStore is closed; a store instance is single-use"
            )
        if self._initialized:
            return
        async with self._lock:
            if self._closed:
                raise StoreClosedError(
                    "SqliteWorkflowStore is closed; a store instance is single-use"
                )
            if self._initialized:
                return

            def _do() -> None:
                self._migrate(self._ensure_conn())

            await self._shielded_thread(_do)
            self._initialized = True

    def _migrate(self, conn: sqlite3.Connection) -> None:
        """Version check happens BEFORE any DDL runs — this is the
        fix for L12 (SQLite migrations were no-ops): the old code ran
        the full ``_SCHEMA`` unconditionally, THEN checked the
        version, so every stepwise migration below only ever saw
        tables ``_SCHEMA`` had already created via its own
        ``IF NOT EXISTS`` and applied nothing. A fresh database
        (``user_version`` 0) gets the current baseline schema in one
        shot; an existing database applies each stepwise migration
        from its recorded version forward — the only path that
        actually exercises those migration scripts (see
        ``tests/unit/test_workflow_store.py::test_v1_ddl_db_migrates_forward``,
        which opens a database built from a literal copy of the
        original v1 DDL, not from ``_SCHEMA`` with tables dropped back
        out)."""
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            conn.executescript(_SCHEMA)
            conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
        elif version < _SCHEMA_VERSION:
            for v in range(version + 1, _SCHEMA_VERSION + 1):
                _MIGRATIONS[v](conn)
            conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
        elif version > _SCHEMA_VERSION:
            raise RuntimeError(
                f"workflow db schema version {version} is newer than "
                f"supported {_SCHEMA_VERSION}"
            )

    async def close(self) -> None:
        """Idempotent; permanently retires this store instance (M12) —
        unlike the old behavior, this never resets ``_initialized`` for
        a later reopen. Shielded the same way ``_run_locked`` is: the
        closing thread always finishes before this returns, even if the
        awaiting caller is itself cancelled."""
        async with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._conn is not None:
                conn = self._conn
                self._conn = None
                await self._shielded_thread(conn.close)

    async def _run_locked(self, fn: Any) -> Any:
        await self.init()
        async with self._lock:
            if self._closed:
                raise StoreClosedError(
                    "SqliteWorkflowStore is closed; a store instance is single-use"
                )
            return await self._shielded_thread(fn)

    # ------------------------------------------------------------------
    #  Runs
    # ------------------------------------------------------------------

    async def create_run(
        self,
        *,
        run_id: str,
        workflow_name: str,
        doc_json: str,
        trigger: dict[str, Any],
        created_at: datetime | None = None,
        start_parked: bool = False,
        # Single-tenant SQLite has no distributed lease columns; these
        # exist only for Protocol parity with the hosted Postgres store
        # (see store_protocol.py) and are otherwise unused here.
        lease_owner: str | None = None,  # noqa: ARG002 - Protocol parity, see comment above
        lease_expires_at: datetime | None = None,  # noqa: ARG002 - Protocol parity, see comment above
    ) -> None:
        def _do() -> None:
            # The engine passes its (injectable) clock's time so semantic
            # timestamps (max_duration deadlines) share one time source.
            now = created_at.isoformat() if created_at else _now()
            status = "parked" if start_parked else "running"
            wake_at = now if start_parked else None
            self._ensure_conn().execute(
                "INSERT INTO workflow_runs "
                "(run_id, workflow_name, doc_json, trigger_json, status, wake_at,"
                " created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (run_id, workflow_name, doc_json, json.dumps(trigger), status,
                 wake_at, now, now),
            )

        await self._run_locked(_do)

    async def get_run(self, run_id: str) -> RunRow | None:
        def _do() -> RunRow | None:
            row = (
                self._ensure_conn()
                .execute("SELECT * FROM workflow_runs WHERE run_id = ?", (run_id,))
                .fetchone()
            )
            return _run_from_row(row) if row else None

        return await self._run_locked(_do)

    async def acquire_run(
        self,
        run_id: str,
        *,
        expected_epoch: int,
        allowed_statuses: Sequence[RunStatus],
    ) -> int | None:
        def _do() -> int | None:
            conn = self._ensure_conn()
            placeholders = ",".join("?" for _ in allowed_statuses)
            cur = conn.execute(
                "UPDATE workflow_runs SET owner_epoch = owner_epoch + 1,"
                " status = 'running', updated_at = ?"
                f" WHERE run_id = ? AND owner_epoch = ? AND status IN ({placeholders})",
                (_now(), run_id, expected_epoch, *allowed_statuses),
            )
            if cur.rowcount == 0:
                return None
            row = conn.execute(
                "SELECT owner_epoch FROM workflow_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return int(row["owner_epoch"])

        return await self._run_locked(_do)

    async def set_run_status(
        self,
        run_id: str,
        status: RunStatus,
        *,
        reason: str | None = None,
        epoch: int,
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            # Invariant: wake_at is only meaningful while parked.
            conn.execute(
                "UPDATE workflow_runs SET status = ?, status_reason = ?,"
                " updated_at = ?,"
                " wake_at = CASE WHEN ? = 'parked' THEN wake_at ELSE NULL END"
                " WHERE run_id = ?",
                (status, reason, _now(), status, run_id),
            )

        await self._run_locked(_do)

    async def refresh_run_wake(self, run_id: str, *, epoch: int) -> datetime | None:
        """Recompute ``runs.wake_at`` = MIN(open timer wake_at). Invariant home."""

        def _do() -> datetime | None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            row = conn.execute(
                "SELECT MIN(wake_at) AS w FROM node_executions"
                " WHERE run_id = ? AND status = 'started' AND wake_at IS NOT NULL",
                (run_id,),
            ).fetchone()
            wake = row["w"]
            conn.execute(
                "UPDATE workflow_runs SET wake_at = ?, updated_at = ? WHERE run_id = ?",
                (wake, _now(), run_id),
            )
            return _dt(wake)

        return await self._run_locked(_do)

    async def request_cancel(self, run_id: str, *, reason: str) -> RunStatus | None:
        """See ``WorkflowStore.request_cancel``: sets the flag and, for a
        currently-parked run, performs the immediate cancelled
        transition in the SAME statement — the CASE arms all read the
        row's status as it stood before this UPDATE, so a run that was
        'running' the instant this runs only gets the flag."""

        def _do() -> RunStatus | None:
            conn = self._ensure_conn()
            now = _now()
            cur = conn.execute(
                "UPDATE workflow_runs SET"
                " cancel_requested = 1,"
                " status = CASE WHEN status = 'parked' THEN 'cancelled' ELSE status END,"
                " status_reason = CASE WHEN status = 'parked' THEN ? ELSE status_reason END,"
                " wake_at = CASE WHEN status = 'parked' THEN NULL ELSE wake_at END,"
                " updated_at = ?"
                " WHERE run_id = ? AND status IN ('running', 'parked')",
                (reason, now, run_id),
            )
            if cur.rowcount == 0:
                return None
            row = conn.execute(
                "SELECT status FROM workflow_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return row["status"] if row is not None else None

        return await self._run_locked(_do)

    async def cancel_requested(self, run_id: str) -> bool:
        def _do() -> bool:
            row = (
                self._ensure_conn()
                .execute(
                    "SELECT cancel_requested FROM workflow_runs WHERE run_id = ?",
                    (run_id,),
                )
                .fetchone()
            )
            return bool(row["cancel_requested"]) if row is not None else False

        return await self._run_locked(_do)

    async def list_runs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: RunStatus | None = None,
        workflow: str | None = None,
    ) -> list[RunRow]:
        def _do() -> list[RunRow]:
            where: list[str] = []
            params: list[object] = []
            if status is not None:
                where.append("status = ?")
                params.append(status)
            if workflow is not None:
                where.append("workflow_name = ?")
                params.append(workflow)
            clause = f" WHERE {' AND '.join(where)}" if where else ""
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT * FROM workflow_runs"
                    f"{clause} ORDER BY updated_at DESC LIMIT ? OFFSET ?",
                    (*params, limit, offset),
                )
                .fetchall()
            )
            return [_run_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def run_status_counts(self) -> dict[str, int]:
        """Run counts grouped by status (the dashboard stat cards)."""

        def _do() -> dict[str, int]:
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT status, COUNT(*) AS n FROM workflow_runs GROUP BY status"
                )
                .fetchall()
            )
            return {str(r["status"]): int(r["n"]) for r in rows}

        return await self._run_locked(_do)

    async def list_due(self, *, now: datetime) -> list[RunRow]:
        """Parked runs whose wake_at has passed (the WakeScheduler query)."""

        def _do() -> list[RunRow]:
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT * FROM workflow_runs WHERE status = 'parked'"
                    " AND wake_at IS NOT NULL AND wake_at <= ?"
                    " ORDER BY wake_at ASC",
                    (now.isoformat(),),
                )
                .fetchall()
            )
            return [_run_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def list_parked(self) -> list[RunRow]:
        def _do() -> list[RunRow]:
            rows = (
                self._ensure_conn()
                .execute("SELECT * FROM workflow_runs WHERE status = 'parked'")
                .fetchall()
            )
            return [_run_from_row(r) for r in rows]

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Node executions
    # ------------------------------------------------------------------

    async def begin_execution(
        self,
        *,
        run_id: str,
        node_id: str,
        node_kind: NodeKind,
        attempt: int = 1,
        wake_at: datetime | None = None,
        epoch: int,
    ) -> int:
        """Persist a ``started`` row BEFORE any work; returns its seq.

        seq assignment happens inside the store lock — concurrent branches
        cannot collide.
        """

        def _do() -> int:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS s FROM node_executions"
                " WHERE run_id = ?",
                (run_id,),
            ).fetchone()
            seq = int(row["s"])
            conn.execute(
                "INSERT INTO node_executions"
                " (run_id, seq, node_id, node_kind, attempt, status, wake_at,"
                "  started_at) VALUES (?, ?, ?, ?, ?, 'started', ?, ?)",
                (
                    run_id,
                    seq,
                    node_id,
                    node_kind,
                    attempt,
                    wake_at.isoformat() if wake_at else None,
                    _now(),
                ),
            )
            return seq

        return await self._run_locked(_do)

    async def update_execution_attempt(
        self, run_id: str, seq: int, attempt: int, *, epoch: int
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            conn.execute(
                "UPDATE node_executions SET attempt = ? WHERE run_id = ? AND seq = ?",
                (attempt, run_id, seq),
            )

        await self._run_locked(_do)

    async def complete_execution(
        self,
        run_id: str,
        seq: int,
        *,
        status: ExecStatus,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        token_usage: dict[str, Any] | None = None,
        fires: Sequence[EdgeFire] | None = None,
        epoch: int,
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            now = _now()
            conn.execute(
                "UPDATE node_executions SET status = ?, outputs_json = ?,"
                " error = ?, token_usage_json = ?, finished_at = ?, wake_at = NULL"
                " WHERE run_id = ? AND seq = ?",
                (
                    status,
                    json.dumps(outputs) if outputs is not None else None,
                    error,
                    json.dumps(token_usage) if token_usage is not None else None,
                    now,
                    run_id,
                    seq,
                ),
            )
            if fires:
                # 2.2: same lock/thread dispatch as the row update above —
                # one durable checkpoint, not a second round trip. Unique
                # key makes a re-derived fire (replay) a harmless no-op.
                conn.executemany(
                    "INSERT OR IGNORE INTO edge_fires"
                    " (run_id, from_execution_seq, edge_index, to_node_id,"
                    "  fired_at, epoch) VALUES (?, ?, ?, ?, ?, ?)",
                    [
                        (run_id, seq, f.edge_index, f.to_node_id, now, epoch)
                        for f in fires
                    ],
                )

        await self._run_locked(_do)

    async def edge_fire_counts(self, run_id: str) -> dict[str, int]:
        def _do() -> dict[str, int]:
            rows = self._ensure_conn().execute(
                "SELECT ne.node_id AS from_node, ef.edge_index, ef.to_node_id,"
                " COUNT(*) AS n"
                " FROM edge_fires ef JOIN node_executions ne"
                "   ON ef.run_id = ne.run_id AND ef.from_execution_seq = ne.seq"
                " WHERE ef.run_id = ?"
                " GROUP BY ne.node_id, ef.edge_index, ef.to_node_id",
                (run_id,),
            ).fetchall()
            return {
                f"{r['from_node']}->{r['to_node_id']}[{r['edge_index']}]": int(r["n"])
                for r in rows
            }

        return await self._run_locked(_do)

    async def fired_edge_indices(self, run_id: str, seq: int) -> set[int]:
        def _do() -> set[int]:
            rows = self._ensure_conn().execute(
                "SELECT edge_index FROM edge_fires"
                " WHERE run_id = ? AND from_execution_seq = ?",
                (run_id, seq),
            ).fetchall()
            return {int(r["edge_index"]) for r in rows}

        return await self._run_locked(_do)

    async def record_edge_fires(
        self, run_id: str, from_execution_seq: int, fires: Sequence[EdgeFire], *, epoch: int
    ) -> None:
        if not fires:
            return

        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            now = _now()
            conn.executemany(
                "INSERT OR IGNORE INTO edge_fires"
                " (run_id, from_execution_seq, edge_index, to_node_id,"
                "  fired_at, epoch) VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (run_id, from_execution_seq, f.edge_index, f.to_node_id, now, epoch)
                    for f in fires
                ],
            )

        await self._run_locked(_do)

    async def stranded_fire_targets(self, run_id: str) -> set[str]:
        def _do() -> set[str]:
            placeholders = ",".join("?" * len(TERMINAL_SENTINELS))
            rows = self._ensure_conn().execute(
                "SELECT DISTINCT ef.to_node_id FROM edge_fires ef"
                " WHERE ef.run_id = ?"
                f" AND ef.to_node_id NOT IN ({placeholders})"
                " AND NOT EXISTS ("
                "   SELECT 1 FROM node_executions ne"
                "   WHERE ne.run_id = ef.run_id AND ne.node_id = ef.to_node_id"
                "     AND ne.seq > ef.from_execution_seq"
                " )",
                (run_id, *TERMINAL_SENTINELS),
            ).fetchall()
            return {r["to_node_id"] for r in rows}

        return await self._run_locked(_do)

    async def list_executions(self, run_id: str, *, limit: int | None = None) -> list[ExecRow]:
        def _do() -> list[ExecRow]:
            sql = "SELECT * FROM node_executions WHERE run_id = ? ORDER BY seq ASC"
            args: tuple[Any, ...] = (run_id,)
            if limit is not None:
                sql += " LIMIT ?"
                args = (run_id, limit)
            rows = self._ensure_conn().execute(sql, args).fetchall()
            return [_exec_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def frontier(self, run_id: str) -> list[ExecRow]:
        """In-flight (``started``) rows — the crash-resume frontier."""

        def _do() -> list[ExecRow]:
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT * FROM node_executions WHERE run_id = ?"
                    " AND status = 'started' ORDER BY seq ASC",
                    (run_id,),
                )
                .fetchall()
            )
            return [_exec_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def channels(self, run_id: str) -> dict[str, ExecRow]:
        """Latest completed row per node id — the ``$nodes.*`` view."""

        def _do() -> dict[str, ExecRow]:
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT * FROM node_executions WHERE run_id = ?"
                    " AND status != 'started' ORDER BY seq ASC",
                    (run_id,),
                )
                .fetchall()
            )
            out: dict[str, ExecRow] = {}
            for r in rows:  # ascending seq: later rows overwrite earlier
                exec_row = _exec_from_row(r)
                out[exec_row.node_id] = exec_row
            return out

        return await self._run_locked(_do)

    async def counts(self, run_id: str) -> dict[str, int]:
        """Derived limit counters: total executions + LLM attempts."""

        def _do() -> dict[str, int]:
            conn = self._ensure_conn()
            total = conn.execute(
                "SELECT COUNT(*) AS c FROM node_executions WHERE run_id = ?",
                (run_id,),
            ).fetchone()["c"]
            llm = conn.execute(
                "SELECT COALESCE(SUM(attempt), 0) AS c FROM node_executions"
                " WHERE run_id = ? AND node_kind = 'agent'",
                (run_id,),
            ).fetchone()["c"]
            return {"node_executions": int(total), "llm_calls": int(llm)}

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Human/approval node mailbox (PR 5.1) — no DDL, outputs_json IS
    #  the mailbox. See store_protocol.WorkflowStore's docstring.
    # ------------------------------------------------------------------

    async def set_execution_outputs(
        self, run_id: str, seq: int, outputs: dict[str, Any], *, epoch: int
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            row = conn.execute(
                "SELECT outputs_json FROM node_executions"
                " WHERE run_id = ? AND seq = ? AND status = 'started'",
                (run_id, seq),
            ).fetchone()
            if row is None:
                return
            existing = json.loads(row["outputs_json"]) if row["outputs_json"] else {}
            merged = {**existing, **outputs}
            conn.execute(
                "UPDATE node_executions SET outputs_json = ?"
                " WHERE run_id = ? AND seq = ? AND status = 'started'",
                (json.dumps(merged), run_id, seq),
            )

        await self._run_locked(_do)

    async def submit_node_input(
        self, run_id: str, node_id: str, payload: dict[str, Any]
    ) -> ExecRow | None:
        def _do() -> ExecRow | None:
            conn = self._ensure_conn()
            run_row = conn.execute(
                "SELECT status FROM workflow_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            if run_row is None or run_row["status"] != "parked":
                return None
            # SQLite: one connection guarded by the store's own lock, so a
            # plain read-then-write inside this single `_do` is already
            # atomic with respect to every other coroutine using this
            # store — no CTE trickery needed here (unlike Postgres, which
            # has real concurrent connections).
            candidates = conn.execute(
                "SELECT * FROM node_executions"
                " WHERE run_id = ? AND node_id = ? AND node_kind = 'human'"
                "   AND status = 'started'"
                " ORDER BY seq DESC",
                (run_id, node_id),
            ).fetchall()
            target = None
            for row in candidates:
                outputs = json.loads(row["outputs_json"]) if row["outputs_json"] else {}
                if "decision" not in outputs:
                    target = row
                    break
            if target is None:
                return None
            outputs = json.loads(target["outputs_json"]) if target["outputs_json"] else {}
            merged = {**outputs, **payload}
            conn.execute(
                "UPDATE node_executions SET outputs_json = ?"
                " WHERE run_id = ? AND seq = ?",
                (json.dumps(merged), run_id, target["seq"]),
            )
            updated = conn.execute(
                "SELECT * FROM node_executions WHERE run_id = ? AND seq = ?",
                (run_id, target["seq"]),
            ).fetchone()
            return _exec_from_row(updated)

        return await self._run_locked(_do)

    async def waiting_inputs(self, run_id: str) -> list[ExecRow]:
        def _do() -> list[ExecRow]:
            rows = self._ensure_conn().execute(
                "SELECT * FROM node_executions"
                " WHERE run_id = ? AND node_kind = 'human' AND status = 'started'"
                " ORDER BY seq ASC",
                (run_id,),
            ).fetchall()
            out: list[ExecRow] = []
            for row in rows:
                outputs = json.loads(row["outputs_json"]) if row["outputs_json"] else {}
                if "decision" not in outputs:
                    out.append(_exec_from_row(row))
            return out

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Action journal
    # ------------------------------------------------------------------

    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str, epoch: int
    ) -> None:
        """Record ``pending`` before invoking the action. Retries overwrite."""

        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            conn.execute(
                "INSERT OR REPLACE INTO action_journal"
                " (run_id, idem_key, exec_seq, action, status, result_json,"
                "  created_at, finished_at)"
                " VALUES (?, ?, ?, ?, 'pending', NULL, ?, NULL)",
                (run_id, idem_key, exec_seq, action, _now()),
            )

        await self._run_locked(_do)

    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: Literal["done", "failed"],
        result: dict[str, Any] | None = None,
        epoch: int,
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
            _check_epoch(conn, run_id, epoch)
            conn.execute(
                "UPDATE action_journal SET status = ?, result_json = ?,"
                " finished_at = ? WHERE run_id = ? AND idem_key = ?",
                (
                    status,
                    json.dumps(result) if result is not None else None,
                    _now(),
                    run_id,
                    idem_key,
                ),
            )

        await self._run_locked(_do)

    async def journal_get(self, run_id: str, idem_key: str) -> JournalRow | None:
        def _do() -> JournalRow | None:
            row = (
                self._ensure_conn()
                .execute(
                    "SELECT * FROM action_journal WHERE run_id = ? AND idem_key = ?",
                    (run_id, idem_key),
                )
                .fetchone()
            )
            if row is None:
                return None
            return JournalRow(
                run_id=row["run_id"],
                idem_key=row["idem_key"],
                exec_seq=row["exec_seq"],
                action=row["action"],
                status=row["status"],
                result=json.loads(row["result_json"]) if row["result_json"] else None,
            )

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Usage metering (single-tenant: managed is always zeros)
    # ------------------------------------------------------------------

    async def usage_summary(
        self, *, since: datetime, until: datetime
    ) -> dict[str, Any]:
        def _do() -> dict[str, Any]:
            conn = self._ensure_conn()

            def col(key: str) -> str:
                return (
                    "COALESCE(SUM(CAST(json_extract(e.token_usage_json,"
                    f" '$.{key}') AS INTEGER)), 0)"
                )

            sums = (
                f"{col('input_tokens')} AS input_tokens,"
                f" {col('output_tokens')} AS output_tokens,"
                f" {col('cache_read_input_tokens')} AS cache_read_input_tokens,"
                f" {col('cache_creation_input_tokens')} AS cache_creation_input_tokens,"
                " COUNT(*) AS llm_calls, COUNT(DISTINCT e.run_id) AS runs"
            )
            base = (
                " FROM node_executions e JOIN workflow_runs r"
                " ON r.run_id = e.run_id"
                " WHERE e.token_usage_json IS NOT NULL"
                " AND e.started_at >= ? AND e.started_at < ?"
            )
            window = (since.isoformat(), until.isoformat())

            def row_dict(row: sqlite3.Row) -> dict[str, int]:
                return {
                    "input_tokens": int(row["input_tokens"]),
                    "output_tokens": int(row["output_tokens"]),
                    "cache_read_input_tokens": int(row["cache_read_input_tokens"]),
                    "cache_creation_input_tokens": int(
                        row["cache_creation_input_tokens"]
                    ),
                    "llm_calls": int(row["llm_calls"]),
                    "runs": int(row["runs"]),
                }

            totals = row_dict(conn.execute(f"SELECT {sums}{base}", window).fetchone())
            by_workflow = [
                {"workflow": r["workflow_name"], **row_dict(r)}
                for r in conn.execute(
                    f"SELECT r.workflow_name, {sums}{base}"
                    " GROUP BY r.workflow_name ORDER BY 2 + 3 DESC LIMIT 20",
                    window,
                ).fetchall()
            ]
            by_day = [
                {"date": r["day"], **row_dict(r)}
                for r in conn.execute(
                    f"SELECT date(e.started_at) AS day, {sums}{base}"
                    " GROUP BY day ORDER BY day",
                    window,
                ).fetchall()
            ]
            zeros = dict.fromkeys(totals, 0)
            return {
                "totals": totals,
                "managed": zeros,  # no platform-credential concept here
                "by_workflow": by_workflow,
                "by_day": by_day,
            }

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Workflow documents (web CRUD, schema v2)
    # ------------------------------------------------------------------

    async def put_workflow(
        self,
        name: str,
        yaml: str,
        *,
        layout: dict[str, Any] | None = None,
        created_by: str | None = None,
        message: str | None = None,
    ) -> int:
        """Upsert a stored document; returns the resulting current rev.
        ``layout=None`` keeps any existing layout (saving YAML must not
        wipe editor positions). See ``WorkflowStore.put_workflow`` for
        the revision-append/prune contract this implements."""

        def _do() -> int:
            conn = self._ensure_conn()
            now = _now()
            existing = conn.execute(
                "SELECT yaml, rev FROM workflows WHERE name = ?", (name,)
            ).fetchone()
            layout_json = json.dumps(layout) if layout is not None else None
            if existing is None:
                rev = 1
                conn.execute(
                    "INSERT INTO workflows"
                    " (name, yaml, layout_json, rev, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (name, yaml, layout_json, rev, now, now),
                )
                changed = True
            else:
                changed = existing["yaml"] != yaml
                rev = int(existing["rev"]) + 1 if changed else int(existing["rev"])
                conn.execute(
                    "UPDATE workflows SET yaml = ?,"
                    " layout_json = COALESCE(?, layout_json),"
                    " rev = ?, updated_at = ? WHERE name = ?",
                    (yaml, layout_json, rev, now, name),
                )
            if changed:
                conn.execute(
                    "INSERT INTO workflow_revisions"
                    " (name, rev, yaml, created_at, created_by, message)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    (name, rev, yaml, now, created_by, message),
                )
                keep = _revisions_keep()
                conn.execute(
                    "DELETE FROM workflow_revisions WHERE name = ? AND rev NOT IN ("
                    "  SELECT rev FROM workflow_revisions WHERE name = ?"
                    "  ORDER BY rev DESC LIMIT ?)",
                    (name, name, keep),
                )
            return rev

        return await self._run_locked(_do)

    async def put_workflow_layout(self, name: str, layout: dict[str, Any]) -> bool:
        def _do() -> bool:
            cur = self._ensure_conn().execute(
                "UPDATE workflows SET layout_json = ?, updated_at = ? WHERE name = ?",
                (json.dumps(layout), _now(), name),
            )
            return cur.rowcount > 0

        return await self._run_locked(_do)

    async def get_workflow(self, name: str) -> WorkflowRow | None:
        def _do() -> WorkflowRow | None:
            row = (
                self._ensure_conn()
                .execute("SELECT * FROM workflows WHERE name = ?", (name,))
                .fetchone()
            )
            return _workflow_from_row(row) if row is not None else None

        return await self._run_locked(_do)

    async def list_workflows(self) -> list[WorkflowRow]:
        def _do() -> list[WorkflowRow]:
            rows = (
                self._ensure_conn()
                .execute("SELECT * FROM workflows ORDER BY name ASC")
                .fetchall()
            )
            return [_workflow_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def delete_workflow(self, name: str) -> bool:
        """Cascades to ``workflow_revisions`` via the FK's
        ``ON DELETE CASCADE`` (``PRAGMA foreign_keys`` is on for every
        connection — see ``_ensure_conn``)."""

        def _do() -> bool:
            conn = self._ensure_conn()
            cur = conn.execute("DELETE FROM workflows WHERE name = ?", (name,))
            # PR 5.2: a deleted workflow's schedule binding, if any, must
            # not keep firing into a doc that no longer exists.
            conn.execute("DELETE FROM workflow_schedules WHERE workflow_name = ?", (name,))
            return cur.rowcount > 0

        return await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Schedule trigger bindings (web CRUD, schema v8, PR 5.2)
    # ------------------------------------------------------------------

    async def sync_schedule(
        self, name: str, *, cron: str, timezone: str, now: datetime
    ) -> ScheduleRow:
        def _do() -> ScheduleRow:
            conn = self._ensure_conn()
            now_iso = now.isoformat()
            # Always computed — used only when the row is new or its
            # cron/timezone actually changed (the CASE below keeps the
            # existing value otherwise); raises CronError/ZoneInfo's own
            # error for a malformed cron/timezone (schema.py already
            # validated both at document-load time, so this is a
            # belt-and-braces guard, not the primary check).
            next_fire = next_after(parse_cron(cron), now, ZoneInfo(timezone))
            conn.execute(
                "INSERT INTO workflow_schedules"
                " (workflow_name, cron, timezone, next_fire_at, enabled, updated_at)"
                " VALUES (?, ?, ?, ?, 1, ?)"
                " ON CONFLICT(workflow_name) DO UPDATE SET"
                "   cron = excluded.cron,"
                "   timezone = excluded.timezone,"
                "   next_fire_at = CASE"
                "     WHEN workflow_schedules.cron = excluded.cron"
                "      AND workflow_schedules.timezone = excluded.timezone"
                "     THEN workflow_schedules.next_fire_at"
                "     ELSE excluded.next_fire_at"
                "   END,"
                "   enabled = 1,"
                "   updated_at = excluded.updated_at",
                (name, cron, timezone, next_fire.isoformat(), now_iso),
            )
            row = conn.execute(
                "SELECT * FROM workflow_schedules WHERE workflow_name = ?", (name,)
            ).fetchone()
            assert row is not None
            return _schedule_from_row(row)

        return await self._run_locked(_do)

    async def delete_schedule(self, name: str) -> bool:
        def _do() -> bool:
            cur = self._ensure_conn().execute(
                "DELETE FROM workflow_schedules WHERE workflow_name = ?", (name,)
            )
            return cur.rowcount > 0

        return await self._run_locked(_do)

    async def list_revisions(
        self, name: str, *, limit: int = 50, offset: int = 0
    ) -> list[RevisionRow]:
        def _do() -> list[RevisionRow]:
            rows = (
                self._ensure_conn()
                .execute(
                    "SELECT name, rev, created_at, created_by, message,"
                    " LENGTH(CAST(yaml AS BLOB)) AS size_bytes"
                    " FROM workflow_revisions WHERE name = ?"
                    " ORDER BY rev DESC LIMIT ? OFFSET ?",
                    (name, limit, offset),
                )
                .fetchall()
            )
            return [_revision_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def get_revision(self, name: str, rev: int) -> RevisionRow | None:
        def _do() -> RevisionRow | None:
            row = (
                self._ensure_conn()
                .execute(
                    "SELECT name, rev, yaml, created_at, created_by, message,"
                    " LENGTH(CAST(yaml AS BLOB)) AS size_bytes"
                    " FROM workflow_revisions WHERE name = ? AND rev = ?",
                    (name, rev),
                )
                .fetchone()
            )
            return _revision_from_row(row, with_yaml=True) if row is not None else None

        return await self._run_locked(_do)

    async def get_schedule(self, name: str) -> ScheduleRow | None:
        def _do() -> ScheduleRow | None:
            row = (
                self._ensure_conn()
                .execute("SELECT * FROM workflow_schedules WHERE workflow_name = ?", (name,))
                .fetchone()
            )
            return _schedule_from_row(row) if row is not None else None

        return await self._run_locked(_do)

    async def list_schedules(self) -> list[ScheduleRow]:
        def _do() -> list[ScheduleRow]:
            rows = (
                self._ensure_conn()
                .execute("SELECT * FROM workflow_schedules ORDER BY workflow_name ASC")
                .fetchall()
            )
            return [_schedule_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def claim_due_schedules(self, *, now: datetime, limit: int) -> list[ScheduleRow]:
        def _do() -> list[ScheduleRow]:
            conn = self._ensure_conn()
            now_iso = now.isoformat()
            due = conn.execute(
                "SELECT * FROM workflow_schedules WHERE enabled = 1"
                " AND next_fire_at IS NOT NULL AND next_fire_at <= ?"
                " ORDER BY next_fire_at ASC LIMIT ?",
                (now_iso, limit),
            ).fetchall()
            claimed: list[ScheduleRow] = []
            for row in due:
                try:
                    new_next = next_after(
                        parse_cron(row["cron"]), now, ZoneInfo(row["timezone"])
                    )
                except CronError:
                    # A stored cron that no longer parses (shouldn't
                    # happen — schema.py validates at PUT time — but
                    # never let one bad row wedge the whole claim pass).
                    continue
                cur = conn.execute(
                    "UPDATE workflow_schedules SET next_fire_at = ?, last_fired_at = ?,"
                    " updated_at = ? WHERE workflow_name = ? AND next_fire_at = ?",
                    (new_next.isoformat(), now_iso, now_iso, row["workflow_name"], row["next_fire_at"]),
                )
                if cur.rowcount == 0:
                    continue  # lost the CAS race (defensive; single-lock SQLite never actually does)
                updated = conn.execute(
                    "SELECT * FROM workflow_schedules WHERE workflow_name = ?",
                    (row["workflow_name"],),
                ).fetchone()
                assert updated is not None
                claimed.append(_schedule_from_row(updated))
            return claimed

        return await self._run_locked(_do)

    async def mark_schedule_run(self, name: str, run_id: str) -> None:
        def _do() -> None:
            self._ensure_conn().execute(
                "UPDATE workflow_schedules SET last_run_id = ?, updated_at = ?"
                " WHERE workflow_name = ?",
                (run_id, _now(), name),
            )

        await self._run_locked(_do)

    # ------------------------------------------------------------------
    #  Stored agents (web CRUD, schema v3)
    # ------------------------------------------------------------------

    async def put_agent(
        self,
        name: str,
        *,
        description: str,
        prompt_template: str,
        model: str | None,
        tools: list[str],
        max_iterations: int | None,
        timeout_seconds: float | None,
        hooks: dict[str, Any],
    ) -> None:
        def _do() -> None:
            now = _now()
            self._ensure_conn().execute(
                "INSERT INTO agents (name, description, prompt_template, model,"
                "   tools_json, max_iterations, timeout_seconds, hooks_json,"
                "   created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(name) DO UPDATE SET"
                "   description = excluded.description,"
                "   prompt_template = excluded.prompt_template,"
                "   model = excluded.model,"
                "   tools_json = excluded.tools_json,"
                "   max_iterations = excluded.max_iterations,"
                "   timeout_seconds = excluded.timeout_seconds,"
                "   hooks_json = excluded.hooks_json,"
                "   updated_at = excluded.updated_at",
                (
                    name,
                    description,
                    prompt_template,
                    model,
                    json.dumps(tools),
                    max_iterations,
                    timeout_seconds,
                    json.dumps(hooks),
                    now,
                    now,
                ),
            )

        await self._run_locked(_do)

    async def get_agent(self, name: str) -> AgentRow | None:
        def _do() -> AgentRow | None:
            row = (
                self._ensure_conn()
                .execute("SELECT * FROM agents WHERE name = ?", (name,))
                .fetchone()
            )
            return _agent_from_row(row) if row is not None else None

        return await self._run_locked(_do)

    async def list_agents(self) -> list[AgentRow]:
        def _do() -> list[AgentRow]:
            rows = (
                self._ensure_conn()
                .execute("SELECT * FROM agents ORDER BY name ASC")
                .fetchall()
            )
            return [_agent_from_row(r) for r in rows]

        return await self._run_locked(_do)

    async def delete_agent(self, name: str) -> bool:
        def _do() -> bool:
            cur = self._ensure_conn().execute(
                "DELETE FROM agents WHERE name = ?", (name,)
            )
            return cur.rowcount > 0

        return await self._run_locked(_do)


# Compatibility alias: existing imports keep working; new code
# annotates with the Protocol from store_protocol instead.
WorkflowStore = SqliteWorkflowStore
