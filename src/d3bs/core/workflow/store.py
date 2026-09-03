"""Durable run/checkpoint store for the workflow engine.

Connection conventions copied from ``FollowupStore`` (the one store shape
that supports ``":memory:"`` tests): a single lazily-opened persistent
connection in autocommit mode (``isolation_level=None`` — every statement
is a durable checkpoint), WAL, guarded by an ``asyncio.Lock``, sync work
pushed through ``asyncio.to_thread``.

Design rules (see the Phase 1 plan):

- ``workflow_runs.doc_json`` snapshots the full document — resume never
  re-reads doc files.
- Channels, frontier, and limit counters are **derived** from
  ``node_executions``; only ``edge_fires_json`` and ``runs.wake_at`` are
  denormalized (``wake_at`` = MIN over open timer rows, maintained by
  :meth:`WorkflowStore.refresh_run_wake`).
- Exactly-once: a ``started`` execution row is persisted *before* any
  work; action nodes additionally journal ``pending`` before invocation
  and ``done`` + result after, keyed by ``idem_key = "<node_id>:<seq>"``
  which stays stable across crash-resume (resume reuses the seq).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

_log = logging.getLogger(__name__)

# Row types + status Literals live in store_protocol (shared with the
# Postgres backend); re-exported here for compatibility.
from .store_protocol import (  # noqa: E402
    DEFAULT_TENANT,
    AgentRow,
    ExecRow,
    ExecStatus,
    JournalRow,
    NodeKind,
    RunRow,
    RunStatus,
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
    "RunRow",
    "RunStatus",
    "SqliteWorkflowStore",
    "StoreClosedError",
    "WorkflowRow",
    "WorkflowStore",
    "default_db_path",
]

_SCHEMA_VERSION = 4

_SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_runs (
    run_id          TEXT PRIMARY KEY,
    workflow_name   TEXT NOT NULL,
    doc_json        TEXT NOT NULL,
    trigger_json    TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'running',
    status_reason   TEXT,
    edge_fires_json TEXT NOT NULL DEFAULT '{}',
    wake_at         TEXT,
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
CREATE TABLE IF NOT EXISTS workflows (
    name        TEXT PRIMARY KEY,
    yaml        TEXT NOT NULL,
    layout_json TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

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
-- v4: run cancel/stop (PR 2.3). Durable flag checked cooperatively by
-- the engine (top of `_schedule`, after each node completion, resume
-- start) and, in hosted mode, by the worker's heartbeat loop.
-- SQLite's ALTER TABLE has no ADD COLUMN IF NOT EXISTS (unlike
-- Postgres) — applied conditionally in `init()`'s `_do()` instead, via
-- a `PRAGMA table_info` check, so a `workflow_runs` created fresh (via
-- the CURRENT `_SCHEMA`, which already declares this column) but whose
-- `user_version` was left/forced below 4 does not fail this step.
ALTER TABLE workflow_runs ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0;
"""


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
        edge_fires=json.loads(row["edge_fires_json"]),
        wake_at=_dt(row["wake_at"]),
        created_at=created,
        updated_at=updated,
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

    def scoped(self, tenant_id: str) -> SqliteWorkflowStore:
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
                conn = self._ensure_conn()
                conn.executescript(_SCHEMA)
                version = conn.execute("PRAGMA user_version").fetchone()[0]
                if version == 0:
                    conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
                elif version < _SCHEMA_VERSION:
                    # Stepwise migrations, each additive.
                    if version < 2:
                        conn.executescript(_MIGRATION_V2)
                    if version < 3:
                        conn.executescript(_MIGRATION_V3)
                    if version < 4:
                        # SQLite has no ADD COLUMN IF NOT EXISTS: guard
                        # explicitly — a workflow_runs table created
                        # fresh via the CURRENT _SCHEMA (which already
                        # declares cancel_requested) already has it even
                        # though user_version was left/forced below 4.
                        cols = {
                            row["name"]
                            for row in conn.execute(
                                "PRAGMA table_info(workflow_runs)"
                            ).fetchall()
                        }
                        if "cancel_requested" not in cols:
                            conn.executescript(_MIGRATION_V4)
                    conn.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")
                elif version > _SCHEMA_VERSION:
                    raise RuntimeError(
                        f"workflow db schema version {version} is newer than "
                        f"supported {_SCHEMA_VERSION}"
                    )

            await self._shielded_thread(_do)
            self._initialized = True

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
        lease_owner: str | None = None,
        lease_expires_at: datetime | None = None,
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

    async def set_run_status(
        self,
        run_id: str,
        status: RunStatus,
        *,
        reason: str | None = None,
    ) -> None:
        def _do() -> None:
            # Invariant: wake_at is only meaningful while parked.
            self._ensure_conn().execute(
                "UPDATE workflow_runs SET status = ?, status_reason = ?,"
                " updated_at = ?,"
                " wake_at = CASE WHEN ? = 'parked' THEN wake_at ELSE NULL END"
                " WHERE run_id = ?",
                (status, reason, _now(), status, run_id),
            )

        await self._run_locked(_do)

    async def set_edge_fires(self, run_id: str, fires: dict[str, int]) -> None:
        def _do() -> None:
            self._ensure_conn().execute(
                "UPDATE workflow_runs SET edge_fires_json = ?, updated_at = ?"
                " WHERE run_id = ?",
                (json.dumps(fires), _now(), run_id),
            )

        await self._run_locked(_do)

    async def refresh_run_wake(self, run_id: str) -> datetime | None:
        """Recompute ``runs.wake_at`` = MIN(open timer wake_at). Invariant home."""

        def _do() -> datetime | None:
            conn = self._ensure_conn()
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
    ) -> int:
        """Persist a ``started`` row BEFORE any work; returns its seq.

        seq assignment happens inside the store lock — concurrent branches
        cannot collide.
        """

        def _do() -> int:
            conn = self._ensure_conn()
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

    async def update_execution_attempt(self, run_id: str, seq: int, attempt: int) -> None:
        def _do() -> None:
            self._ensure_conn().execute(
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
        edge_fires: dict[str, int] | None = None,
    ) -> None:
        def _do() -> None:
            conn = self._ensure_conn()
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
            if edge_fires is not None:
                # M10: same lock/thread dispatch as the row update above —
                # one durable checkpoint, not a second round trip.
                conn.execute(
                    "UPDATE workflow_runs SET edge_fires_json = ?, updated_at = ?"
                    " WHERE run_id = ?",
                    (json.dumps(edge_fires), now, run_id),
                )

        await self._run_locked(_do)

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
    #  Action journal
    # ------------------------------------------------------------------

    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str
    ) -> None:
        """Record ``pending`` before invoking the action. Retries overwrite."""

        def _do() -> None:
            self._ensure_conn().execute(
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
    ) -> None:
        def _do() -> None:
            self._ensure_conn().execute(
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
        self, name: str, yaml: str, *, layout: dict[str, Any] | None = None
    ) -> None:
        """Upsert a stored document. ``layout=None`` keeps any existing
        layout (saving YAML must not wipe editor positions)."""

        def _do() -> None:
            now = _now()
            self._ensure_conn().execute(
                "INSERT INTO workflows (name, yaml, layout_json, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(name) DO UPDATE SET"
                "   yaml = excluded.yaml,"
                "   layout_json = COALESCE(excluded.layout_json, workflows.layout_json),"
                "   updated_at = excluded.updated_at",
                (name, yaml, json.dumps(layout) if layout is not None else None, now, now),
            )

        await self._run_locked(_do)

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
        def _do() -> bool:
            cur = self._ensure_conn().execute(
                "DELETE FROM workflows WHERE name = ?", (name,)
            )
            return cur.rowcount > 0

        return await self._run_locked(_do)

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
