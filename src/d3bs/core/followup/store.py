"""SQLite-backed persistence for FollowupRecords.

One row per MR being watched. Same access pattern as
:mod:`d3bs.core.idempotency` — synchronous SQLite over
:func:`asyncio.to_thread`, WAL mode for concurrent readers.

Schema is intentionally narrow. Per-task state lives in ``metadata_json``
to avoid migrations when new tasks ship; the FollowupRecord helpers
hide the JSON serialization.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

_log = logging.getLogger(__name__)


FollowupStatus = Literal["watching", "merged", "closed", "escalated"]


@dataclass
class FollowupRecord:
    """One MR being watched. The composite PK is (repo_host, repo_path, mr_id)."""

    mr_id: str
    repo_path: str
    repo_host: str
    branch_name: str
    ticket_id: str | None = None
    opened_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    last_polled_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    status: FollowupStatus = "watching"
    failure_streak: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def primary_key(self) -> tuple[str, str, str]:
        return (self.repo_host, self.repo_path, self.mr_id)


_SCHEMA = """
CREATE TABLE IF NOT EXISTS followups (
    repo_host       TEXT NOT NULL,
    repo_path       TEXT NOT NULL,
    mr_id           TEXT NOT NULL,
    branch_name     TEXT NOT NULL,
    ticket_id       TEXT,
    opened_at       TEXT NOT NULL,
    last_polled_at  TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'watching',
    failure_streak  INTEGER NOT NULL DEFAULT 0,
    metadata_json   TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (repo_host, repo_path, mr_id)
);
CREATE INDEX IF NOT EXISTS idx_followups_status      ON followups (status);
CREATE INDEX IF NOT EXISTS idx_followups_last_polled ON followups (last_polled_at);
"""


def _row_to_record(row: sqlite3.Row) -> FollowupRecord:
    return FollowupRecord(
        mr_id=row["mr_id"],
        repo_path=row["repo_path"],
        repo_host=row["repo_host"],
        branch_name=row["branch_name"],
        ticket_id=row["ticket_id"],
        opened_at=datetime.fromisoformat(row["opened_at"]),
        last_polled_at=datetime.fromisoformat(row["last_polled_at"]),
        status=row["status"],
        failure_streak=row["failure_streak"],
        metadata=json.loads(row["metadata_json"]) if row["metadata_json"] else {},
    )


class FollowupStore:
    """Persistent storage for FollowupRecords.

    Pass ``":memory:"`` as ``db_path`` for unit tests.
    """

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        # Single connection, accessed under an asyncio.Lock. The SQLite
        # GIL-equivalent + WAL mode means readers + one writer is the
        # natural shape; serializing through the lock keeps it safe
        # without spawning per-call connections (which broke ":memory:"
        # — each connection gets its own private DB).
        self._lock = asyncio.Lock()
        self._init_done = False
        self._conn: sqlite3.Connection | None = None

    def _ensure_conn(self) -> sqlite3.Connection:
        """Lazily open the persistent connection. Called only inside the lock."""
        if self._conn is None:
            # check_same_thread=False: we serialise via asyncio.Lock and
            # asyncio.to_thread always uses the default executor's
            # threads. SQLite serialises internally; this is safe.
            self._conn = sqlite3.connect(
                self._db_path,
                isolation_level=None,
                check_same_thread=False,
            )
            self._conn.row_factory = sqlite3.Row
            # WAL is meaningless for :memory: but harmless. For real
            # files it gives us concurrent readers + atomicity.
            try:
                self._conn.execute("PRAGMA journal_mode=WAL")
            except sqlite3.OperationalError:
                # :memory: rejects WAL on some platforms — that's fine.
                pass
            self._conn.execute("PRAGMA foreign_keys=ON")
        return self._conn

    async def init(self) -> None:
        """Create tables. Safe to call multiple times — idempotent.

        Called automatically by every public method, so explicit init is
        optional. Public so daemon startup can pre-warm the schema.
        """
        if self._init_done:
            return
        async with self._lock:
            if self._init_done:
                return

            def _do() -> None:
                conn = self._ensure_conn()
                conn.executescript(_SCHEMA)

            await asyncio.to_thread(_do)
            self._init_done = True

    async def close(self) -> None:
        """Close the underlying connection. Safe to call multiple times."""
        async with self._lock:
            if self._conn is not None:
                conn = self._conn
                self._conn = None
                await asyncio.to_thread(conn.close)

    async def add(self, record: FollowupRecord) -> None:
        """Insert a new record. Replaces if (repo_host, repo_path, mr_id) already exists."""
        await self.init()

        async with self._lock:
            def _do() -> None:
                conn = self._ensure_conn()
                conn.execute(
                    """
                    INSERT OR REPLACE INTO followups (
                        repo_host, repo_path, mr_id, branch_name, ticket_id,
                        opened_at, last_polled_at, status, failure_streak,
                        metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.repo_host,
                        record.repo_path,
                        record.mr_id,
                        record.branch_name,
                        record.ticket_id,
                        record.opened_at.isoformat(),
                        record.last_polled_at.isoformat(),
                        record.status,
                        record.failure_streak,
                        json.dumps(record.metadata, default=str),
                    ),
                )

            await asyncio.to_thread(_do)

    async def update(self, record: FollowupRecord) -> None:
        """Persist field changes for an existing record."""
        await self.init()

        async with self._lock:
            def _do() -> None:
                conn = self._ensure_conn()
                conn.execute(
                    """
                    UPDATE followups
                    SET branch_name = ?,
                        ticket_id = ?,
                        last_polled_at = ?,
                        status = ?,
                        failure_streak = ?,
                        metadata_json = ?
                    WHERE repo_host = ? AND repo_path = ? AND mr_id = ?
                    """,
                    (
                        record.branch_name,
                        record.ticket_id,
                        record.last_polled_at.isoformat(),
                        record.status,
                        record.failure_streak,
                        json.dumps(record.metadata, default=str),
                        record.repo_host,
                        record.repo_path,
                        record.mr_id,
                    ),
                )

            await asyncio.to_thread(_do)

    async def get(
        self, *, repo_host: str, repo_path: str, mr_id: str
    ) -> FollowupRecord | None:
        await self.init()

        async with self._lock:
            def _do() -> sqlite3.Row | None:
                conn = self._ensure_conn()
                cur = conn.execute(
                    "SELECT * FROM followups "
                    "WHERE repo_host = ? AND repo_path = ? AND mr_id = ?",
                    (repo_host, repo_path, mr_id),
                )
                return cur.fetchone()

            row = await asyncio.to_thread(_do)
        return _row_to_record(row) if row is not None else None

    async def list_active(self) -> list[FollowupRecord]:
        """All records currently in 'watching' status, oldest-polled first.

        The polling order ensures fairness — a hot repo with many open
        MRs doesn't starve quieter ones.
        """
        await self.init()

        async with self._lock:
            def _do() -> list[sqlite3.Row]:
                conn = self._ensure_conn()
                return conn.execute(
                    "SELECT * FROM followups "
                    "WHERE status = 'watching' "
                    "ORDER BY last_polled_at ASC"
                ).fetchall()

            rows = await asyncio.to_thread(_do)
        return [_row_to_record(r) for r in rows]

    async def list_all(self) -> list[FollowupRecord]:
        """Every record, regardless of status. Used by /followups admin endpoint."""
        await self.init()

        async with self._lock:
            def _do() -> list[sqlite3.Row]:
                conn = self._ensure_conn()
                return conn.execute("SELECT * FROM followups").fetchall()

            rows = await asyncio.to_thread(_do)
        return [_row_to_record(r) for r in rows]

    async def count_by_status(self) -> dict[str, int]:
        """Aggregate count per status. Cheap; safe to call from /status."""
        await self.init()

        async with self._lock:
            def _do() -> list[sqlite3.Row]:
                conn = self._ensure_conn()
                return conn.execute(
                    "SELECT status, COUNT(*) AS n FROM followups GROUP BY status"
                ).fetchall()

            rows = await asyncio.to_thread(_do)
        return {r["status"]: r["n"] for r in rows}


__all__ = ["FollowupRecord", "FollowupStatus", "FollowupStore"]
