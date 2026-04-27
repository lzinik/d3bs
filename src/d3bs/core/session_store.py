"""SQLite-backed session resume tracker for d3bs daemon.

Tracks active Claude agent sessions per ticket so the daemon can resume
an existing session rather than starting fresh. Staleness rules:
  - Resume if session < 24h old AND token_count < 50,000
  - Otherwise start fresh
"""

from __future__ import annotations

import asyncio
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

_STALE_HOURS = 24
_MAX_TOKENS = 50_000


class SessionStore:
    """Async SQLite-backed store for ticket session tracking."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = str(db_path)
        self._initialized = False
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Internal helpers (all run in thread pool via asyncio.to_thread)
    # ------------------------------------------------------------------

    def _get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_sync(self) -> None:
        conn = self._get_conn()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticket_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    last_used TEXT NOT NULL,
                    token_count INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'active'
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_sessions_ticket ON sessions (ticket_id)"
            )
            conn.commit()
        finally:
            conn.close()

    async def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        async with self._lock:
            if not self._initialized:
                await asyncio.to_thread(self._init_sync)
                self._initialized = True

    def _get_or_create_sync(self, ticket_id: str) -> tuple[str, bool]:
        """Returns (session_id, is_resumed)."""
        conn = self._get_conn()
        try:
            now = datetime.now(timezone.utc)
            cutoff = (now - timedelta(hours=_STALE_HOURS)).isoformat()

            row = conn.execute(
                """
                SELECT session_id, created_at, token_count
                FROM sessions
                WHERE ticket_id = ? AND status = 'active'
                  AND created_at >= ?
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (ticket_id, cutoff),
            ).fetchone()

            if row and row["token_count"] < _MAX_TOKENS:
                # Valid session — touch last_used and resume
                session_id = row["session_id"]
                conn.execute(
                    "UPDATE sessions SET last_used = ? WHERE session_id = ?",
                    (now.isoformat(), session_id),
                )
                conn.commit()
                return session_id, True

            # Create a new session
            session_id = str(uuid.uuid4())
            now_iso = now.isoformat()
            conn.execute(
                """
                INSERT INTO sessions (ticket_id, session_id, created_at, last_used, token_count, status)
                VALUES (?, ?, ?, ?, 0, 'active')
                """,
                (ticket_id, session_id, now_iso, now_iso),
            )
            conn.commit()
            return session_id, False
        finally:
            conn.close()

    def _record_completion_sync(self, ticket_id: str) -> None:
        conn = self._get_conn()
        try:
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(
                """
                UPDATE sessions SET status = 'completed', last_used = ?
                WHERE ticket_id = ? AND status = 'active'
                """,
                (now, ticket_id),
            )
            conn.commit()
        finally:
            conn.close()

    def _get_stats_sync(self) -> dict[str, Any]:
        conn = self._get_conn()
        try:
            rows = conn.execute(
                "SELECT status, COUNT(*) as cnt FROM sessions GROUP BY status"
            ).fetchall()
            counts = {r["status"]: r["cnt"] for r in rows}
            total = sum(counts.values())
            return {
                "total_sessions": total,
                "active": counts.get("active", 0),
                "completed": counts.get("completed", 0),
            }
        finally:
            conn.close()

    def _update_token_count_sync(self, session_id: str, token_count: int) -> None:
        conn = self._get_conn()
        try:
            conn.execute(
                "UPDATE sessions SET token_count = ? WHERE session_id = ?",
                (token_count, session_id),
            )
            conn.commit()
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Public async API
    # ------------------------------------------------------------------

    async def get_or_create(self, ticket_id: str) -> tuple[str, bool]:
        """Returns (session_id, is_resumed).

        Creates a new session if none exists or if the existing one is stale
        (> 24h old or token_count >= 50,000).
        """
        await self._ensure_initialized()
        return await asyncio.to_thread(self._get_or_create_sync, ticket_id)

    async def record_completion(self, ticket_id: str) -> None:
        """Mark all active sessions for the ticket as completed."""
        await self._ensure_initialized()
        await asyncio.to_thread(self._record_completion_sync, ticket_id)

    async def update_token_count(self, session_id: str, token_count: int) -> None:
        """Update the token count for a session."""
        await self._ensure_initialized()
        await asyncio.to_thread(self._update_token_count_sync, session_id, token_count)

    async def get_stats(self) -> dict[str, Any]:
        """Return aggregate session statistics."""
        await self._ensure_initialized()
        return await asyncio.to_thread(self._get_stats_sync)
