"""SQLite-backed deduplication store for webhook events.

Uses stdlib sqlite3 + asyncio.to_thread so we don't need an extra dependency.
The INSERT OR IGNORE semantic means the first INSERT returns rowcount=1 (new),
subsequent inserts return rowcount=0 (duplicate).
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


class IdempotencyStore:
    """Thread-safe, async-friendly dedup store backed by SQLite."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = str(db_path)
        self._initialized = False
        self._lock = asyncio.Lock()

    def _get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_sync(self) -> None:
        conn = self._get_conn()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    processed_at TEXT NOT NULL
                )
                """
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

    def _check_and_mark_sync(self, event_id: str) -> bool:
        """Returns True if this is the first time (and marks it). False = duplicate."""
        conn = self._get_conn()
        try:
            now = datetime.now(timezone.utc).isoformat()
            cursor = conn.execute(
                "INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
                (event_id, now),
            )
            conn.commit()
            return cursor.rowcount == 1
        finally:
            conn.close()

    async def check_and_mark(self, event_id: str) -> bool:
        """Returns True if this is the first time we've seen event_id (and marks it).

        Returns False if it's a duplicate.
        """
        await self._ensure_initialized()
        return await asyncio.to_thread(self._check_and_mark_sync, event_id)
