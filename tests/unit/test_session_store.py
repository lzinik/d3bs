"""Tests for SessionStore."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from d3bs.core.session_store import SessionStore, _STALE_HOURS, _MAX_TOKENS


@pytest.fixture
def store(tmp_path):
    return SessionStore(tmp_path / "sessions.db")


async def test_get_or_create_new(store):
    session_id, is_resumed = await store.get_or_create("PROJ-1")
    assert isinstance(session_id, str)
    assert len(session_id) == 36  # UUID
    assert is_resumed is False


async def test_get_or_create_same_within_24h(store):
    session_id_1, is_resumed_1 = await store.get_or_create("PROJ-2")
    assert is_resumed_1 is False

    session_id_2, is_resumed_2 = await store.get_or_create("PROJ-2")
    assert is_resumed_2 is True
    assert session_id_1 == session_id_2


async def test_get_or_create_stale_creates_new(store, tmp_path):
    """Session older than 24h should result in a new session."""
    # Create session with old timestamp by direct DB manipulation
    import sqlite3
    from d3bs.core.session_store import _STALE_HOURS

    await store._ensure_initialized()

    old_time = (datetime.now(timezone.utc) - timedelta(hours=_STALE_HOURS + 1)).isoformat()
    db_path = str(tmp_path / "sessions.db")

    def _insert_stale():
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO sessions (ticket_id, session_id, created_at, last_used, token_count, status) "
            "VALUES (?, ?, ?, ?, 0, 'active')",
            ("STALE-1", "old-session-id", old_time, old_time),
        )
        conn.commit()
        conn.close()

    import asyncio
    await asyncio.to_thread(_insert_stale)

    session_id, is_resumed = await store.get_or_create("STALE-1")
    assert is_resumed is False
    assert session_id != "old-session-id"


async def test_get_or_create_token_limit_creates_new(store, tmp_path):
    """Session with >= 50k tokens should result in a new session."""
    import sqlite3
    import asyncio

    await store._ensure_initialized()
    now = datetime.now(timezone.utc).isoformat()
    db_path = str(tmp_path / "sessions.db")

    def _insert_fat():
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO sessions (ticket_id, session_id, created_at, last_used, token_count, status) "
            "VALUES (?, ?, ?, ?, ?, 'active')",
            ("FAT-1", "fat-session-id", now, now, _MAX_TOKENS),
        )
        conn.commit()
        conn.close()

    await asyncio.to_thread(_insert_fat)

    session_id, is_resumed = await store.get_or_create("FAT-1")
    assert is_resumed is False
    assert session_id != "fat-session-id"


async def test_record_completion(store):
    session_id, _ = await store.get_or_create("PROJ-3")
    await store.record_completion("PROJ-3")

    # After completion, get_or_create should create a NEW session
    session_id_2, is_resumed = await store.get_or_create("PROJ-3")
    assert is_resumed is False
    assert session_id_2 != session_id


async def test_get_stats(store):
    await store.get_or_create("T1")
    await store.get_or_create("T2")
    await store.record_completion("T1")

    stats = await store.get_stats()
    assert stats["total_sessions"] >= 2
    assert stats["active"] >= 1
    assert stats["completed"] >= 1


async def test_different_tickets_independent(store):
    id1, r1 = await store.get_or_create("PROJ-A")
    id2, r2 = await store.get_or_create("PROJ-B")
    assert r1 is False
    assert r2 is False
    assert id1 != id2
