"""Tests for IdempotencyStore."""

from __future__ import annotations

import pytest

from d3bs.core.idempotency import IdempotencyStore


@pytest.fixture
def store(tmp_path):
    return IdempotencyStore(tmp_path / "idempotency.db")


async def test_first_event_returns_true(store):
    result = await store.check_and_mark("event-abc-123")
    assert result is True


async def test_duplicate_returns_false(store):
    await store.check_and_mark("event-xyz")
    result = await store.check_and_mark("event-xyz")
    assert result is False


async def test_different_events_both_new(store):
    r1 = await store.check_and_mark("ticket-1")
    r2 = await store.check_and_mark("ticket-2")
    assert r1 is True
    assert r2 is True


async def test_multiple_duplicates_all_false(store):
    await store.check_and_mark("dup-event")
    r2 = await store.check_and_mark("dup-event")
    r3 = await store.check_and_mark("dup-event")
    assert r2 is False
    assert r3 is False


async def test_different_db_paths_independent(tmp_path):
    store_a = IdempotencyStore(tmp_path / "a.db")
    store_b = IdempotencyStore(tmp_path / "b.db")
    r1 = await store_a.check_and_mark("same-event")
    r2 = await store_b.check_and_mark("same-event")
    assert r1 is True
    assert r2 is True  # Different DB → new event
