"""Root fixtures: the opt-in Postgres substrate for hosted-backend tests.

``D3BS_TEST_POSTGRES_DSN`` must point at an ADMIN database (e.g.
``postgresql://localhost:5432/postgres``); each test gets a fresh
scratch database created from it and dropped on teardown, so tests
never share state and never touch real data.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from urllib.parse import urlsplit, urlunsplit

import pytest

ADMIN_DSN = os.environ.get("D3BS_TEST_POSTGRES_DSN")


def _scratch_dsn(admin_dsn: str, dbname: str) -> str:
    parts = urlsplit(admin_dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{dbname}", parts.query, ""))


@pytest.fixture
async def pg_dsn() -> AsyncIterator[str]:
    if not ADMIN_DSN:
        pytest.skip("no D3BS_TEST_POSTGRES_DSN configured")
    import asyncpg

    dbname = f"d3bs_t_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        await admin.execute(f'CREATE DATABASE "{dbname}"')
    finally:
        await admin.close()
    try:
        yield _scratch_dsn(ADMIN_DSN, dbname)
    finally:
        admin = await asyncpg.connect(ADMIN_DSN)
        try:
            await admin.execute(f'DROP DATABASE "{dbname}" WITH (FORCE)')
        finally:
            await admin.close()


@pytest.fixture
async def pg_store(pg_dsn: str) -> AsyncIterator[object]:
    from d3bs.hosted.store import PostgresWorkflowStore

    store = PostgresWorkflowStore(pg_dsn)
    await store.init()
    try:
        yield store
    finally:
        await store.close()
