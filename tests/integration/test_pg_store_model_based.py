"""Model-based WorkflowStore contract test — Postgres backend (PR 2.7).

The Postgres twin of ``tests/unit/test_store_model_based.py``, driving the
SAME `StoreModelMachine` (see `tests/store_model_machine.py`) against
`PostgresWorkflowStore`.

This is a plain (non-async) test function on purpose: each hypothesis
example creates its OWN `asyncio` event loop (`StoreModelMachine.__init__`)
and drives the whole rule sequence on it end to end — an asyncpg pool
created on one loop cannot be reused from another, so this must NOT run
inside pytest-asyncio's own loop (an `async def` test here would nest a
second `run_until_complete` inside the one already driving this test,
which asyncio refuses). The scratch database is created/dropped with
direct `asyncio.run()` calls instead of the `pg_dsn` async fixture, for
the same reason.

Every hypothesis example shares ONE scratch database for the whole test
function (creating a fresh database per example would dominate the
runtime); `StoreModelMachine` UUID-namespaces every run id it creates and
every invariant that reads a store-global listing filters down to its own
tracked run ids first, so examples never interfere with each other.
"""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest
from hypothesis import settings
from hypothesis.stateful import run_state_machine_as_test

from d3bs.core.workflow.store_protocol import WorkflowStore as WorkflowStoreProtocol

from ..store_model_machine import StoreModelMachine

pytestmark = pytest.mark.requires_postgres

ADMIN_DSN = os.environ.get("D3BS_TEST_POSTGRES_DSN")

_MODEL_SETTINGS = settings(max_examples=10, stateful_step_count=12, deadline=None)


def _scratch_dsn(admin_dsn: str, dbname: str) -> str:
    from urllib.parse import urlsplit, urlunsplit

    parts = urlsplit(admin_dsn)
    return urlunsplit((parts.scheme, parts.netloc, f"/{dbname}", parts.query, ""))


def test_pg_store_model_based() -> None:
    if not ADMIN_DSN:
        pytest.skip("no D3BS_TEST_POSTGRES_DSN configured")
    import asyncpg

    dbname = f"d3bs_t_{uuid.uuid4().hex[:12]}"

    async def _create() -> None:
        admin = await asyncpg.connect(ADMIN_DSN)
        try:
            await admin.execute(f'CREATE DATABASE "{dbname}"')
        finally:
            await admin.close()

    async def _drop() -> None:
        admin = await asyncpg.connect(ADMIN_DSN)
        try:
            await admin.execute(f'DROP DATABASE "{dbname}" WITH (FORCE)')
        finally:
            await admin.close()

    asyncio.run(_create())
    dsn = _scratch_dsn(ADMIN_DSN, dbname)
    try:

        class PgStoreModelMachine(StoreModelMachine):
            async def _make_store(self) -> WorkflowStoreProtocol:
                from d3bs.hosted.store import PostgresWorkflowStore

                return PostgresWorkflowStore(dsn)

        run_state_machine_as_test(PgStoreModelMachine, settings=_MODEL_SETTINGS)
    finally:
        asyncio.run(_drop())
