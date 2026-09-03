"""The exactly-once trap test: a journal_begin row must be visible from
a SECOND connection BEFORE the journaled side effect runs.

The engine's crash-resume design (pending row durable before the
action) rests on the store never batching statements into transactions.
asyncpg autocommits per statement; this test pins that property so a
future driver/pool change fails loudly instead of silently breaking
exactly-once.
"""

from __future__ import annotations

import asyncpg
import pytest

from ..store_contract import _mk_run

pytestmark = pytest.mark.requires_postgres


async def test_pending_row_visible_from_second_connection(pg_store, pg_dsn) -> None:  # type: ignore[no-untyped-def]
    await _mk_run(pg_store, "r1")
    seq = await pg_store.begin_execution(
        run_id="r1", node_id="a", node_kind="action", epoch=0
    )
    await pg_store.journal_begin(
        run_id="r1", idem_key=f"a:{seq}", exec_seq=seq, action="x.y", epoch=0
    )

    # A completely separate connection (as another worker would be)
    # must see the pending row NOW — before any completion happened.
    other = await asyncpg.connect(pg_dsn)
    try:
        status = await other.fetchval(
            "SELECT status FROM action_journal WHERE run_id = 'r1' AND idem_key = $1",
            f"a:{seq}",
        )
    finally:
        await other.close()
    assert status == "pending"


async def test_journal_adoption_round_trip(pg_store) -> None:  # type: ignore[no-untyped-def]
    """pending → done transition and re-begin-after-failure, exactly as
    the engine's resume adoption reads them."""
    await _mk_run(pg_store, "r1")
    await pg_store.journal_begin(
        run_id="r1", idem_key="k:1", exec_seq=1, action="a.b", epoch=0
    )
    await pg_store.journal_complete(
        run_id="r1", idem_key="k:1", status="done", result={"mr": 7}, epoch=0
    )
    row = await pg_store.journal_get("r1", "k:1")
    assert row is not None and row.status == "done" and row.result == {"mr": 7}

    await pg_store.journal_begin(
        run_id="r1", idem_key="k:1", exec_seq=1, action="a.b", epoch=0
    )
    row = await pg_store.journal_get("r1", "k:1")
    assert row is not None and row.status == "pending" and row.result is None
    assert await pg_store.journal_get("r1", "ghost") is None
