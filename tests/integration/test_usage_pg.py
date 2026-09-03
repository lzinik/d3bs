"""Postgres usage metering: tenant scoping, managed split, cast guard."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from d3bs.hosted.tenants import create_tenant

pytestmark = pytest.mark.requires_postgres


async def _seed(store, tenant: str, run_id: str, tokens: int) -> None:  # type: ignore[no-untyped-def]
    scoped = store.scoped(tenant)
    await scoped.create_run(
        run_id=run_id, workflow_name="wf", doc_json="{}", trigger={}
    )
    seq = await scoped.begin_execution(
        run_id=run_id, node_id="a", node_kind="agent", epoch=0
    )
    await scoped.complete_execution(
        run_id, seq, status="ok",
        token_usage={"input_tokens": tokens, "output_tokens": tokens // 2,
                     "cache_read_input_tokens": 0},
        epoch=0,
    )


async def test_tenant_scoping_and_managed_split(pg_store) -> None:  # type: ignore[no-untyped-def]
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")
    await _seed(pg_store, "acme", "a1", 100)
    await _seed(pg_store, "acme", "a2", 60)
    await _seed(pg_store, "globex", "g1", 999)
    await pg_store.mark_llm_managed("a2", epoch=0)

    window = {"since": datetime.now(UTC) - timedelta(hours=1),
              "until": datetime.now(UTC) + timedelta(hours=1)}
    acme = await pg_store.scoped("acme").usage_summary(**window)
    assert acme["totals"]["input_tokens"] == 160
    assert acme["totals"]["runs"] == 2
    assert acme["managed"] == {
        "input_tokens": 60, "output_tokens": 30, "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 0, "llm_calls": 1, "runs": 1,
    }
    globex = await pg_store.scoped("globex").usage_summary(**window)
    assert globex["totals"]["input_tokens"] == 999
    assert globex["managed"]["runs"] == 0
    unscoped = await pg_store.usage_summary(**window)
    assert unscoped["totals"]["input_tokens"] == 1159

    # RunRow carries the flag
    run = await pg_store.scoped("acme").get_run("a2")
    assert run is not None and run.llm_managed is True
    run = await pg_store.scoped("acme").get_run("a1")
    assert run is not None and run.llm_managed is False


async def test_odd_usage_payload_cannot_500(pg_store) -> None:  # type: ignore[no-untyped-def]
    """A string-valued token key (hand-inserted garbage) is skipped by
    the jsonb_typeof guard rather than blowing up the cast."""
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await _seed(pg_store, "acme", "ok1", 50)
    await pool.execute(
        "UPDATE node_executions SET token_usage_json ="
        " '{\"input_tokens\": \"NaN-ish\", \"output_tokens\": 3}'"
        " WHERE run_id = 'ok1'"
    )
    summary = await pg_store.scoped("acme").usage_summary(
        since=datetime.now(UTC) - timedelta(hours=1),
        until=datetime.now(UTC) + timedelta(hours=1),
    )
    assert summary["totals"]["input_tokens"] == 0  # guarded, not crashed
    assert summary["totals"]["output_tokens"] == 3
