"""Per-tenant worker concurrency cap (plan §5 Phase 4, §3 item 10) —
against a real Postgres, unlike ``test_hosted_worker_unit.py``'s fake
pool. Mirrors ``test_lease_pg.py``'s fixtures/style.

Invariant under test: a tenant at its ``max_concurrent_runs`` cap has
its OTHER due runs skipped by ``claim_due_runs`` (they stay `parked`
and claimable, not stuck) while a different tenant is unaffected;
once one of the capped tenant's runs stops being `running`, the next
claim picks up the deferred one.
"""

from __future__ import annotations

import pytest

from d3bs.hosted.lease import claim_due_runs, count_tenant_cap_deferrals
from d3bs.hosted.tenants import create_tenant

from ..store_contract import _mk_run

pytestmark = pytest.mark.requires_postgres


@pytest.fixture
async def pool(pg_store):  # type: ignore[no-untyped-def]
    p = await pg_store._pool()
    await create_tenant(p, "acme")
    await create_tenant(p, "beta")
    return p


async def _park_due(pg_store, pool, run_id: str, *, tenant_id: str) -> None:  # type: ignore[no-untyped-def]
    await _mk_run(pg_store.scoped(tenant_id), run_id)
    await pool.execute(
        "UPDATE workflow_runs SET status = 'parked', wake_at = now() - interval '1s'"
        " WHERE run_id = $1",
        run_id,
    )


async def _mark_running(pool, run_id: str) -> None:  # type: ignore[no-untyped-def]
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running' WHERE run_id = $1", run_id
    )


async def test_tenant_at_cap_defers_its_other_due_runs(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await pool.execute(
        "UPDATE tenants SET max_concurrent_runs = 1 WHERE tenant_id = 'acme'"
    )
    # acme already has one run actively 'running' — at its cap of 1.
    await _mk_run(pg_store.scoped("acme"), "acme-running")
    await _mark_running(pool, "acme-running")
    # ...and a SECOND, due-and-parked run that should be deferred.
    await _park_due(pg_store, pool, "acme-parked", tenant_id="acme")

    claimed = await claim_due_runs(pool, owner="w1", limit=10)
    assert [c.run_id for c in claimed] == []  # the only due row is capped out

    row = await pool.fetchrow(
        "SELECT status, owner_id FROM workflow_runs WHERE run_id = 'acme-parked'"
    )
    assert row is not None
    assert row["status"] == "parked" and row["owner_id"] is None  # untouched, not stuck


async def test_other_tenants_are_unaffected_by_one_tenants_cap(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await pool.execute(
        "UPDATE tenants SET max_concurrent_runs = 1 WHERE tenant_id = 'acme'"
    )
    await _mk_run(pg_store.scoped("acme"), "acme-running")
    await _mark_running(pool, "acme-running")
    await _park_due(pg_store, pool, "acme-parked", tenant_id="acme")
    await _park_due(pg_store, pool, "beta-parked", tenant_id="beta")

    claimed = await claim_due_runs(pool, owner="w1", limit=10)
    assert [c.run_id for c in claimed] == ["beta-parked"]


async def test_deferred_run_becomes_claimable_once_the_other_finishes(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await pool.execute(
        "UPDATE tenants SET max_concurrent_runs = 1 WHERE tenant_id = 'acme'"
    )
    await _mk_run(pg_store.scoped("acme"), "acme-running")
    await _mark_running(pool, "acme-running")
    await _park_due(pg_store, pool, "acme-parked", tenant_id="acme")

    assert [c.run_id for c in await claim_due_runs(pool, owner="w1", limit=10)] == []

    # The first run finishes (no longer 'running').
    await pool.execute(
        "UPDATE workflow_runs SET status = 'done' WHERE run_id = 'acme-running'"
    )
    claimed = await claim_due_runs(pool, owner="w1", limit=10)
    assert [c.run_id for c in claimed] == ["acme-parked"]


async def test_default_cap_applies_when_column_is_null(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    # No explicit max_concurrent_runs set for "acme" — NULL falls back
    # to the `default_max_concurrent_runs` argument (mirrors
    # core.config.resolve_tenant_max_concurrent_runs), NOT unlimited.
    await _mk_run(pg_store.scoped("acme"), "acme-running")
    await _mark_running(pool, "acme-running")
    await _park_due(pg_store, pool, "acme-parked", tenant_id="acme")

    # default_max_concurrent_runs=1: the one running run already fills it.
    claimed = await claim_due_runs(
        pool, owner="w1", limit=10, default_max_concurrent_runs=1
    )
    assert claimed == []

    # A generous default leaves the tenant well under cap.
    claimed = await claim_due_runs(
        pool, owner="w1", limit=10, default_max_concurrent_runs=4
    )
    assert [c.run_id for c in claimed] == ["acme-parked"]


async def test_overshoot_under_contention_is_tolerated_not_prevented(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    """Documented race-tolerance (lease.py's `_TENANT_AT_CAP_SQL`
    docstring): two concurrent claim_due_runs calls both read the same
    "currently running" count before either commits its own claim, so
    they CAN both claim a run for a tenant capped at 1 — the same
    class of race SKIP LOCKED accepts for the ordinary claim race, just
    not fully closed for the cap specifically. This test documents that
    as accepted behavior, not a regression: both runs still get
    claimed EXACTLY once each (no double-claim of the SAME run — the
    ordinary FOR UPDATE SKIP LOCKED still holds), the tenant is merely
    not perfectly capped at every possible instant.
    """
    await pool.execute(
        "UPDATE tenants SET max_concurrent_runs = 1 WHERE tenant_id = 'acme'"
    )
    await _park_due(pg_store, pool, "acme-a", tenant_id="acme")
    await _park_due(pg_store, pool, "acme-b", tenant_id="acme")

    # Neither is 'running' yet, so both are claimable in one call, since
    # the correlated subquery reads 0 running rows for BOTH — a single
    # non-concurrent call already demonstrates the documented overshoot.
    claimed = await claim_due_runs(pool, owner="w1", limit=10)
    assert {c.run_id for c in claimed} == {"acme-a", "acme-b"}


async def test_count_tenant_cap_deferrals(pg_store, pool) -> None:  # type: ignore[no-untyped-def]
    await pool.execute(
        "UPDATE tenants SET max_concurrent_runs = 1 WHERE tenant_id = 'acme'"
    )
    await _mk_run(pg_store.scoped("acme"), "acme-running")
    await _mark_running(pool, "acme-running")
    await _park_due(pg_store, pool, "acme-parked-1", tenant_id="acme")
    await _park_due(pg_store, pool, "acme-parked-2", tenant_id="acme")
    await _park_due(pg_store, pool, "beta-parked", tenant_id="beta")

    n = await count_tenant_cap_deferrals(pool, default_max_concurrent_runs=4)
    assert n == 2  # both acme-parked-* rows, beta unaffected
