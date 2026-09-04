"""PostgresWorkflowStore: the shared backend contract + pg-specific cases."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest

from ..store_contract import StoreContractMixin, _mk_run

pytestmark = pytest.mark.requires_postgres


class TestPostgresStoreContract(StoreContractMixin):
    @pytest.fixture
    def store(self, pg_store):  # type: ignore[no-untyped-def]
        return pg_store


async def test_seq_monotonic_under_concurrency(pg_store) -> None:  # type: ignore[no-untyped-def]
    """20 concurrent begin_execution calls across two runs: strictly
    increasing per run, no PK collision — the global sequence removes
    the MAX+1 race entirely."""
    await _mk_run(pg_store, "ra")
    await _mk_run(pg_store, "rb")

    async def begin(run_id: str) -> int:
        return await pg_store.begin_execution(
            run_id=run_id, node_id="n", node_kind="action", epoch=0
        )

    seqs = await asyncio.gather(*[begin("ra") for _ in range(10)],
                                *[begin("rb") for _ in range(10)])
    assert len(set(seqs)) == 20  # globally unique
    ra = [e.seq for e in await pg_store.list_executions("ra")]
    rb = [e.seq for e in await pg_store.list_executions("rb")]
    assert ra == sorted(ra) and rb == sorted(rb)
    assert len(ra) == 10 and len(rb) == 10


async def test_timestamptz_ordering_in_list_due(pg_store) -> None:  # type: ignore[no-untyped-def]
    """wake ordering is real timestamp ordering, not text collation."""
    from datetime import timedelta

    now = datetime.now(UTC)
    for i, delta in enumerate([-30, -10, 60]):
        rid = f"t{i}"
        await _mk_run(pg_store, rid)
        seq = await pg_store.begin_execution(
            run_id=rid, node_id="nap", node_kind="timer",
            wake_at=now + timedelta(seconds=delta), epoch=0,
        )
        del seq
        await pg_store.refresh_run_wake(rid, epoch=0)
        await pg_store.set_run_status(rid, "parked", epoch=0)
    due = await pg_store.list_due(now=now)
    assert [r.run_id for r in due] == ["t0", "t1"]  # ascending wake, future excluded


async def test_scoped_view_isolates_tenants(pg_dsn) -> None:  # type: ignore[no-untyped-def]
    """scoped() writes under the tenant and hides foreign rows."""
    import asyncpg

    from d3bs.hosted.store import PostgresWorkflowStore

    root = PostgresWorkflowStore(pg_dsn)
    await root.init()
    conn = await asyncpg.connect(pg_dsn)
    await conn.execute(
        "INSERT INTO tenants (tenant_id, display_name, webhook_token)"
        " VALUES ('acme', 'Acme', 'wt-acme'), ('globex', 'Globex', 'wt-globex')"
    )
    await conn.close()

    acme = root.scoped("acme")
    globex = root.scoped("globex")
    await acme.create_run(run_id="run-a", workflow_name="wf", doc_json="{}", trigger={})
    await globex.create_run(run_id="run-g", workflow_name="wf", doc_json="{}", trigger={})

    # cross-tenant probes come back empty
    assert await acme.get_run("run-g") is None
    assert await globex.get_run("run-a") is None
    assert [r.run_id for r in await acme.list_runs()] == ["run-a"]
    assert (await acme.run_status_counts()) == {"running": 1}
    # the unscoped root sees both (claim loops / reaper)
    assert {r.run_id for r in await root.list_runs()} == {"run-a", "run-g"}

    # same workflow name per tenant, isolated docs
    await acme.put_workflow("wf", "workflow: wf  # acme\n")
    await globex.put_workflow("wf", "workflow: wf  # globex\n")
    a = await acme.get_workflow("wf")
    g = await globex.get_workflow("wf")
    assert a is not None and "acme" in a.yaml and a.tenant_id == "acme"
    assert g is not None and "globex" in g.yaml

    # same agent name per tenant, isolated definitions — and invisible
    # across the fence in both directions
    await acme.put_agent(
        "helper", description="acme helper", prompt_template="A {{ x }}",
        model=None, tools=[], max_iterations=None, timeout_seconds=None, hooks={},
    )
    await globex.put_agent(
        "helper", description="globex helper", prompt_template="G {{ y }}",
        model="m2", tools=["Read"], max_iterations=3, timeout_seconds=30.0, hooks={},
    )
    aa = await acme.get_agent("helper")
    gg = await globex.get_agent("helper")
    assert aa is not None and aa.description == "acme helper" and aa.tenant_id == "acme"
    assert gg is not None and gg.description == "globex helper" and gg.model == "m2"
    assert [x.name for x in await acme.list_agents()] == ["helper"]
    # deleting acme's row must not touch globex's
    assert await acme.delete_agent("helper") is True
    assert await acme.get_agent("helper") is None
    assert await globex.get_agent("helper") is not None
    assert await acme.delete_workflow("wf") is True
    assert await globex.get_workflow("wf") is not None  # untouched
    await root.close()


async def test_newer_schema_version_refused(pg_dsn) -> None:  # type: ignore[no-untyped-def]
    """See tests/integration/test_pg_migrations.py for the full
    migrations-framework suite (bootstrap, concurrent-startup, status);
    this one case stays here too since it exercises it through the
    store's own `_pool()` -> `init_pg` path, not `init_pg` directly."""
    import asyncpg

    from d3bs.hosted.store import PostgresWorkflowStore

    first = PostgresWorkflowStore(pg_dsn)
    await first.init()
    await first.close()
    conn = await asyncpg.connect(pg_dsn)
    await conn.execute("INSERT INTO schema_migrations (version, name) VALUES (99, 'future')")
    await conn.close()
    second = PostgresWorkflowStore(pg_dsn)
    with pytest.raises(RuntimeError, match="newer than supported"):
        await second.init()


async def test_create_run_start_parked_and_leased_in_one_insert(pg_store) -> None:  # type: ignore[no-untyped-def]
    """H11/C3: the additive create_run kwargs stamp the row's final
    pre-drive state (parked and/or leased) in the SAME insert — no
    follow-up statement a crash could land inside."""
    from datetime import UTC, datetime, timedelta

    # default behavior unchanged: 'running', no lease (existing callers).
    await pg_store.create_run(
        run_id="plain", workflow_name="wf", doc_json="{}", trigger={}
    )
    plain = await pg_store.get_run("plain")
    assert plain is not None and plain.status == "running" and plain.wake_at is None

    # start_parked alone: immediately claimable, no owner.
    await pg_store.create_run(
        run_id="parked-only", workflow_name="wf", doc_json="{}", trigger={},
        start_parked=True,
    )
    parked = await pg_store.get_run("parked-only")
    assert parked is not None and parked.status == "parked" and parked.wake_at is not None

    # parked AND leased: claim_due_runs must NOT pick it up until the
    # lease lapses (a dispatching worker owns it and is about to drive
    # it directly via engine.resume, bypassing the claim loop).
    lease_until = datetime.now(UTC) + timedelta(seconds=30)
    await pg_store.create_run(
        run_id="parked-leased", workflow_name="wf", doc_json="{}", trigger={},
        start_parked=True, lease_owner="w1", lease_expires_at=lease_until,
    )
    pool = await pg_store._pool()
    row = await pool.fetchrow(
        "SELECT status, owner_id, lease_expires_at, claimed_at FROM workflow_runs"
        " WHERE run_id = 'parked-leased'"
    )
    assert row is not None
    assert row["status"] == "parked"
    assert row["owner_id"] == "w1"
    assert row["lease_expires_at"] is not None
    assert row["claimed_at"] is not None

    from d3bs.hosted.lease import claim_due_runs

    claimed = await claim_due_runs(pool, owner="someone-else", limit=5)
    assert "parked-leased" not in {c.run_id for c in claimed}


async def test_claim_due_schedules_concurrent_claimers_exactly_one_wins(
    pg_store,  # type: ignore[no-untyped-def]
) -> None:
    """PR 5.2's claim CAS (`UPDATE ... WHERE next_fire_at = <value
    read> RETURNING`) under REAL concurrency: many tasks racing
    `claim_due_schedules` against the SAME due row must have exactly
    one winner — the others' CAS matches 0 rows and they come back
    empty, never raising, never double-claiming."""
    from datetime import timedelta

    now = datetime.now(UTC)
    await pg_store.sync_schedule("wf", cron="*/5 * * * *", timezone="UTC", now=now)
    far_future = now + timedelta(hours=1)

    results = await asyncio.gather(
        *[pg_store.claim_due_schedules(now=far_future, limit=10) for _ in range(10)]
    )
    winners = [r for r in results if r]
    assert len(winners) == 1
    assert winners[0][0].workflow_name == "wf"
    total_claimed = sum(len(r) for r in results)
    assert total_claimed == 1  # exactly one claim across all 10 racers

    # the schedule really did advance — a later claim at the same
    # instant finds nothing due.
    assert await pg_store.claim_due_schedules(now=far_future, limit=10) == []


async def test_claim_due_schedules_scoped_store_only_sees_own_tenant(
    pg_dsn: str,  # type: ignore[no-untyped-def]
) -> None:
    from datetime import timedelta

    from d3bs.hosted.store import PostgresWorkflowStore
    from d3bs.hosted.tenants import create_tenant

    root = PostgresWorkflowStore(pg_dsn)
    await root.init()
    pool = await root._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")

    now = datetime.now(UTC)
    await root.scoped("acme").sync_schedule(
        "wf", cron="*/5 * * * *", timezone="UTC", now=now
    )
    await root.scoped("globex").sync_schedule(
        "wf", cron="*/5 * * * *", timezone="UTC", now=now
    )
    far_future = now + timedelta(hours=1)

    globex_claimed = await root.scoped("globex").claim_due_schedules(
        now=far_future, limit=10
    )
    assert [r.workflow_name for r in globex_claimed] == ["wf"]
    assert globex_claimed[0].tenant_id == "globex"

    # acme's row is untouched by globex's scoped claim.
    acme_row = await root.scoped("acme").get_schedule("wf")
    assert acme_row is not None and acme_row.last_fired_at is None

    # the unscoped root store still sees (and can claim) acme's row.
    root_claimed = await root.claim_due_schedules(now=far_future, limit=10)
    assert [r.workflow_name for r in root_claimed] == ["wf"]
    assert root_claimed[0].tenant_id == "acme"


async def test_postgres_store_implements_workflow_store(pg_store) -> None:  # type: ignore[no-untyped-def]
    """PR 3.5: ``@runtime_checkable`` structural checks (method names
    only — real signature checking is mypy's job) that
    ``PostgresWorkflowStore`` satisfies ``WorkflowStore`` AND the new
    ``TenantDirectory``/``ClaimableStore`` Protocols api/*.py now uses
    instead of a raw pool (see ``core/workflow/store_protocol.py``'s
    module docstring and ``test_workflow_import_clean.
    py::test_api_no_asyncpg_or_pool_tokens``)."""
    from d3bs.core.workflow.store_protocol import ClaimableStore, TenantDirectory, WorkflowStore

    assert isinstance(pg_store, WorkflowStore)
    assert isinstance(pg_store, TenantDirectory)
    assert isinstance(pg_store, ClaimableStore)
