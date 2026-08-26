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
            run_id=run_id, node_id="n", node_kind="action"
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
            wake_at=now + timedelta(seconds=delta),
        )
        del seq
        await pg_store.refresh_run_wake(rid)
        await pg_store.set_run_status(rid, "parked")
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
    import asyncpg

    from d3bs.hosted.store import PostgresWorkflowStore

    first = PostgresWorkflowStore(pg_dsn)
    await first.init()
    await first.close()
    conn = await asyncpg.connect(pg_dsn)
    await conn.execute("UPDATE schema_version SET version = 99")
    await conn.close()
    second = PostgresWorkflowStore(pg_dsn)
    with pytest.raises(RuntimeError, match="newer than supported"):
        await second.init()
