"""`HostedWorker` firing `schedule` trigger bindings — against a real
Postgres (PR 5.2, plan §5 Phase 5 acceptance #5).

Unlike ``test_hosted_worker_unit.py``'s DB-free fake-pool harness (which
stubs ``claim_due_schedules`` to a no-op — see that file's ``_mk_worker``
docstring), this exercises the REAL ``PostgresWorkflowStore.claim_due_
schedules``/``sync_schedule``/``mark_schedule_run`` and
``HostedWorker._fire_schedule`` against a real database, mirroring
``test_worker_tenant_caps.py``'s style.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from d3bs.hosted.queue import PostgresWorkQueue
from d3bs.hosted.secrets import PostgresCredentialStore
from d3bs.hosted.tenants import create_tenant
from d3bs.hosted.worker import HostedWorker

pytestmark = pytest.mark.requires_postgres

WF_YAML = """\
workflow: cron_wf
trigger:
  type: schedule
  cron: "*/5 * * * *"
  timezone: UTC
  inputs:
    greeting: hi
nodes:
  - id: a
    type: action
    action: context.search
    with: {query: hi}
edges:
  - from: a
    to: done
limits:
  max_node_executions: 5
  max_duration: 1h
  max_llm_calls: 0
"""


async def _prep_worker(worker: HostedWorker) -> None:
    """The slice of `HostedWorker._setup()` a `tick()`-level test needs
    (real pool/cred_store/queue) without its publisher task / logging
    handler side effects."""
    await worker._store.init()
    worker._pool = await worker._store._pool()
    worker._cred_store = PostgresCredentialStore(worker._pool, worker._master)
    worker._queue = PostgresWorkQueue(worker._pool)


@pytest.fixture
async def worker(pg_dsn: str, monkeypatch: pytest.MonkeyPatch) -> HostedWorker:
    from cryptography.fernet import Fernet

    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    w = HostedWorker(pg_dsn)
    await _prep_worker(w)
    pool = await w._store._pool()
    await create_tenant(pool, "acme")
    return w


async def _seed_due_schedule(worker: HostedWorker) -> None:
    scoped = worker._store.scoped("acme")
    await scoped.put_workflow("cron_wf", WF_YAML)
    now = datetime.now(UTC)
    await scoped.sync_schedule("cron_wf", cron="*/5 * * * *", timezone="UTC", now=now)
    # force it due: back-date next_fire_at directly (the same trick
    # test_worker_tenant_caps.py uses for wake_at on runs).
    pool = await worker._store._pool()
    await pool.execute(
        "UPDATE workflow_schedules SET next_fire_at = now() - interval '1 second'"
        " WHERE tenant_id = 'acme' AND workflow_name = 'cron_wf'"
    )


async def test_worker_fires_schedule_into_a_parked_claimable_run(
    worker: HostedWorker,
) -> None:
    await _seed_due_schedule(worker)

    result = await worker.tick()
    assert result["schedules"] == 1

    pool = await worker._store._pool()
    run = await pool.fetchrow(
        "SELECT run_id, status, trigger_json, owner_id FROM workflow_runs"
        " WHERE workflow_name = 'cron_wf'"
    )
    assert run is not None
    assert run["status"] == "parked"
    assert run["owner_id"] is None  # not leased by this worker — joins the claim pool
    import json

    assert json.loads(run["trigger_json"]) == {"greeting": "hi"}

    sched = await worker._store.scoped("acme").get_schedule("cron_wf")
    assert sched is not None
    assert sched.last_run_id == run["run_id"]
    assert sched.next_fire_at is not None and sched.next_fire_at > datetime.now(UTC)

    # a second tick, with the schedule not due again yet, fires nothing.
    result2 = await worker.tick()
    assert result2["schedules"] == 0
    count = await pool.fetchval(
        "SELECT COUNT(*) FROM workflow_runs WHERE workflow_name = 'cron_wf'"
    )
    assert count == 1


async def test_worker_defers_schedule_on_402_admission_without_disabling_it(
    worker: HostedWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A managed-quota-exhausted tenant's due schedule is claimed (its
    next_fire_at DOES advance — no catch-up storm later) but produces
    NO run this tick; the schedule stays enabled to fire again next
    time, per the misfire policy."""
    monkeypatch.setenv("D3BS_PLATFORM_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    pool = await worker._store._pool()
    await pool.execute(
        "UPDATE tenants SET managed_token_quota = 0 WHERE tenant_id = 'acme'"
    )
    await _seed_due_schedule(worker)
    before = await worker._store.scoped("acme").get_schedule("cron_wf")
    assert before is not None

    result = await worker.tick()
    assert result["schedules"] == 0  # deferred, not fired

    count = await pool.fetchval(
        "SELECT COUNT(*) FROM workflow_runs WHERE workflow_name = 'cron_wf'"
    )
    assert count == 0  # no run created

    after = await worker._store.scoped("acme").get_schedule("cron_wf")
    assert after is not None
    assert after.enabled is True  # never disabled
    assert after.next_fire_at is not None
    assert before.next_fire_at is not None
    assert after.next_fire_at > before.next_fire_at  # still advanced — no catch-up storm
    assert after.last_run_id is None  # nothing to record — no run was started
