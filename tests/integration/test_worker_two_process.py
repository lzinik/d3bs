"""Real `d3bs worker` subprocesses over one Postgres: the multi-worker
descendants of the kill9 test.

- park→SIGKILL→handoff: worker A dispatches a webhook run that parks on
  a timer; A is SIGKILLed; worker B claims the wake and completes it.
- reap: a planted stalled 'running' row (dead owner, expired lease) is
  reaped and driven to done by a real worker.
- concurrency: 10 events, two live workers, all runs done, both owners
  appear in the claim history.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from cryptography.fernet import Fernet

from d3bs.core.workflow.work_queue import QueueEvent
from d3bs.hosted.queue import PostgresWorkQueue
from d3bs.hosted.tenants import create_tenant

pytestmark = [pytest.mark.requires_postgres, pytest.mark.slow]

WF_PARKING = """\
workflow: parky
trigger:
  type: webhook
  provider: github
  map:
    mr_id: $payload.n
  inputs:
    mr_id: "!required"
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: $trigger.mr_id
  - id: nap
    type: timer
    duration: 2s
  - id: check2
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: $trigger.mr_id
edges:
  - from: check
    to: nap
  - from: nap
    to: check2
  - from: check2
    to: done
limits:
  max_node_executions: 20
  max_duration: 1h
  max_llm_calls: 5
"""

WF_FAST = WF_PARKING.replace("workflow: parky", "workflow: fasty").replace(
    "duration: 2s", "duration: 1s"
)


def _spawn_worker(dsn: str, env: dict[str, str]) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "d3bs",
            "worker",
            "--db-url",
            dsn,
            "--tick-seconds",
            "0.3",
            "--lease-seconds",
            "3",
            "--heartbeat-seconds",
            "1",
            "--grace-seconds",
            "1",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


async def _wait_status(pool: Any, run_pred: str, want: str, timeout: float = 30) -> str:
    async def _poll() -> str:
        while True:
            row = await pool.fetchrow(
                f"SELECT run_id, status FROM workflow_runs WHERE {run_pred}"
                " ORDER BY created_at DESC LIMIT 1"
            )
            if row is not None and row["status"] == want:
                return str(row["run_id"])
            await asyncio.sleep(0.2)

    return await asyncio.wait_for(_poll(), timeout)


@pytest.fixture
async def env_stack(pg_dsn: str, pg_store, tmp_path: Path,  # type: ignore[no-untyped-def]
                    monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    master = Fernet.generate_key().decode()
    env = {
        **os.environ,
        "D3BS_MASTER_KEY": master,
        "D3BS_FAKE_PROVIDERS": "1",
        "D3BS_FAKE_PROVIDERS_LOG": str(tmp_path / "calls.jsonl"),
        "D3BS_TENANT_RUN_ROOT": str(tmp_path / "tenants"),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    from d3bs.hosted.secrets import PostgresCredentialStore

    creds = PostgresCredentialStore(pool, master)
    await creds.set("acme", "github.token", "tok-acme-2proc-0123456789", accessor="test")
    return {"pool": pool, "env": env, "dsn": pg_dsn}


async def _store_workflow(pg_store, yaml_text: str, name: str) -> None:  # type: ignore[no-untyped-def]
    await pg_store.scoped("acme").put_workflow(name, yaml_text)


async def test_park_kill_handoff(env_stack: dict[str, Any], pg_store) -> None:  # type: ignore[no-untyped-def]
    pool = env_stack["pool"]
    await _store_workflow(pg_store, WF_PARKING, "parky")
    queue = PostgresWorkQueue(pool)
    await queue.put(
        QueueEvent(
            tenant_id="acme",
            event_id="d-handoff:parky",
            payload={"provider": "github", "event_type": "x",
                     "workflow_name": "parky", "body": {"n": 1}},
        )
    )

    worker_a = _spawn_worker(env_stack["dsn"], env_stack["env"])
    try:
        run_id = await _wait_status(pool, "workflow_name = 'parky'", "parked")
    finally:
        worker_a.kill()  # SIGKILL — no drain, no release
        worker_a.wait(timeout=10)

    # Worker B picks up the wake and finishes the second half.
    worker_b = _spawn_worker(env_stack["dsn"], env_stack["env"])
    try:
        done_id = await _wait_status(pool, "workflow_name = 'parky'", "done")
    finally:
        worker_b.send_signal(signal.SIGTERM)
        worker_b.wait(timeout=30)
    assert done_id == run_id

    execs = await pg_store.scoped("acme").list_executions(run_id)
    assert [(e.node_id, e.status) for e in execs] == [
        ("check", "ok"), ("nap", "ok"), ("check2", "ok"),
    ]


async def test_reap_and_recover(env_stack: dict[str, Any], pg_store) -> None:  # type: ignore[no-untyped-def]
    pool = env_stack["pool"]
    await _store_workflow(pg_store, WF_FAST, "fasty")
    scoped = pg_store.scoped("acme")
    from d3bs.core.workflow.engine import start_run
    from d3bs.core.workflow.schema import load_workflow_yaml_text

    run_id = await start_run(scoped, load_workflow_yaml_text(WF_FAST), {"mr_id": 9})
    # plant a stalled drive: running, dead owner, lease long expired
    await pool.execute(
        "UPDATE workflow_runs SET status = 'running', owner_id = 'w-dead',"
        " lease_expires_at = now() - interval '60s' WHERE run_id = $1",
        run_id,
    )
    worker = _spawn_worker(env_stack["dsn"], env_stack["env"])
    try:
        await _wait_status(pool, f"run_id = '{run_id}'", "done")
    finally:
        worker.send_signal(signal.SIGTERM)
        worker.wait(timeout=30)
    row = await pool.fetchrow(
        "SELECT status, owner_id FROM workflow_runs WHERE run_id = $1", run_id
    )
    assert row is not None and row["status"] == "done" and row["owner_id"] is None


async def test_two_workers_share_the_load(env_stack: dict[str, Any], pg_store) -> None:  # type: ignore[no-untyped-def]
    pool = env_stack["pool"]
    await _store_workflow(pg_store, WF_FAST, "fasty")
    queue = PostgresWorkQueue(pool)
    for i in range(10):
        await queue.put(
            QueueEvent(
                tenant_id="acme",
                event_id=f"d-load-{i}:fasty",
                payload={"provider": "github", "event_type": "x",
                         "workflow_name": "fasty", "body": {"n": i}},
            )
        )
    workers = [
        _spawn_worker(env_stack["dsn"], env_stack["env"]),
        _spawn_worker(env_stack["dsn"], env_stack["env"]),
    ]
    try:
        async def _all_done() -> None:
            while True:
                n = await pool.fetchval(
                    "SELECT COUNT(*) FROM workflow_runs"
                    " WHERE workflow_name = 'fasty' AND status = 'done'"
                )
                if int(n) == 10:
                    return
                await asyncio.sleep(0.3)

        await asyncio.wait_for(_all_done(), 90)
    finally:
        for w in workers:
            w.send_signal(signal.SIGTERM)
        for w in workers:
            w.wait(timeout=30)

    owners = await pool.fetch(
        "SELECT DISTINCT claimed_by FROM queue_events WHERE status = 'done'"
    )
    assert len(owners) >= 2  # both workers actually claimed events
    # every event exactly once
    rows = await pool.fetch(
        "SELECT attempts FROM queue_events WHERE event_id LIKE 'd-load-%'"
    )
    assert len(rows) == 10 and all(r["attempts"] == 1 for r in rows)
