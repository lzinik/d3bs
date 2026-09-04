"""`schedule` trigger API in hosted serve mode (PR 5.2): PUT syncs per
tenant, GET shows it, GET /api/schedules is tenant-scoped, migration
0008 landed."""

from __future__ import annotations

import pytest

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres

CRON_WF_YAML = """\
workflow: cron_watch
trigger:
  type: schedule
  cron: "*/5 * * * *"
  timezone: UTC
  inputs:
    greeting: hi
nodes:
  - id: ping
    type: action
    action: context.search
    with: {query: hi}
edges:
  - from: ping
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 0
"""


async def test_schedule_sync_is_tenant_scoped(
    serve_app, two_tenants  # type: ignore[no-untyped-def]
) -> None:
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/workflows/cron_watch", headers=acme, json={"yaml": CRON_WF_YAML}
        )
        assert resp.status_code == 200, resp.text

        got = (await client.get("/api/workflows/cron_watch", headers=acme)).json()
        assert got["schedule"] is not None
        assert got["schedule"]["cron"] == "*/5 * * * *"

        acme_list = (await client.get("/api/schedules", headers=acme)).json()
        assert [s["workflow_name"] for s in acme_list["schedules"]] == ["cron_watch"]

        # globex has no such workflow/schedule — tenant-scoped, not global.
        globex_list = (await client.get("/api/schedules", headers=globex)).json()
        assert globex_list["schedules"] == []
        assert (
            await client.get("/api/workflows/cron_watch", headers=globex)
        ).status_code == 404

        resp = await client.delete("/api/workflows/cron_watch", headers=acme)
        assert resp.status_code == 204
        acme_list2 = (await client.get("/api/schedules", headers=acme)).json()
        assert acme_list2["schedules"] == []


async def test_migration_0008_creates_workflow_schedules_table(
    serve_app,  # type: ignore[no-untyped-def]
) -> None:
    pool = await serve_app.state.base_store._pool()
    version = await pool.fetchval(
        "SELECT MAX(version) FROM schema_migrations"
    )
    assert version is not None and version >= 8
    row = await pool.fetchval(
        "SELECT to_regclass('workflow_schedules')"
    )
    assert row == "workflow_schedules"
