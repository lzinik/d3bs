"""context.add / context.search through a real tenant runtime + engine."""

from __future__ import annotations

from typing import Any

import pytest
from cryptography.fernet import Fernet

from d3bs.core.workflow.engine import start_run
from d3bs.core.workflow.schema import load_workflow_yaml_text
from d3bs.hosted.secrets import PostgresCredentialStore
from d3bs.hosted.tenants import create_tenant
from d3bs.tenant_runtime import build_tenant_runtime

pytestmark = pytest.mark.requires_postgres

ADD_WF = """\
workflow: ctx_add
nodes:
  - id: ingest
    type: action
    action: context.add
    with:
      doc_id: runbook
      title: Deploy runbook
      body: Restart the pod, then roll the deployment and check the pipeline.
edges:
  - from: ingest
    to: done
limits:
  max_node_executions: 5
  max_duration: 1h
  max_llm_calls: 2
"""

SEARCH_WF = """\
workflow: ctx_search
trigger:
  type: manual
  inputs:
    query: "!required"
nodes:
  - id: find
    type: action
    action: context.search
    with:
      query: $trigger.query
      limit: 3
edges:
  - from: find
    to: done
limits:
  max_node_executions: 5
  max_duration: 1h
  max_llm_calls: 2
"""


@pytest.fixture
async def runtime_stack(pg_store, tmp_path: Any, monkeypatch: pytest.MonkeyPatch):  # type: ignore[no-untyped-def]
    monkeypatch.setenv("D3BS_TENANT_RUN_ROOT", str(tmp_path))
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    master = Fernet.generate_key().decode()
    creds = PostgresCredentialStore(pool, master)
    return {"base_store": pg_store, "cred_store": creds}


async def _runtime(stack: dict[str, Any]):  # type: ignore[no-untyped-def]
    return await build_tenant_runtime(
        "acme",
        base_store=stack["base_store"],
        cred_store=stack["cred_store"],
        accessor="test",
    )


async def test_add_then_search_workflow(runtime_stack: dict[str, Any]) -> None:
    scoped = runtime_stack["base_store"].scoped("acme")
    await scoped.put_workflow("ctx_add", ADD_WF)
    await scoped.put_workflow("ctx_search", SEARCH_WF)

    rt = await _runtime(runtime_stack)
    try:
        add_run = await start_run(rt.store, load_workflow_yaml_text(ADD_WF), {})
        handle = await rt.engine.execute(add_run)
        assert handle.status == "done"
        execs = await scoped.list_executions(add_run)
        assert execs[0].outputs == {
                "doc_id": "runbook", "created": True, "embedded": False
            }

        # re-adding is idempotent (upsert; created False)
        add_run2 = await start_run(rt.store, load_workflow_yaml_text(ADD_WF), {})
        await rt.engine.execute(add_run2)
        execs = await scoped.list_executions(add_run2)
        assert execs[0].outputs == {
                "doc_id": "runbook", "created": False, "embedded": False
            }
    finally:
        await rt.aclose()

    rt = await _runtime(runtime_stack)
    try:
        search_run = await start_run(
            rt.store, load_workflow_yaml_text(SEARCH_WF), {"query": "roll deployment"}
        )
        handle = await rt.engine.execute(search_run)
        assert handle.status == "done"
        out = (await scoped.list_executions(search_run))[0].outputs
        assert out["count"] == 1
        assert out["results"][0]["doc_id"] == "runbook"
        assert "deployment" in out["results"][0]["snippet"].lower()
    finally:
        await rt.aclose()
