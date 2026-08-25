"""PgContextStore: CRUD, upsert, tenant isolation, full-text semantics."""

from __future__ import annotations

import pytest

from d3bs.hosted.retrieval import PgContextStore
from d3bs.hosted.tenants import create_tenant

pytestmark = pytest.mark.requires_postgres


@pytest.fixture
async def store(pg_store):  # type: ignore[no-untyped-def]
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")
    return PgContextStore(pool)


async def test_crud_and_upsert(store: PgContextStore) -> None:
    assert await store.put("acme", "d1", "Deploy runbook", "Restart the pod.") is True
    assert await store.put("acme", "d1", "Deploy runbook", "Roll the deployment.") is False
    doc = await store.get("acme", "d1")
    assert doc is not None and doc["body"] == "Roll the deployment."
    listing = await store.list_docs("acme")
    assert listing["total"] == 1
    assert listing["documents"][0]["bytes"] == len("Roll the deployment.")
    assert await store.delete("acme", "d1") is True
    assert await store.delete("acme", "d1") is False
    assert await store.get("acme", "d1") is None


async def test_tenant_isolation(store: PgContextStore) -> None:
    await store.put("acme", "shared", "Acme doc", "acme secret plan")
    await store.put("globex", "shared", "Globex doc", "globex private plan")
    a = await store.get("acme", "shared")
    g = await store.get("globex", "shared")
    assert a is not None and a["body"] == "acme secret plan"
    assert g is not None and g["body"] == "globex private plan"
    # acme's search sees only its own doc; globex's "private plan" is
    # invisible even though it would match the query
    assert await store.search("globex", "private plan")  # globex CAN find it
    acme_hits = await store.search("acme", "plan")  # a term both docs share
    assert [h["title"] for h in acme_hits] == ["Acme doc"]  # tenant-fenced


async def test_websearch_semantics_and_ranking(store: PgContextStore) -> None:
    await store.put("acme", "ci", "CI pipeline",
                    "The continuous integration pipeline runs tests on every push.")
    await store.put("acme", "deploy", "Deployment",
                    "Deploy to production after the pipeline is green.")
    await store.put("acme", "unrelated", "Cooking", "Boil water for pasta.")

    # ranked: the CI doc mentions pipeline+tests more centrally
    hits = await store.search("acme", "pipeline tests")
    assert hits and hits[0]["doc_id"] == "ci"
    assert "pipeline" in hits[0]["snippet"].lower()

    # quoted phrase
    phrase = await store.search("acme", '"continuous integration"')
    assert [h["doc_id"] for h in phrase] == ["ci"]

    # no match → empty (also stopword-only → empty tsquery → empty)
    assert await store.search("acme", "kubernetes helm") == []
    assert await store.search("acme", "the and of") == []
