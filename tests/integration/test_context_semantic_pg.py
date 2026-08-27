"""Semantic context search over pgvector: ordering, current-model
filtering, stale-vector NULLing, isolation, API wiring, degradation.

The semantic cases skip when the Postgres server has no pgvector
(local Homebrew installs typically don't) — CI's pgvector image runs
them. The degradation cases run everywhere.
"""

from __future__ import annotations

from typing import Any

import asyncpg
import pytest

from d3bs.hosted.retrieval import PgContextStore
from d3bs.hosted.tenants import create_tenant

from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres


class FakeEmbedder:
    """Deterministic vectors keyed by substring; embeds never fail."""

    def __init__(self, table: dict[str, list[float]], model: str = "fake-embed") -> None:
        self.table = table
        self.model = model
        self.llm_managed = False
        self.calls: list[str] = []

    async def embed(self, text: str, *, purpose: str) -> list[float] | None:
        self.calls.append(purpose)
        for key, vec in self.table.items():
            if key in text:
                return vec
        return [0.0, 0.0, 1.0]


EMBEDS = {
    "database tuning": [1.0, 0.0, 0.0],
    "pasta": [0.0, 1.0, 0.0],
    "spaghetti": [0.05, 0.95, 0.0],  # near "pasta", far from "database"
}


@pytest.fixture
async def vector_ready(pg_dsn: str) -> None:
    conn = await asyncpg.connect(pg_dsn)
    try:
        ok = await conn.fetchval(
            "SELECT EXISTS"
            " (SELECT 1 FROM pg_available_extensions WHERE name = 'vector')"
        )
    finally:
        await conn.close()
    if not ok:
        pytest.skip("pgvector not available on this Postgres server")


@pytest.fixture
async def store(pg_store: Any) -> PgContextStore:
    pool = await pg_store._pool()
    await create_tenant(pool, "acme")
    await create_tenant(pool, "globex")
    return PgContextStore(pool)


async def test_semantic_ordering_and_mode(
    vector_ready: None, store: PgContextStore
) -> None:
    emb = FakeEmbedder(EMBEDS)
    assert await store.vector_available() is True
    r1 = await store.put_auto(
        "acme", "db", "Postgres database tuning", "vacuum and indexes", embedder=emb
    )
    r2 = await store.put_auto(
        "acme", "food", "Cooking pasta", "boil water, add salt", embedder=emb
    )
    assert r1 == {"created": True, "embedded": True}
    assert r2 == {"created": True, "embedded": True}

    # the query shares no lexical token with either doc — semantic wins
    out = await store.search_auto(
        "acme", "how to make spaghetti", embedder=emb, limit=5
    )
    assert out["mode"] == "semantic"
    assert [r["doc_id"] for r in out["results"]] == ["food", "db"]
    assert out["results"][0]["rank"] > out["results"][1]["rank"]
    assert out["results"][0]["snippet"].startswith("boil water")

    # forced lexical: no token overlap → empty, mode reported
    forced = await store.search_auto(
        "acme", "how to make spaghetti", embedder=emb, mode="lexical"
    )
    assert forced == {"results": [], "mode": "lexical"}


async def test_model_mismatch_falls_back_to_lexical(
    vector_ready: None, store: PgContextStore
) -> None:
    writer = FakeEmbedder(EMBEDS, model="model-a")
    searcher = FakeEmbedder(EMBEDS, model="model-b")
    await store.put_auto("acme", "db", "database tuning notes", "vacuum", embedder=writer)
    out = await store.search_auto("acme", "database tuning", embedder=searcher)
    # no rows embedded under model-b → lexical fallback (which DOES match)
    assert out["mode"] == "lexical"
    assert [r["doc_id"] for r in out["results"]] == ["db"]


async def test_update_without_embedder_nulls_stale_vector(
    vector_ready: None, store: PgContextStore
) -> None:
    emb = FakeEmbedder(EMBEDS)
    await store.put_auto("acme", "db", "database tuning", "old body", embedder=emb)
    # re-put WITHOUT an embedder: the write must NULL the stale vector
    r = await store.put_auto("acme", "db", "database tuning", "new body")
    assert r == {"created": False, "embedded": False}
    out = await store.search_auto("acme", "database tuning", embedder=emb)
    assert out["mode"] == "lexical"  # zero current-model embedded rows remain


async def test_semantic_isolation_across_tenants(
    vector_ready: None, store: PgContextStore
) -> None:
    emb = FakeEmbedder(EMBEDS)
    await store.put_auto("acme", "db", "database tuning", "vacuum", embedder=emb)
    out = await store.search_auto("globex", "database tuning", embedder=emb)
    assert out["results"] == [] and out["mode"] == "lexical"


async def test_api_semantic_wiring(
    vector_ready: None, serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """PUT embeds via the app.state factory; search reports semantic;
    ?mode=lexical overrides."""
    emb = FakeEmbedder(EMBEDS)

    async def factory(tenant_id: str) -> FakeEmbedder:
        return emb

    serve_app.state.context_embedder_factory = factory
    acme = _auth(two_tenants["acme"])
    try:
        async with _client(serve_app) as client:
            resp = await client.put(
                "/api/context/db",
                headers=acme,
                json={"title": "database tuning", "body": "vacuum and indexes"},
            )
            assert resp.status_code == 200
            assert resp.json() == {"doc_id": "db", "created": True, "embedded": True}

            got = await client.get(
                "/api/context/search", headers=acme, params={"q": "spaghetti"}
            )
            body = got.json()
            # 'spaghetti' embeds near nothing here, but 'db' still ranks
            assert body["mode"] == "semantic" and len(body["results"]) == 1

            forced = await client.get(
                "/api/context/search",
                headers=acme,
                params={"q": "spaghetti", "mode": "lexical"},
            )
            assert forced.json() == {"results": [], "mode": "lexical"}
    finally:
        del serve_app.state.context_embedder_factory


async def test_degradation_without_embedder(store: PgContextStore) -> None:
    """Runs on EVERY Postgres (no pgvector needed): no embedding source
    → writes say embedded false, search stays lexical."""
    r = await store.put_auto("acme", "d1", "Deploy runbook", "Restart the pod.")
    assert r == {"created": True, "embedded": False}
    out = await store.search_auto("acme", "restart pod")
    assert out["mode"] == "lexical"
    assert [x["doc_id"] for x in out["results"]] == ["d1"]


async def test_api_degradation_without_factory(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    acme = _auth(two_tenants["acme"])
    async with _client(serve_app) as client:
        resp = await client.put(
            "/api/context/d1",
            headers=acme,
            json={"title": "Deploy runbook", "body": "Restart the pod."},
        )
        assert resp.json() == {"doc_id": "d1", "created": True, "embedded": False}
        got = await client.get(
            "/api/context/search", headers=acme, params={"q": "restart"}
        )
        body = got.json()
        assert body["mode"] == "lexical" and len(body["results"]) == 1
