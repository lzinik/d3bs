"""Per-tenant context store — lexical full-text + optional pgvector.

``to_tsvector('english', …)`` is core Postgres (no extension) and is
always available. When the pgvector extension is present (init_pg
applies VECTOR_SCHEMA) AND the tenant has an embedding source
(``hosted/embeddings.py``), search goes semantic: cosine distance over
rows embedded under the CURRENT model, falling back to lexical when
anything in that chain is missing. Vectors ride as text literals
(``$n::vector``) — asyncpg has no vector codec and per-tenant stores
are small enough for exact scans (no index in v1).

Two layers: ``PgContextStore`` (raw pool ops, all tenant-keyed) and
``TenantRetrieval`` (the action-facing provider injected into
``ActionContext.providers['retrieval']`` per run).
"""

from __future__ import annotations

from typing import Any

import asyncpg

#: Body cap well under the ~1 MB tsvector limit; enforced at the API
#: and action layers too so the DB never has to reject a write.
MAX_DOC_BYTES = 262_144


def _vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(str(float(v)) for v in vec) + "]"


class PgContextStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._vector: bool | None = None

    async def vector_available(self) -> bool:
        """True when the pgvector extension (and thus VECTOR_SCHEMA) is
        installed in this database. Cached per store instance."""
        if self._vector is None:
            self._vector = bool(
                await self._pool.fetchval(
                    "SELECT EXISTS"
                    " (SELECT 1 FROM pg_extension WHERE extname = 'vector')"
                )
            )
        return self._vector

    async def put(
        self,
        tenant_id: str,
        doc_id: str,
        title: str,
        body: str,
        *,
        embedding: list[float] | None = None,
        embedding_model: str | None = None,
    ) -> bool:
        """Upsert; returns True if the doc was created (vs updated).

        With pgvector present the embedding columns are ALWAYS written —
        an update without a fresh embedding NULLs them, so a stale
        vector can never describe a newer body.
        """
        if await self.vector_available():
            created = await self._pool.fetchval(
                "INSERT INTO context_documents"
                " (tenant_id, doc_id, title, body, embedding, embedding_model)"
                " VALUES ($1, $2, $3, $4, $5::vector, $6)"
                " ON CONFLICT (tenant_id, doc_id) DO UPDATE SET"
                "  title = excluded.title, body = excluded.body,"
                "  embedding = excluded.embedding,"
                "  embedding_model = excluded.embedding_model,"
                "  updated_at = now()"
                " RETURNING (xmax = 0) AS created",
                tenant_id,
                doc_id,
                title,
                body,
                _vector_literal(embedding) if embedding is not None else None,
                embedding_model if embedding is not None else None,
            )
            return bool(created)
        created = await self._pool.fetchval(
            "INSERT INTO context_documents (tenant_id, doc_id, title, body)"
            " VALUES ($1, $2, $3, $4)"
            " ON CONFLICT (tenant_id, doc_id) DO UPDATE SET"
            "  title = excluded.title, body = excluded.body, updated_at = now()"
            " RETURNING (xmax = 0) AS created",
            tenant_id,
            doc_id,
            title,
            body,
        )
        return bool(created)

    async def put_auto(
        self,
        tenant_id: str,
        doc_id: str,
        title: str,
        body: str,
        *,
        embedder: Any | None = None,
    ) -> dict[str, Any]:
        """Upsert with best-effort embedding; never fails the write for
        an embedding problem — the response says what happened."""
        embedding: list[float] | None = None
        model: str | None = None
        if embedder is not None and await self.vector_available():
            embedding = await embedder.embed(f"{title}\n\n{body}", purpose="put")
            if embedding is not None:
                model = str(embedder.model)
        created = await self.put(
            tenant_id,
            doc_id,
            title,
            body,
            embedding=embedding,
            embedding_model=model,
        )
        return {"created": created, "embedded": embedding is not None}

    async def get(self, tenant_id: str, doc_id: str) -> dict[str, Any] | None:
        row = await self._pool.fetchrow(
            "SELECT doc_id, title, body, created_at, updated_at"
            " FROM context_documents WHERE tenant_id = $1 AND doc_id = $2",
            tenant_id,
            doc_id,
        )
        if row is None:
            return None
        return {
            "doc_id": row["doc_id"],
            "title": row["title"],
            "body": row["body"],
            "created_at": row["created_at"].isoformat(),
            "updated_at": row["updated_at"].isoformat(),
        }

    async def delete(self, tenant_id: str, doc_id: str) -> bool:
        row = await self._pool.fetchval(
            "DELETE FROM context_documents WHERE tenant_id = $1 AND doc_id = $2"
            " RETURNING doc_id",
            tenant_id,
            doc_id,
        )
        return row is not None

    async def list_docs(
        self, tenant_id: str, *, limit: int = 50, offset: int = 0
    ) -> dict[str, Any]:
        total = await self._pool.fetchval(
            "SELECT COUNT(*) FROM context_documents WHERE tenant_id = $1", tenant_id
        )
        rows = await self._pool.fetch(
            "SELECT doc_id, title, octet_length(body) AS bytes, created_at, updated_at"
            " FROM context_documents WHERE tenant_id = $1"
            " ORDER BY updated_at DESC LIMIT $2 OFFSET $3",
            tenant_id,
            limit,
            offset,
        )
        return {
            "total": int(total),
            "documents": [
                {
                    "doc_id": r["doc_id"],
                    "title": r["title"],
                    "bytes": int(r["bytes"]),
                    "created_at": r["created_at"].isoformat(),
                    "updated_at": r["updated_at"].isoformat(),
                }
                for r in rows
            ],
        }

    async def search(
        self, tenant_id: str, query: str, *, limit: int = 5
    ) -> list[dict[str, Any]]:
        rows = await self._pool.fetch(
            "SELECT doc_id, title,"
            "  ts_rank(tsv, q) AS rank,"
            "  ts_headline('english', body, q,"
            "    'MaxFragments=2, MaxWords=25, MinWords=10') AS snippet"
            " FROM context_documents, websearch_to_tsquery('english', $2) q"
            " WHERE tenant_id = $1 AND tsv @@ q"
            " ORDER BY rank DESC, doc_id LIMIT $3",
            tenant_id,
            query,
            limit,
        )
        return [
            {
                "doc_id": r["doc_id"],
                "title": r["title"],
                "snippet": r["snippet"],
                "rank": float(r["rank"]),
            }
            for r in rows
        ]

    async def _search_semantic(
        self, tenant_id: str, query_vec: list[float], model: str, *, limit: int
    ) -> list[dict[str, Any]]:
        rows = await self._pool.fetch(
            "SELECT doc_id, title, left(body, 200) AS snippet,"
            "  1 - (embedding <=> $2::vector) AS rank"
            " FROM context_documents"
            " WHERE tenant_id = $1 AND embedding IS NOT NULL"
            "  AND embedding_model = $3"
            " ORDER BY embedding <=> $2::vector, doc_id LIMIT $4",
            tenant_id,
            _vector_literal(query_vec),
            model,
            limit,
        )
        return [
            {
                "doc_id": r["doc_id"],
                "title": r["title"],
                "snippet": r["snippet"],
                "rank": float(r["rank"]),
            }
            for r in rows
        ]

    async def search_auto(
        self,
        tenant_id: str,
        query: str,
        *,
        limit: int = 5,
        embedder: Any | None = None,
        mode: str = "auto",
    ) -> dict[str, Any]:
        """Semantic when possible, lexical otherwise; reports which.

        Semantic needs: mode != "lexical", an embedder, the extension,
        a successful query embedding, and ≥1 row embedded under the
        embedder's CURRENT model — any miss falls back to lexical.
        """
        if mode != "lexical" and embedder is not None and await self.vector_available():
            vec = await embedder.embed(query, purpose="search")
            if vec is not None:
                results = await self._search_semantic(
                    tenant_id, vec, embedder.model, limit=limit
                )
                if results:
                    return {"results": results, "mode": "semantic"}
        return {
            "results": await self.search(tenant_id, query, limit=limit),
            "mode": "lexical",
        }


class TenantRetrieval:
    """The retrieval provider injected into ActionContext per run.

    Bakes in the tenant id so the context actions carry no tenant
    dimension of their own. ``aclose`` is a no-op — the pool belongs to
    the base store, but ``TenantRuntime.aclose`` calls it on every
    provider.
    """

    def __init__(
        self,
        store: PgContextStore,
        tenant_id: str,
        *,
        embeddings: Any | None = None,
    ) -> None:
        self._store = store
        self._tenant = tenant_id
        self._embeddings = embeddings

    async def add(self, doc_id: str, title: str, body: str) -> dict[str, Any]:
        return await self._store.put_auto(
            self._tenant, doc_id, title, body, embedder=self._embeddings
        )

    async def search(self, query: str, *, limit: int = 5) -> dict[str, Any]:
        return await self._store.search_auto(
            self._tenant, query, limit=limit, embedder=self._embeddings
        )

    async def aclose(self) -> None:
        return None
