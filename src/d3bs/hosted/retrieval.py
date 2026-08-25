"""Per-tenant context store — RAG v0 over Postgres full-text search.

``to_tsvector('english', …)`` is core Postgres (no extension); the
generated ``tsv`` column + GIN index give lexical retrieval that ships
against the existing hosted database. Embeddings/pgvector are a
documented follow-up.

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


class PgContextStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def put(
        self, tenant_id: str, doc_id: str, title: str, body: str
    ) -> bool:
        """Upsert; returns True if the doc was created (vs updated)."""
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


class TenantRetrieval:
    """The retrieval provider injected into ActionContext per run.

    Bakes in the tenant id so the context actions carry no tenant
    dimension of their own. ``aclose`` is a no-op — the pool belongs to
    the base store, but ``TenantRuntime.aclose`` calls it on every
    provider.
    """

    def __init__(self, store: PgContextStore, tenant_id: str) -> None:
        self._store = store
        self._tenant = tenant_id

    async def add(self, doc_id: str, title: str, body: str) -> bool:
        return await self._store.put(self._tenant, doc_id, title, body)

    async def search(self, query: str, *, limit: int = 5) -> list[dict[str, Any]]:
        return await self._store.search(self._tenant, query, limit=limit)

    async def aclose(self) -> None:
        return None
