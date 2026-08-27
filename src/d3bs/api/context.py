"""Per-tenant context store endpoints (RAG v0).

Hosted serve mode only: the context store is a Postgres feature (see
``hosted/retrieval.py``). In self-hosted web mode these routes answer
501 — the route exists, the mode lacks the backend. No ``d3bs.hosted``
imports here (no-SDK leg + import gate): the store is read from
``app.state.context_store``, typed ``Any``.
"""

from __future__ import annotations

import re
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel

from .auth import require_token

router = APIRouter(dependencies=[Depends(require_token)])

MAX_DOC_BYTES = 262_144
DOC_ID_RE = re.compile(r"^[A-Za-z0-9._\-]{1,128}$")


class PutDocRequest(BaseModel):
    title: str
    body: str


def _store(request: Request) -> Any:
    store = getattr(request.app.state, "context_store", None)
    if store is None:
        raise HTTPException(
            status_code=501,
            detail="the context store is available in hosted serve mode only (v0)",
        )
    return store


def _tenant(request: Request) -> str:
    return str(request.state.principal.tenant_id)


async def _embedder(request: Request) -> Any | None:
    """The tenant's embedding source, or None. Built by the serve
    lifespan (lazy hosted import there — this module stays hosted-free
    for the import gate); absent in web mode."""
    factory = getattr(request.app.state, "context_embedder_factory", None)
    if factory is None:
        return None
    return await factory(_tenant(request))


@router.get("/context")
async def list_documents(
    request: Request,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, Any]:
    return await _store(request).list_docs(
        _tenant(request), limit=limit, offset=offset
    )


@router.get("/context/search")
async def search_documents(
    request: Request,
    q: str = Query(..., min_length=1),
    limit: int = Query(5, ge=1, le=20),
    mode: str = Query("auto", pattern="^(auto|lexical)$"),
) -> dict[str, Any]:
    out = await _store(request).search_auto(
        _tenant(request),
        q,
        limit=limit,
        embedder=await _embedder(request),
        mode=mode,
    )
    return {"results": out["results"], "mode": out["mode"]}


@router.get("/context/{doc_id}")
async def get_document(request: Request, doc_id: str) -> dict[str, Any]:
    doc = await _store(request).get(_tenant(request), doc_id)
    if doc is None:
        raise HTTPException(status_code=404, detail=f"unknown document {doc_id!r}")
    return doc


@router.put("/context/{doc_id}")
async def put_document(
    request: Request, doc_id: str, body: PutDocRequest
) -> dict[str, Any]:
    if not DOC_ID_RE.match(doc_id):
        raise HTTPException(
            status_code=422,
            detail="doc_id must match ^[A-Za-z0-9._-]{1,128}$",
        )
    if not body.title.strip() or not body.body.strip():
        raise HTTPException(status_code=422, detail="title and body are required")
    if len(body.body.encode()) > MAX_DOC_BYTES:
        raise HTTPException(
            status_code=422, detail=f"body exceeds {MAX_DOC_BYTES} bytes"
        )
    result = await _store(request).put_auto(
        _tenant(request),
        doc_id,
        body.title,
        body.body,
        embedder=await _embedder(request),
    )
    return {
        "doc_id": doc_id,
        "created": bool(result["created"]),
        "embedded": bool(result["embedded"]),
    }


@router.delete("/context/{doc_id}", status_code=204)
async def delete_document(request: Request, doc_id: str) -> Response:
    if not await _store(request).delete(_tenant(request), doc_id):
        raise HTTPException(status_code=404, detail=f"unknown document {doc_id!r}")
    return Response(status_code=204)
