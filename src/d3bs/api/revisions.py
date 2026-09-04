"""Workflow document revision history endpoints (PR 5.5, plan §3 item
12): list, read, and restore the numbered revisions ``PUT
/workflows/{name}`` appends whenever the stored YAML text changes (see
``core.workflow.store_protocol.WorkflowStore.put_workflow``).

Builtins never have stored revisions (they are not rows in the
``workflows`` table at all) — every endpoint here 404s for them the
same way ``get_workflow``/``delete_workflow`` already do.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from .auth import require_token
from .runs import store_for as _store
from .workflows import _serve_mode, _sync_webhook_binding, _validate_for_store

router = APIRouter(dependencies=[Depends(require_token)])


def _revision_summary(r: Any) -> dict[str, Any]:
    return {
        "rev": r.rev,
        "created_at": r.created_at.isoformat(),
        "created_by": r.created_by,
        "message": r.message,
        "size_bytes": r.size_bytes,
    }


@router.get("/workflows/{name}/revisions")
async def list_revisions(
    request: Request,
    name: str,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict[str, list[dict[str, Any]]]:
    store = _store(request)
    if await store.get_workflow(name) is None:
        raise HTTPException(status_code=404, detail=f"unknown workflow {name!r}")
    revisions = await store.list_revisions(name, limit=limit, offset=offset)
    return {"revisions": [_revision_summary(r) for r in revisions]}


@router.get("/workflows/{name}/revisions/{rev}")
async def get_revision(request: Request, name: str, rev: int) -> dict[str, Any]:
    revision = await _store(request).get_revision(name, rev)
    if revision is None:
        raise HTTPException(
            status_code=404, detail=f"unknown revision {rev} for workflow {name!r}"
        )
    return {
        "rev": revision.rev,
        "yaml": revision.yaml,
        "created_at": revision.created_at.isoformat(),
        "created_by": revision.created_by,
        "message": revision.message,
    }


@router.post("/workflows/{name}/revisions/{rev}/restore", status_code=201)
async def restore_revision(request: Request, name: str, rev: int) -> dict[str, int]:
    store = _store(request)
    revision = await store.get_revision(name, rev)
    if revision is None or revision.yaml is None:
        raise HTTPException(
            status_code=404, detail=f"unknown revision {rev} for workflow {name!r}"
        )
    yaml_text = revision.yaml
    # Re-validate through the SAME path PUT uses — an old revision that
    # no longer validates (schema/rules have moved on since it was
    # saved) gets the identical 422 shape and creates NO new revision
    # (the store write below never runs).
    doc, _warnings = await _validate_for_store(request, name, yaml_text)
    principal = request.state.principal
    new_rev = await store.put_workflow(
        name, yaml_text, created_by=principal.key_id, message=f"restore of rev {rev}"
    )
    if _serve_mode(request):
        await _sync_webhook_binding(request, name, doc)
    # NOTE (5.2 not yet merged into this branch): a schedule-trigger
    # sync equivalent to `_sync_webhook_binding` lives on `api/workflows.py`
    # under PR 5.2's cron-trigger work — if it has landed by the time
    # this PR rebases, call it here too (grep `api/workflows.py` for
    # `_sync_schedule`, per this PR's brief).
    return {"rev": new_rev}
