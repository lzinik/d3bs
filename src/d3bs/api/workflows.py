"""Workflow endpoints: catalog, CRUD over stored documents, validation,
trigger, and export.

Stored documents live as YAML text in the store's ``workflows`` table
(schema v2) and shadow builtins at trigger/read time; builtin names are
read-only (fork under a new name). Env expansion policy: ``/validate``
is lenient — unset ``${VAR}`` references become warnings — while
trigger/export expand strictly against the server environment, matching
the CLI's semantics.
"""

from __future__ import annotations

import asyncio
import io
import os
import tempfile
import zipfile
from pathlib import Path
from typing import Any

import yaml as pyyaml
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

from ..core.config import _ENV_PATTERN, ConfigError, _walk_and_expand
from ..core.workflow.engine import WorkflowEngineError
from ..core.workflow.schema import (
    WorkflowDoc,
    WorkflowValidationError,
    load_workflow,
    load_workflow_doc,
)
from ..core.workflow.store_protocol import WorkflowStore
from ..export import export_pack
from ..workflows import BUILTIN_WORKFLOWS
from .auth import require_token
from .events import spawn_run_task
from .models import TriggerRequest, TriggerResponse

router = APIRouter(dependencies=[Depends(require_token)])

#: Mirrors ``_read_yaml_bounded``'s cap for on-disk documents.
MAX_YAML_BYTES = 1_000_000

EXPORT_FORMATS = {"claude", "generic"}


class PutWorkflowRequest(BaseModel):
    yaml: str
    layout: dict[str, dict[str, float]] | None = None


class PutLayoutRequest(BaseModel):
    layout: dict[str, dict[str, float]] = Field(default_factory=dict)


class ValidateRequest(BaseModel):
    yaml: str


def _store(request: Request) -> WorkflowStore:
    return request.app.state.runtime.store


def _parse_yaml_text(text: str) -> dict[str, Any]:
    if len(text.encode()) > MAX_YAML_BYTES:
        raise HTTPException(status_code=422, detail={"errors": ["document exceeds 1MB"]})
    try:
        raw = pyyaml.safe_load(text)
    except pyyaml.YAMLError as exc:
        raise HTTPException(
            status_code=422, detail={"errors": [f"not valid YAML: {exc}"]}
        ) from exc
    if not isinstance(raw, dict):
        raise HTTPException(
            status_code=422, detail={"errors": ["workflow document must be a mapping"]}
        )
    return raw


def _validate_lenient(text: str) -> tuple[WorkflowDoc, list[str]]:
    """Structure-validate with unset env refs seeded empty; report them.

    Raises WorkflowValidationError for structural problems.
    """
    raw = _parse_yaml_text(text)
    names = {m.group("name") for m in _ENV_PATTERN.finditer(text) if m.group("default") is None}
    missing = sorted(name for name in names if name not in os.environ)
    env = {**os.environ, **dict.fromkeys(missing, "")}
    doc = load_workflow_doc(_walk_and_expand(raw, env))
    warnings = [
        f"${{{name}}} is unset in the server environment; triggering will fail until it is set"
        for name in missing
    ]
    return doc, warnings


def _load_strict(text: str) -> WorkflowDoc:
    raw = _parse_yaml_text(text)
    expanded = _walk_and_expand(raw, dict(os.environ))
    return load_workflow_doc(expanded)


def _doc_json(doc: WorkflowDoc) -> dict[str, Any]:
    return doc.model_dump(mode="json", by_alias=True, exclude_none=True)


async def _resolve_doc(request: Request, name: str) -> WorkflowDoc:
    """Trigger/export resolution: stored (strict env) → builtin → 404."""
    stored = await _store(request).get_workflow(name)
    if stored is not None:
        try:
            return _load_strict(stored.yaml)
        except ConfigError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except WorkflowValidationError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    try:
        return load_workflow(name)
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
#  Catalog + document CRUD
# ---------------------------------------------------------------------------


@router.get("/workflows")
async def list_workflows(request: Request) -> dict[str, list[dict[str, Any]]]:
    stored = await _store(request).list_workflows()
    stored_names = {w.name for w in stored}
    items: list[dict[str, Any]] = [
        {"name": w.name, "source": "stored", "updated_at": w.updated_at.isoformat()}
        for w in stored
    ]
    items += [
        {"name": name, "source": "builtin"}
        for name in sorted(BUILTIN_WORKFLOWS)
        if name not in stored_names
    ]
    items.sort(key=lambda i: str(i["name"]))
    return {"workflows": items}


@router.get("/workflows/{name}")
async def get_workflow(request: Request, name: str) -> dict[str, Any]:
    stored = await _store(request).get_workflow(name)
    if stored is not None:
        try:
            doc, warnings = _validate_lenient(stored.yaml)
        except WorkflowValidationError as exc:  # stored docs are always valid; belt+braces
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        return {
            "name": name,
            "source": "stored",
            "yaml": stored.yaml,
            "doc": _doc_json(doc),
            "layout": stored.layout,
            "warnings": warnings,
        }
    if name in BUILTIN_WORKFLOWS:
        doc = load_workflow(name)
        return {
            "name": name,
            "source": "builtin",
            "yaml": pyyaml.safe_dump(BUILTIN_WORKFLOWS[name], sort_keys=False),
            "doc": _doc_json(doc),
            "layout": None,
            "warnings": [],
        }
    raise HTTPException(status_code=404, detail=f"unknown workflow {name!r}")


@router.put("/workflows/{name}")
async def put_workflow(
    request: Request, name: str, body: PutWorkflowRequest
) -> dict[str, Any]:
    if name in BUILTIN_WORKFLOWS:
        raise HTTPException(
            status_code=409,
            detail=f"{name!r} is a builtin — fork it under a new name",
        )
    try:
        doc, warnings = _validate_lenient(body.yaml)
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=422, detail={"errors": [str(exc)]}) from exc
    if doc.workflow != name:
        raise HTTPException(
            status_code=422,
            detail={
                "errors": [
                    f"document field workflow: {doc.workflow!r} must match the "
                    f"stored name {name!r}"
                ]
            },
        )
    await _store(request).put_workflow(name, body.yaml, layout=body.layout)
    return {"name": name, "warnings": warnings}


@router.delete("/workflows/{name}", status_code=204)
async def delete_workflow(request: Request, name: str) -> Response:
    if name in BUILTIN_WORKFLOWS:
        raise HTTPException(status_code=403, detail="builtins cannot be deleted")
    if not await _store(request).delete_workflow(name):
        raise HTTPException(status_code=404, detail=f"unknown workflow {name!r}")
    return Response(status_code=204)


@router.put("/workflows/{name}/layout", status_code=204)
async def put_layout(request: Request, name: str, body: PutLayoutRequest) -> Response:
    if not await _store(request).put_workflow_layout(name, body.layout):
        raise HTTPException(
            status_code=404, detail=f"no stored workflow {name!r} (builtin layouts are ephemeral)"
        )
    return Response(status_code=204)


@router.post("/workflows/validate")
async def validate_workflow(body: ValidateRequest) -> dict[str, Any]:
    try:
        doc, warnings = _validate_lenient(body.yaml)
    except HTTPException as exc:
        detail = exc.detail if isinstance(exc.detail, dict) else {"errors": [str(exc.detail)]}
        return {"ok": False, "errors": detail.get("errors", []), "warnings": []}
    except WorkflowValidationError as exc:
        return {"ok": False, "errors": [str(exc)], "warnings": []}
    return {"ok": True, "errors": [], "warnings": warnings, "doc": _doc_json(doc)}


# ---------------------------------------------------------------------------
#  Trigger + export
# ---------------------------------------------------------------------------


@router.post("/workflows/{name}/trigger", status_code=202)
async def trigger_workflow(
    request: Request, name: str, body: TriggerRequest | None = None
) -> TriggerResponse:
    doc = await _resolve_doc(request, name)
    engine = request.app.state.runtime.engine
    inputs = body.inputs if body is not None else {}
    try:
        # start_run validates required inputs synchronously and creates
        # the run row; only the (long) execute happens in the background.
        run_id = await engine.start_run(doc, inputs)
    except WorkflowEngineError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    spawn_run_task(request.app, run_id, engine.execute(run_id))
    return TriggerResponse(run_id=run_id)


@router.get("/workflows/{name}/export")
async def export_workflow(
    request: Request, name: str, formats: str | None = None
) -> Response:
    wanted = set(formats.split(",")) if formats else set(EXPORT_FORMATS)
    if not wanted <= EXPORT_FORMATS:
        raise HTTPException(
            status_code=422,
            detail=f"formats must be a comma list from {sorted(EXPORT_FORMATS)}",
        )
    doc = await _resolve_doc(request, name)

    def _render() -> bytes:
        with tempfile.TemporaryDirectory(prefix="d3bs-export-") as tmp:
            written = export_pack(doc, tmp, formats=wanted)
            buffer = io.BytesIO()
            with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
                for path in written:
                    zf.write(path, path.relative_to(Path(tmp)).as_posix())
            return buffer.getvalue()

    payload = await asyncio.to_thread(_render)
    return Response(
        content=payload,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{doc.workflow}-pack.zip"'
        },
    )
