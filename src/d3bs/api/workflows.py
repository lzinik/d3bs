"""Workflow endpoints: catalog, CRUD over stored documents, validation,
trigger, and export.

Stored documents live as YAML text in the store's ``workflows`` table
(schema v2) and shadow builtins at trigger/read time; builtin names are
read-only (fork under a new name).

Reference policy (H5 — see ``core.workflow.schema.SECRET_REF`` and
``REF_PLACEMENT_MSG``): ``${secret:KEY}`` (serve) / ``${VAR}`` (web,
``D3BS_WF_`` prefix only) are NEVER substituted into the document by
this module — the engine resolves them per action leaf at BIND time.
What this module still does, at PUT/validate/trigger, is validate that
a reference is legal: placement (``with:`` only — schema-enforced),
naming (allowed env prefix / no server env at all in serve mode), and,
strictly at trigger, existence (the referenced key/var is actually
there) — mirroring the CLI's old "fail loudly at load time" contract
without ever keeping the resolved value.
"""

from __future__ import annotations

import asyncio
import io
import os
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml as pyyaml
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

from ..core.config import _ENV_PATTERN, WF_ENV_PREFIX, ConfigError, _is_allowed_wf_env_name
from ..core.workflow.engine import WorkflowEngineError
from ..core.workflow.schema import (
    SECRET_REF,
    NodeSpec,
    WorkflowDoc,
    WorkflowValidationError,
    load_workflow,
    load_workflow_doc,
)
from ..export import DEFAULT_FORMATS, export_pack
from ..export import SUPPORTED_FORMATS as EXPORT_FORMATS
from ..workflows import BUILTIN_WORKFLOWS
from .auth import require_token
from .events import spawn_run_task
from .models import TriggerRequest, TriggerResponse

router = APIRouter(dependencies=[Depends(require_token)])

#: Mirrors ``_read_yaml_bounded``'s cap for on-disk documents.
MAX_YAML_BYTES = 1_000_000


class PutWorkflowRequest(BaseModel):
    yaml: str
    layout: dict[str, dict[str, float]] | None = None
    #: PR 5.5: an optional note stamped on the new revision this PUT
    #: appends (ignored when the yaml text is unchanged — see
    #: ``WorkflowStore.put_workflow``).
    message: str | None = Field(default=None, max_length=500)


class PutLayoutRequest(BaseModel):
    layout: dict[str, dict[str, float]] = Field(default_factory=dict)


class ValidateRequest(BaseModel):
    yaml: str


from .runs import store_for as _store  # noqa: E402 — tenant-scoped in serve mode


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


def _validate_lenient(
    text: str, *, serve_mode: bool = False
) -> tuple[WorkflowDoc, list[str]]:
    """Structure-validate WITHOUT substituting ``${secret:KEY}``/``${VAR}``
    (H5) — the document keeps every reference literal; the engine
    resolves them per action leaf at bind time. Raises
    WorkflowValidationError for structural problems, including a
    reference outside ``with:`` (``schema._check_reference_placement``).

    In serve mode plain ``${VAR}`` is a hard error (server-env
    exfiltration) checked up front for a clearer message than the
    generic placement one; ``${secret:KEY}`` existence is NOT probed
    here (only at trigger — see ``_load_strict_serve`` — so a document
    can be saved before its credential is provisioned). In web mode
    ``${VAR}`` is restricted to the ``D3BS_WF_`` prefix and an unset
    allowed var is a WARNING, not an error (same reasoning).
    """
    if serve_mode:
        env_names = sorted({m.group("name") for m in _ENV_PATTERN.finditer(text)})
        if env_names:
            raise WorkflowValidationError(
                "server environment references are not available in hosted "
                f"mode: {', '.join('${' + n + '}' for n in env_names)} — "
                "use ${secret:KEY} (tenant credential store) instead"
            )
        raw = _parse_yaml_text(text)
        return load_workflow_doc(raw), []

    raw = _parse_yaml_text(text)
    doc = load_workflow_doc(raw)
    names = sorted({m.group("name") for m in _ENV_PATTERN.finditer(text)})
    disallowed = [n for n in names if not _is_allowed_wf_env_name(n)]
    if disallowed:
        raise WorkflowValidationError(
            f"environment references are limited to the {WF_ENV_PREFIX!r} "
            "prefix in web mode: " + ", ".join("${" + n + "}" for n in disallowed)
        )
    required = {
        m.group("name") for m in _ENV_PATTERN.finditer(text) if m.group("default") is None
    }
    missing = sorted(name for name in required if name not in os.environ)
    warnings = [
        f"${{{name}}} is unset in the server environment; triggering will fail until it is set"
        for name in missing
    ]
    return doc, warnings


def _load_strict(text: str) -> WorkflowDoc:
    """Web-mode strict load (trigger/export): same reference policy as
    ``_validate_lenient``, but an unset allowed ``${VAR}`` fails loudly
    here instead of warning — matching the CLI's "fail at load time"
    contract. The looked-up value is discarded; only its presence is
    checked. The document itself is never substituted (H5)."""
    raw = _parse_yaml_text(text)
    doc = load_workflow_doc(raw)
    names = sorted({m.group("name") for m in _ENV_PATTERN.finditer(text)})
    disallowed = [n for n in names if not _is_allowed_wf_env_name(n)]
    if disallowed:
        raise ConfigError(
            f"environment references are limited to the {WF_ENV_PREFIX!r} "
            "prefix in web mode: " + ", ".join("${" + n + "}" for n in disallowed)
        )
    required = {
        m.group("name") for m in _ENV_PATTERN.finditer(text) if m.group("default") is None
    }
    missing = sorted(name for name in required if name not in os.environ)
    if missing:
        raise ConfigError(
            "Environment variable(s) required but unset: "
            + ", ".join(f"${{{name}}}" for name in missing)
        )
    return doc


async def _load_strict_serve(request: Request, text: str) -> WorkflowDoc:
    """Hosted strict load (trigger/export): validate that every
    ``${secret:KEY}`` names a key the tenant actually has — an audited
    existence probe against the credential store — and reject ``${VAR}``
    outright. The resolved value is discarded here; the engine resolves
    it again, per action leaf, at BIND time (H5) — never embedded in
    the document or the run row."""
    if _ENV_PATTERN.search(text):
        raise HTTPException(
            status_code=422,
            detail="server environment references (${VAR}) are not available "
            "in hosted mode",
        )
    raw = _parse_yaml_text(text)
    try:
        doc = load_workflow_doc(raw)
    except WorkflowValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={"errors": [str(exc)], "errors_structured": exc.structured},
        ) from exc

    principal = request.state.principal
    cred_store = request.app.state.cred_store
    keys = sorted({m.group(1) for m in SECRET_REF.finditer(text)})
    missing: list[str] = []
    for key in keys:
        value = await cred_store.resolve(
            principal.tenant_id, key, accessor="serve:trigger"
        )
        if value is None:
            missing.append(key)
    if missing:
        raise HTTPException(
            status_code=422,
            detail="unset tenant credentials referenced by the document: "
            + ", ".join("${secret:" + k + "}" for k in missing),
        )
    return doc


def _doc_json(doc: WorkflowDoc) -> dict[str, Any]:
    return doc.model_dump(mode="json", by_alias=True, exclude_none=True)


def _serve_mode(request: Request) -> bool:
    return bool(request.app.state.mode == "serve")


#: Private-beta gate (decision #1, PR 3.5 — see docs/hosted.md's Status
#: box): hosted mode ships with task-per-run sandbox isolation still
#: process-level, not per-run (`docs/sandbox-decision.md`) — an operator
#: opts a trusted deployment into workspace-touching nodes explicitly.
#: `d3bs web` is unaffected (self-hosted; the operator IS the sandbox
#: owner). Also read by `hosted/worker.py`/`hosted/dispatch.py` at drive
#: time — defense in depth against a doc accepted while the flag was set,
#: then driven after an operator turned it back off.
WORKSPACE_GATE_ENV = "D3BS_SERVE_ALLOW_WORKSPACE"


def workspace_allowed() -> bool:
    return os.environ.get(WORKSPACE_GATE_ENV, "") not in ("", "0", "false", "False")


def first_workspace_node(doc: WorkflowDoc) -> NodeSpec | None:
    """First node (doc order) that touches a workspace — mirrors
    ``schema.py``'s own ``touches_workspace`` warning check (``needs_workspace:
    true``, or an action starting ``workspace.``) plus ``shell.run``
    explicitly, which needs a live workspace but does not itself set
    ``needs_workspace`` in the schema. Duplicated rather than imported from
    ``schema.py`` (3.3's file) — this is a serve-mode POLICY gate, not a
    structural validation rule, and belongs entirely in ``api/``/the
    worker (see this PR's brief)."""
    for node in doc.nodes:
        if node.needs_workspace:
            return node
        if node.type == "action" and (
            (node.action or "").startswith("workspace.") or node.action == "shell.run"
        ):
            return node
    return None


def check_workspace_allowed(doc: WorkflowDoc) -> None:
    """Raise a 422 iff ``doc`` touches a workspace and the operator flag
    is unset — called at PUT (and restore) and at trigger, serve mode
    only. The message text is part of the contract (brief's exact
    suffix) — an operator grepping logs finds the flag name in the error
    itself."""
    if workspace_allowed():
        return
    node = first_workspace_node(doc)
    if node is None:
        return
    raise HTTPException(
        status_code=422,
        detail=(
            f"node {node.id!r}: private beta: workspace nodes are disabled "
            f"in hosted mode (operator flag {WORKSPACE_GATE_ENV})"
        ),
    )


async def _resolve_doc(request: Request, name: str) -> WorkflowDoc:
    """Trigger/export resolution: stored (strict) → builtin → 404.

    Strictness differs by mode: web checks every ``${VAR}`` is present
    in the server env (self-hosted semantics); serve checks every
    ``${secret:KEY}`` names a key the tenant has and refuses ``${VAR}``
    outright. Neither substitutes — the returned document keeps every
    reference literal; the engine resolves them at bind time (H5).
    """
    stored = await _store(request).get_workflow(name)
    if stored is not None:
        try:
            if _serve_mode(request):
                return await _load_strict_serve(request, stored.yaml)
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


@router.get("/templates")
async def list_templates() -> dict[str, list[dict[str, str]]]:
    from ..workflows import list_templates as _list

    return {"templates": _list()}


@router.get("/workflows/{name}")
async def get_workflow(request: Request, name: str) -> dict[str, Any]:
    stored = await _store(request).get_workflow(name)
    if stored is not None:
        try:
            doc, warnings = _validate_lenient(stored.yaml, serve_mode=_serve_mode(request))
        except WorkflowValidationError as exc:  # stored docs are always valid; belt+braces
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        webhook_url: str | None = None
        if _serve_mode(request) and doc.trigger.type == "webhook":
            token = await request.app.state.tenant_directory.webhook_token_for_tenant(
                request.state.principal.tenant_id
            )
            if token:
                webhook_url = f"/webhooks/{doc.trigger.provider}/{token}"
        return {
            "name": name,
            "source": "stored",
            "yaml": stored.yaml,
            "doc": _doc_json(doc),
            "layout": stored.layout,
            "warnings": warnings,
            "webhook_url": webhook_url,
            "rev": stored.rev,
            "schedule": await _schedule_json(request, name),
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
            "rev": None,
            "schedule": None,
        }
    raise HTTPException(status_code=404, detail=f"unknown workflow {name!r}")


async def _validate_for_store(
    request: Request, name: str, yaml_text: str
) -> tuple[WorkflowDoc, list[str]]:
    """Shared PUT/restore (``api/revisions.py``) validation: structural
    checks (``_validate_lenient``), the document's ``workflow:`` field
    matching the stored ``name``, and (serve mode, webhook trigger) that
    a provider secret is already on file. Raises ``HTTPException(422)``
    with the same detail shape either caller has always used, on any
    failure — restoring an old revision that no longer validates gets
    exactly the PUT error shape, and stores nothing (PR 5.5)."""
    try:
        doc, warnings = _validate_lenient(yaml_text, serve_mode=_serve_mode(request))
    except WorkflowValidationError as exc:
        raise HTTPException(
            status_code=422,
            detail={"errors": [str(exc)], "errors_structured": exc.structured},
        ) from exc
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
    if _serve_mode(request):
        check_workspace_allowed(doc)
    if _serve_mode(request) and doc.trigger.type == "webhook":
        # Registration-time fail-secure: a webhook-bound workflow needs a
        # non-empty provider secret BEFORE it can be saved — the per-
        # tenant descendant of the daemon's empty-secret boot check.
        principal = request.state.principal
        secret = await request.app.state.cred_store.resolve(
            principal.tenant_id,
            f"webhook.{doc.trigger.provider}.secret",
            accessor="serve:workflow-put",
        )
        if not secret:
            raise HTTPException(
                status_code=422,
                detail={
                    "errors": [
                        f"webhook trigger requires a stored secret: run "
                        f"`d3bs tenant cred-set {principal.tenant_id} "
                        f"webhook.{doc.trigger.provider}.secret` first"
                    ]
                },
            )
    return doc, warnings


async def _schedule_json(request: Request, name: str) -> dict[str, Any] | None:
    """``schedule`` field for ``GET /api/workflows/{name}`` — None unless
    ``name`` has a synced ``schedule`` trigger binding."""
    sched = await _store(request).get_schedule(name)
    if sched is None:
        return None
    return {
        "cron": sched.cron,
        "timezone": sched.timezone,
        "next_fire_at": sched.next_fire_at.isoformat() if sched.next_fire_at else None,
        "last_fired_at": sched.last_fired_at.isoformat() if sched.last_fired_at else None,
        "last_run_id": sched.last_run_id,
    }


@router.put("/workflows/{name}")
async def put_workflow(
    request: Request, name: str, body: PutWorkflowRequest
) -> dict[str, Any]:
    if name in BUILTIN_WORKFLOWS:
        raise HTTPException(
            status_code=409,
            detail=f"{name!r} is a builtin — fork it under a new name",
        )
    doc, warnings = await _validate_for_store(request, name, body.yaml)
    principal = request.state.principal
    rev = await _store(request).put_workflow(
        name, body.yaml, layout=body.layout, created_by=principal.key_id, message=body.message
    )
    # PR 5.2: mode-agnostic (unlike webhook binding below, which is
    # serve-only raw SQL) — `_store(request)` is already the right
    # store for either mode (SQLite in web mode, tenant-scoped Postgres
    # in serve mode), and `sync_schedule`/`delete_schedule` are full
    # Protocol methods on both backends.
    await _sync_schedule(request, name, doc)
    if _serve_mode(request):
        await _sync_webhook_binding(request, name, doc)
    return {"name": name, "warnings": warnings, "rev": rev}


async def _sync_schedule(request: Request, name: str, doc: WorkflowDoc) -> None:
    """Keep the ``workflow_schedules`` projection consistent with the
    stored doc — sync when the trigger is ``schedule``, delete any
    stale binding otherwise (a doc edited away from ``schedule`` must
    not keep firing)."""
    store = _store(request)
    if doc.trigger.type == "schedule":
        assert doc.trigger.cron is not None  # schema.py guarantees this
        await store.sync_schedule(
            name, cron=doc.trigger.cron, timezone=doc.trigger.timezone,
            now=datetime.now(UTC),
        )
    else:
        await store.delete_schedule(name)


async def _sync_webhook_binding(request: Request, name: str, doc: WorkflowDoc) -> None:
    """Keep the webhook_bindings projection consistent with the stored doc."""
    principal = request.state.principal
    store = request.app.state.base_store
    if doc.trigger.type == "webhook":
        await store.sync_webhook_binding(
            principal.tenant_id,
            provider=doc.trigger.provider,
            workflow_name=name,
            events=doc.trigger.events,
        )
    else:
        await store.delete_webhook_binding(principal.tenant_id, name)


@router.delete("/workflows/{name}", status_code=204)
async def delete_workflow(request: Request, name: str) -> Response:
    if name in BUILTIN_WORKFLOWS:
        raise HTTPException(status_code=403, detail="builtins cannot be deleted")
    if not await _store(request).delete_workflow(name):
        raise HTTPException(status_code=404, detail=f"unknown workflow {name!r}")
    if _serve_mode(request):
        await request.app.state.base_store.delete_webhook_binding(
            request.state.principal.tenant_id, name
        )
    return Response(status_code=204)


@router.put("/workflows/{name}/layout", status_code=204)
async def put_layout(request: Request, name: str, body: PutLayoutRequest) -> Response:
    if not await _store(request).put_workflow_layout(name, body.layout):
        raise HTTPException(
            status_code=404, detail=f"no stored workflow {name!r} (builtin layouts are ephemeral)"
        )
    return Response(status_code=204)


@router.post("/workflows/validate")
async def validate_workflow(request: Request, body: ValidateRequest) -> dict[str, Any]:
    # `errors_structured` is additive (anchored entries for the editor);
    # `ok`/`errors`/`warnings`/`doc` keep their exact historical shape.
    try:
        doc, warnings = _validate_lenient(body.yaml, serve_mode=_serve_mode(request))
    except HTTPException as exc:
        detail = exc.detail if isinstance(exc.detail, dict) else {"errors": [str(exc.detail)]}
        return {
            "ok": False,
            "errors": detail.get("errors", []),
            "warnings": [],
            "errors_structured": [],
        }
    except WorkflowValidationError as exc:
        return {
            "ok": False,
            "errors": [str(exc)],
            "warnings": [],
            "errors_structured": exc.structured,
        }
    return {
        "ok": True,
        "errors": [],
        "warnings": warnings,
        "doc": _doc_json(doc),
        "errors_structured": [],
    }


# ---------------------------------------------------------------------------
#  Trigger + export
# ---------------------------------------------------------------------------


@router.post("/workflows/{name}/trigger", status_code=202)
async def trigger_workflow(
    request: Request, name: str, body: TriggerRequest | None = None
) -> TriggerResponse:
    doc = await _resolve_doc(request, name)
    inputs = body.inputs if body is not None else {}
    if _serve_mode(request):
        # A stored doc is already gated at PUT (`_validate_for_store`);
        # this also covers a BUILTIN workflow (never PUT, so never gated
        # there — e.g. `ticket_to_mr`, which needs a workspace) and, per
        # this PR's design, is the belt to `_validate_for_store`'s
        # braces if a doc was ever written before this gate existed.
        check_workspace_allowed(doc)
        from ..hosted.dispatch import create_leased_run

        # Admission control: a run that would drive on the PLATFORM
        # credential is refused while the tenant's monthly managed
        # quota is spent (BYO tenants short-circuit inside the check).
        billing = getattr(request.app.state, "billing", None)
        if billing is not None:
            detail = await billing.managed_admission_error(
                request.app.state.cred_store,
                str(request.state.principal.tenant_id),
            )
            if detail is not None:
                raise HTTPException(status_code=402, detail=detail)

        scoped = _store(request)
        try:
            # H11: created directly as 'parked', wake_at=now() in ONE
            # insert — immediately claimable by any worker's claim-due
            # loop, with no follow-up statement (the old start_run() +
            # make_claimable() pair) a crash between the two could land
            # inside, leaving a 'running'-with-no-lease row that no
            # claim path could ever pick back up.
            run_id = await create_leased_run(scoped, doc, inputs, start_parked=True)
        except WorkflowEngineError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return TriggerResponse(run_id=run_id)
    engine = request.app.state.runtime.engine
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
    wanted = set(formats.split(",")) if formats else set(DEFAULT_FORMATS)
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
