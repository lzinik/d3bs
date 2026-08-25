"""Workflow endpoints: catalog + trigger (CRUD lands in Phase 4C)."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request

from ..core.workflow.engine import WorkflowEngineError
from ..core.workflow.schema import WorkflowValidationError, load_workflow
from ..workflows import BUILTIN_WORKFLOWS
from .auth import require_token
from .events import spawn_run_task
from .models import TriggerRequest, TriggerResponse

router = APIRouter(dependencies=[Depends(require_token)])


@router.get("/workflows")
async def list_workflows() -> dict[str, list[dict[str, str]]]:
    return {
        "workflows": [
            {"name": name, "source": "builtin"} for name in sorted(BUILTIN_WORKFLOWS)
        ]
    }


@router.post("/workflows/{name}/trigger", status_code=202)
async def trigger_workflow(
    request: Request, name: str, body: TriggerRequest | None = None
) -> TriggerResponse:
    try:
        doc = load_workflow(name)
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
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
