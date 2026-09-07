"""Run endpoints: listing, detail, timeline, resume, and the SSE stream."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse

from ..core.workflow.store_protocol import RunRow, RunStatus, WorkflowStore
from .auth import require_token
from .events import SNAPSHOT_EVENT, EventBus, build_snapshot, spawn_run_task
from .models import Execution, InputRequest, InputResponse, ResumeRequest, RunDetail, RunSummary

router = APIRouter(dependencies=[Depends(require_token)])

# PR 2.3: 'cancelled' joins the terminal set by construction — this one
# tuple already gates the SSE stream's terminal frame, the resume
# endpoint's 409, and (via RunStatus below) query-param validation.
TERMINAL_STATUSES = ("done", "failed", "escalated", "cancelled")
HEARTBEAT_SECONDS = 15.0


def store_for(request: Request) -> WorkflowStore:
    """The request's store: web = the runtime's single-tenant store;
    serve = the base store scoped to the authenticated tenant (foreign
    run probes return None → the existing 404 paths become tenant
    authz with no endpoint changes)."""
    if request.app.state.mode == "serve":
        principal = request.state.principal
        return request.app.state.base_store.scoped(principal.tenant_id)
    return request.app.state.runtime.store


_store = store_for

#: M8 belt-and-braces: how long a tenant's read-path redactor stays
#: cached before `_redactor_for` re-resolves it from the credential
#: store — mirrors the principal cache TTL in api/auth.py.
_REDACTOR_CACHE_TTL_SECONDS = 30.0


async def _redactor_for(request: Request) -> Any:
    """The redactor to apply on the read path.

    Web mode: the process-global redactor (provider tokens + the LLM
    key + the web token — see api/app.py). Serve mode: a short-lived,
    tenant-scoped redactor built from the credential store. Write-time
    scrubbing in the worker (hosted/worker.py) is the primary defense
    for serve mode — this is the second line: it also catches rows
    written before that fix shipped, or by any path that bypassed the
    worker's scrub hook.
    """
    if request.app.state.mode != "serve":
        return request.app.state.redactor
    principal = request.state.principal
    cache: dict[str, tuple[Any, float]] = request.app.state.tenant_redactor_cache
    now = time.monotonic()
    hit = cache.get(principal.tenant_id)
    if hit is not None and hit[1] > now:
        return hit[0]
    from ..core.secret_scrubber import SecretRedactor

    literals = await request.app.state.cred_store.known_literals(
        principal.tenant_id, accessor="serve:read"
    )
    redactor = SecretRedactor(literals)
    cache[principal.tenant_id] = (redactor, now + _REDACTOR_CACHE_TTL_SECONDS)
    return redactor


def _is_live(request: Request, run_id: str) -> bool:
    if request.app.state.mode == "serve":
        # populated per request by the async variant below
        return bool(getattr(request.state, "_lease_live", {}).get(run_id, False))
    task = request.app.state.run_tasks.get(run_id)
    return task is not None and not task.done()


async def _load_liveness(request: Request, run_ids: list[str]) -> None:
    """Serve mode: liveness = an unexpired worker lease on the row."""
    if request.app.state.mode != "serve" or not run_ids:
        return
    live: dict[str, bool] = {}
    for run_id in run_ids:
        live[run_id] = await request.app.state.base_store.run_is_leased(run_id)
    request.state._lease_live = live


async def _get_run_or_404(request: Request, run_id: str) -> RunRow:
    run = await _store(request).get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"unknown run {run_id!r}")
    return run


@router.get("/runs")
async def list_runs(
    request: Request,
    status: RunStatus | None = None,
    workflow: str | None = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict[str, list[RunSummary]]:
    rows = await _store(request).list_runs(
        limit=limit, offset=offset, status=status, workflow=workflow
    )
    await _load_liveness(request, [r.run_id for r in rows if r.status == "running"])
    redactor = await _redactor_for(request)
    return {
        "runs": [
            RunSummary.from_row(r, live=_is_live(request, r.run_id), redactor=redactor)
            for r in rows
        ]
    }


@router.get("/runs/{run_id}")
async def get_run(request: Request, run_id: str) -> RunDetail:
    run = await _get_run_or_404(request, run_id)
    if run.status == "running":
        await _load_liveness(request, [run_id])
    store = _store(request)
    counts = await store.counts(run_id)
    waiting = await store.waiting_inputs(run_id) if run.status == "parked" else []
    redactor = await _redactor_for(request)
    return RunDetail.from_row_detail(
        run,
        live=_is_live(request, run_id),
        counts=counts,
        redactor=redactor,
        waiting=waiting,
    )


@router.get("/runs/{run_id}/executions")
async def list_executions(request: Request, run_id: str) -> dict[str, list[Execution]]:
    await _get_run_or_404(request, run_id)
    rows = await _store(request).list_executions(run_id)
    redactor = await _redactor_for(request)
    return {"executions": [Execution.from_row(r, redactor=redactor) for r in rows]}


@router.get("/runs/{run_id}/channels")
async def get_channels(request: Request, run_id: str) -> dict[str, dict[str, Execution]]:
    await _get_run_or_404(request, run_id)
    channels = await _store(request).channels(run_id)
    redactor = await _redactor_for(request)
    return {
        "channels": {
            node: Execution.from_row(r, redactor=redactor)
            for node, r in channels.items()
        }
    }


@router.post("/runs/{run_id}/resume", status_code=202)
async def resume_run(
    request: Request, run_id: str, body: ResumeRequest | None = None
) -> dict[str, str]:
    run = await _get_run_or_404(request, run_id)
    if run.status in TERMINAL_STATUSES:
        raise HTTPException(
            status_code=409, detail=f"run is terminal ({run.status}); cannot resume"
        )
    force = body.force if body is not None else False
    if request.app.state.mode == "serve":
        if await request.app.state.base_store.run_is_leased(run_id):
            raise HTTPException(
                status_code=409, detail="a worker is driving this run"
            )
        # M5: the trigger endpoint's admission gate applied only at
        # creation — a parked run (quota-parked or otherwise stalled)
        # could be nudged straight back onto the platform credential via
        # this endpoint with no re-check at all. Run the SAME gate
        # trigger uses, unconditionally, same as trigger does — NOT
        # gated on `run.llm_managed`: a run that hasn't driven yet (still
        # `llm_managed=False` on the row) but WOULD run managed this
        # time is exactly the gap a row-flag check would miss.
        # `managed_admission_error` already short-circuits BYO tenants
        # internally, so this is a no-op for them. Same 402 body as
        # trigger; `force` bypasses the "already being driven" 409 above
        # but never this — a spent quota isn't a race condition to force
        # past. The worker re-checks again independently on every drive
        # of an llm_managed run (hosted/worker.py), so a run admitted
        # here but exhausted by the time a worker actually claims it
        # still parks instead of driving.
        billing = getattr(request.app.state, "billing", None)
        if billing is not None:
            detail = await billing.managed_admission_error(
                request.app.state.cred_store,
                str(request.state.principal.tenant_id),
            )
            if detail is not None:
                raise HTTPException(status_code=402, detail=detail)
        await request.app.state.base_store.request_resume(run_id, force=force)
        return {"run_id": run_id, "status": "resume_requested"}
    if _is_live(request, run_id):
        raise HTTPException(status_code=409, detail="run is already being driven")
    engine = request.app.state.runtime.engine
    spawn_run_task(request.app, run_id, engine.resume(run_id, force=force))
    return {"run_id": run_id, "status": "resuming"}


@router.post("/runs/{run_id}/input", status_code=202)
async def submit_input(
    request: Request, run_id: str, body: InputRequest
) -> InputResponse:
    """Submit a decision to a waiting human/approval node (PR 5.1) and
    resume the run — the same web/serve split ``resume_run`` uses.

    404 unknown run; 409 terminal / not parked / no waiting human node
    / the gate was already decided (or decided by a racing request in
    the tiny window after the checks below); 422 an unknown decision
    for the node's own `choices`, an over-long `comment` (enforced by
    ``InputRequest.comment``'s own ``max_length``), or ``node_id``
    omitted while more than one node is waiting.
    """
    store = _store(request)
    run = await _get_run_or_404(request, run_id)
    if run.status in TERMINAL_STATUSES:
        raise HTTPException(
            status_code=409,
            detail=f"run is terminal ({run.status}); cannot submit input",
        )
    if run.status != "parked":
        raise HTTPException(
            status_code=409,
            detail=f"run is not parked ({run.status}); no waiting human node",
        )
    waiting = await store.waiting_inputs(run_id)
    if not waiting:
        raise HTTPException(
            status_code=409, detail="no human node is waiting for input"
        )
    if body.node_id is not None:
        match = next((w for w in waiting if w.node_id == body.node_id), None)
        if match is None:
            raise HTTPException(
                status_code=409,
                detail=f"node {body.node_id!r} is not waiting for input",
            )
    elif len(waiting) > 1:
        ids = sorted({w.node_id for w in waiting})
        raise HTTPException(
            status_code=422,
            detail=f"node_id is required: multiple nodes waiting {ids}",
        )
    else:
        match = waiting[0]
    choices = list(match.outputs.get("choices") or [])
    if choices and body.decision not in choices:
        raise HTTPException(
            status_code=422,
            detail=f"decision {body.decision!r} is not one of {choices}",
        )
    payload: dict[str, Any] = {
        "decision": body.decision,
        "submitted_by": request.state.principal.key_id,
        "submitted_at": datetime.now(UTC).isoformat(),
    }
    if body.comment is not None:
        payload["comment"] = body.comment
    updated = await store.submit_node_input(run_id, match.node_id, payload)
    if updated is None:
        # Raced to terminal/re-decided/un-parked between the checks
        # above and this call — same shape as `cancel_run`'s own
        # request_cancel race handling.
        raise HTTPException(
            status_code=409,
            detail="could not record the decision (run no longer parked, "
            "or the gate was already decided)",
        )
    node_id = match.node_id
    if request.app.state.mode == "serve":
        # M5: same admission gate `resume_run` applies — a parked run
        # nudged back onto the platform credential re-checks quota here,
        # not only at trigger time.
        billing = getattr(request.app.state, "billing", None)
        if billing is not None:
            detail = await billing.managed_admission_error(
                request.app.state.cred_store,
                str(request.state.principal.tenant_id),
            )
            if detail is not None:
                raise HTTPException(status_code=402, detail=detail)
        await request.app.state.base_store.request_resume(run_id, force=False)
        return InputResponse(run_id=run_id, node_id=node_id, status="resume_requested")
    if _is_live(request, run_id):
        raise HTTPException(status_code=409, detail="run is already being driven")
    engine = request.app.state.runtime.engine
    spawn_run_task(request.app, run_id, engine.resume(run_id))
    return InputResponse(run_id=run_id, node_id=node_id, status="resuming")


@router.post("/runs/{run_id}/cancel")
async def cancel_run(request: Request, run_id: str, response: Response) -> dict[str, str]:
    """Request cancellation (review §3 item 1). A terminal run 409s; a
    parked run is cancelled immediately (200); a running run only gets
    the durable flag set here (202) — its own driver (web mode: the
    task cancelled below; serve mode: the worker's heartbeat poll)
    finalizes it at the next cooperative checkpoint. See
    ``WorkflowStore.request_cancel`` for the atomic parked-vs-running
    split — a race between our read here and that call is safe."""
    run = await _get_run_or_404(request, run_id)
    if run.status in TERMINAL_STATUSES:
        raise HTTPException(
            status_code=409, detail=f"run is terminal ({run.status}); cannot cancel"
        )
    new_status = await _store(request).request_cancel(run_id, reason="cancelled:api")
    if new_status is None:
        # Raced to terminal between the check above and this call.
        raise HTTPException(status_code=409, detail="run is terminal; cannot cancel")
    if new_status == "cancelled":
        return {"run_id": run_id, "status": "cancelled"}
    # Still running: web mode drives it in-process via `run_tasks` —
    # cancel that task now so the engine notices immediately instead of
    # waiting on a poll that (in web mode) nothing runs. Serve mode has
    # no local task to cancel; the worker's heartbeat loop polls the
    # flag we just durably set on its own cadence.
    if request.app.state.mode != "serve":
        task = request.app.state.run_tasks.get(run_id)
        if task is not None and not task.done():
            task.cancel()
    response.status_code = 202
    return {"run_id": run_id, "status": "cancel_requested"}


# ---------------------------------------------------------------------------
#  SSE
# ---------------------------------------------------------------------------


def _frame(event: str, data: dict[str, Any], *, event_id: str | None = None) -> str:
    prefix = f"id: {event_id}\n" if event_id is not None else ""
    return f"{prefix}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


def _parse_last_event_id(header: str | None, run_id: str) -> int | None:
    """``<run_id>:<seq>`` → ``seq``. A missing/malformed header, or one
    naming a different run id (a stale ``EventSource`` reused across a
    client-side navigation), is treated as absent rather than raising —
    the caller just falls back to a plain fresh connect."""
    if not header:
        return None
    prefix = f"{run_id}:"
    if not header.startswith(prefix):
        return None
    try:
        return int(header[len(prefix):])
    except ValueError:
        return None


@router.get("/runs/{run_id}/events")
async def stream_events(request: Request, run_id: str) -> StreamingResponse:
    await _get_run_or_404(request, run_id)
    bus: EventBus = request.app.state.bus
    store = _store(request)
    # M15: a reconnecting client's `Last-Event-ID` — see docs/web.md for
    # the contract. Its value only decides the `replay` flag on the
    # snapshot below: subscribing BEFORE building the snapshot (next)
    # already guarantees the live loop only ever sees seqs newer than
    # anything the client could have already received.
    is_replay = _parse_last_event_id(request.headers.get("last-event-id"), run_id) is not None

    async def gen() -> AsyncIterator[str]:
        # Subscribe BEFORE the snapshot so nothing lands in the gap.
        queue = bus.subscribe(run_id)
        try:
            run = await store.get_run(run_id)
            executions = await store.list_executions(run_id)
            assert run is not None  # checked above; runs are never deleted
            redactor = await _redactor_for(request)
            # M15: bump the bus's per-run seq floor to the durable
            # execution high-water mark before tagging the snapshot's
            # id — keeps ids moving forward across a process restart
            # (see EventBus's docstring for the honest limits of this).
            bus.seed_seq(run_id, executions[-1].seq if executions else 0)
            snapshot = build_snapshot(
                run,
                executions,
                live=_is_live(request, run_id),
                redactor=redactor,
                replay=is_replay,
            )
            snap_id = f"{run_id}:{bus.current_seq(run_id)}"
            yield _frame("snapshot", snapshot, event_id=snap_id)
            if run.status in TERMINAL_STATUSES:
                yield _frame(
                    "done", {"run_id": run_id, "status": run.status}, event_id=snap_id
                )
                return
            while True:
                try:
                    payload = await asyncio.wait_for(queue.get(), HEARTBEAT_SECONDS)
                except TimeoutError:
                    # M15: never heartbeat forever — a terminal event can
                    # be lost (bus eviction, a dropped NOTIFY, a relay
                    # outage); cheaply re-check the run's durable status
                    # on every heartbeat and end the stream if it
                    # finished out-of-band.
                    current = await store.get_run(run_id)
                    if current is not None and current.status in TERMINAL_STATUSES:
                        yield _frame(
                            "done",
                            {"run_id": run_id, "status": current.status},
                            event_id=f"{run_id}:{bus.current_seq(run_id)}",
                        )
                        return
                    yield ": hb\n\n"
                    continue
                frame_id = f"{run_id}:{payload.get('seq', bus.current_seq(run_id))}"
                if payload.get("event") == SNAPSHOT_EVENT:
                    # M15: a synthetic reconnect snapshot from
                    # hosted.notify.NotifyRelay — render it the same way
                    # as the connect-time snapshot above.
                    #
                    # M8: the relay builds that snapshot off the base,
                    # unscoped store with no redactor of its own — it
                    # has no request and so no tenant — so scrub it
                    # here, on the request path, with the same
                    # tenant-scoped redactor the connect-time snapshot
                    # used. Without this a single /events stream ships a
                    # scrubbed first frame and then a raw reconnect
                    # frame. Re-resolved per snapshot frame rather than
                    # reusing `redactor` above: an SSE stream outlives
                    # the 30s redactor cache, so a credential stored
                    # mid-stream would otherwise never be picked up.
                    # `scrub_payload` returns a copy — the payload dict
                    # is shared with every other subscriber's queue and
                    # must not be mutated.
                    relayed = payload["snapshot"]
                    snap_redactor = await _redactor_for(request)
                    if snap_redactor is not None:
                        relayed, _ = snap_redactor.scrub_payload(relayed)
                    yield _frame("snapshot", relayed, event_id=frame_id)
                    if payload.get("terminal"):
                        status = relayed["run"]["status"]
                        yield _frame(
                            "done", {"run_id": run_id, "status": status}, event_id=frame_id
                        )
                        return
                    continue
                yield _frame("log", payload, event_id=frame_id)
                if payload.get("event") == "workflow.complete":
                    yield _frame(
                        "done",
                        {"run_id": run_id, "status": payload.get("status", "")},
                        event_id=frame_id,
                    )
                    return
        finally:
            bus.unsubscribe(run_id, queue)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={
            # no-transform: proxies (incl. the Next dev server) must not
            # gzip the stream — compression buffers small SSE frames.
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
        },
    )
