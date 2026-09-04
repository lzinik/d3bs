"""Queue-event dispatch: the fuse between webhook ingress and the engine.

``dispatch_event`` takes one claimed ``webhook.trigger`` event, maps
the delivery payload into run inputs, creates the run ALREADY leased
to this worker, and — in the SAME call — records the run id on the
queue event and acks it. Only THEN does it build the tenant's per-run
runtime (now with a real run id to thread through: every audited
credential resolve, including the engine's H5 bind-time secret
resolver, carries it) and drive the run (``engine.resume`` on the
parked-at-start row it just created).

This ordering is the fix for C3: a queue claim is held only for the
brief "create + lease + ack" prelude, never for the drive, so a run
that outlives the queue lease (an agent node that runs longer than the
claim) can no longer be re-claimed and re-dispatched as a duplicate
run. It closes H11 too: the run row is never 'running' (or, here,
'parked'-and-about-to-run) without a lease for longer than one INSERT
— see ``PostgresWorkflowStore.create_run``.

On redelivery of an event that already carries a ``run_id`` (only
reachable if something reopened an already-acked row — ``nack`` itself
refuses to; see ``hosted.queue``), no new run is created: the existing
run is adopted — nudged back to claimable if it needs it, otherwise
left alone — and the event is re-acked. Per-tenant idempotency
(``UNIQUE (tenant_id, event_id)`` on ``queue_events``) is unaffected —
this is about redelivery of ONE already-queued event, not duplicate
insertion.

The caller (the worker loop; tests directly) still nacks a
``DispatchError`` (a structurally bad event: unknown workflow,
unmappable payload — raised before any run exists) toward the
dead-letter budget rather than crash-looping.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from ..api.workflows import first_workspace_node, workspace_allowed
from ..core.log import log_event
from ..core.workflow.engine import WorkflowEngineError
from ..core.workflow.schema import WorkflowDoc
from ..core.workflow.store_protocol import WorkflowStore
from ..core.workflow.trigger_map import TriggerMapError, resolve_map
from ..core.workflow.work_queue import QueueEvent, WorkQueue
from ..tenant_runtime import build_tenant_runtime
from .lease import DEFAULT_LEASE
from .secrets import TenantCredentialStore
from .store import PostgresWorkflowStore

_log = logging.getLogger(__name__)


class DispatchError(Exception):
    """Event-level failure → nack (bounded by the attempts budget)."""


@dataclass
class DispatchResult:
    run_id: str
    status: str


async def create_leased_run(
    store: WorkflowStore,
    doc: WorkflowDoc,
    trigger: dict[str, Any],
    *,
    created_at: datetime | None = None,
    start_parked: bool = False,
    lease_owner: str | None = None,
    lease_expires_at: datetime | None = None,
) -> str:
    """Like the engine's module-level ``start_run`` (same validation,
    same run_id/doc_json construction) but creates the row already in
    its final pre-drive state — parked and/or leased — in the SAME
    insert (``store.create_run``'s additive kwargs), instead of a
    follow-up statement a crash could land between (H11).

    Kept here rather than added to ``engine.start_run`` so this file
    stays the one place that owns the dispatch-time crash window;
    ``engine.py`` is untouched.
    """
    missing = [k for k in doc.trigger.required_inputs() if k not in trigger]
    if missing:
        raise WorkflowEngineError(
            f"missing required trigger inputs: {missing} (workflow {doc.workflow!r})"
        )
    payload = {**doc.trigger.defaults(), **trigger}
    run_id = uuid.uuid4().hex
    await store.create_run(
        run_id=run_id,
        workflow_name=doc.workflow,
        doc_json=doc.model_dump_json(by_alias=True),
        trigger=payload,
        created_at=created_at,
        start_parked=start_parked,
        lease_owner=lease_owner,
        lease_expires_at=lease_expires_at,
    )
    return run_id


async def _adopt_redelivered(
    base_store: PostgresWorkflowStore, tenant_id: str, run_id: str
) -> str:
    """A redelivered event already has a run — never create a second
    one. Nudge it back to claimable if it's parked or orphaned (H11);
    otherwise it's either being actively driven (valid lease) or
    already terminal — no-op either way."""
    scoped = base_store.scoped(tenant_id)
    run = await scoped.get_run(run_id)
    if run is None:
        log_event(
            _log, logging.WARNING, "dispatch.redelivery_unknown_run",
            run_id=run_id, tenant_id=tenant_id,
        )
        return "unknown"
    if run.status == "parked" or await base_store.is_orphaned_running(run_id):
        await base_store.request_resume(run_id, force=False)
        return "adopted"
    return run.status


async def dispatch_event(
    event: QueueEvent,
    *,
    base_store: PostgresWorkflowStore,
    cred_store: TenantCredentialStore,
    queue: WorkQueue,
    owner: str,
    lease: timedelta = DEFAULT_LEASE,
    on_run_started: Callable[[str, object], Awaitable[None]] | None = None,
    #: Phase 2.1: forwarded straight to `engine.resume()`'s own
    #: `on_acquired` — fires the instant the drive below acquires this
    #: run's owner_epoch, so the caller (the worker) can start
    #: heartbeat-renewing it without waiting for the whole drive.
    on_acquired: Callable[[int], None] | None = None,
) -> DispatchResult:
    """``on_run_started(run_id, runtime)`` fires after the run row is
    created, leased, and the event acked — the worker's hook for
    heartbeat/redactor registration before the drive starts."""
    if event.kind != "webhook.trigger":
        raise DispatchError(f"unknown event kind {event.kind!r}")

    if event.run_id is not None:
        assert event.event_seq is not None
        status = await _adopt_redelivered(base_store, event.tenant_id, event.run_id)
        await queue.ack(event.event_seq)
        log_event(
            _log, logging.INFO, "dispatch.redelivery_adopted",
            run_id=event.run_id, tenant_id=event.tenant_id, status=status,
        )
        return DispatchResult(run_id=event.run_id, status=status)

    workflow_name = event.payload.get("workflow_name")
    body = event.payload.get("body")
    if not isinstance(workflow_name, str) or not isinstance(body, dict):
        raise DispatchError("malformed webhook.trigger payload")

    scoped = base_store.scoped(event.tenant_id)
    stored = await scoped.get_workflow(workflow_name)
    if stored is None:
        raise DispatchError(
            f"tenant {event.tenant_id!r} has no stored workflow "
            f"{workflow_name!r} (binding stale?)"
        )

    # Documents are validated at save time; loaded as-is (no
    # substitution, ever — see core.workflow.schema.load_workflow_yaml_text
    # and H5): a stored ${secret:KEY} reference is resolved fresh, per
    # action leaf, at BIND time below (`runtime.engine.resume`), audited
    # against the run id created just below — never embedded in this
    # snapshot, so unlike the pre-H5 design there is no per-delivery
    # staleness question to re-open.
    from ..core.workflow.schema import WorkflowValidationError, load_workflow_yaml_text

    try:
        doc = load_workflow_yaml_text(stored.yaml)
    except WorkflowValidationError as exc:
        raise DispatchError(f"stored document no longer valid: {exc}") from exc

    try:
        inputs = {**doc.trigger.defaults(), **resolve_map(doc.trigger.map, body)}
    except TriggerMapError as exc:
        raise DispatchError(str(exc)) from exc

    # Create (leased, parked) BEFORE building the tenant runtime so the
    # run id exists in time to be threaded into it — the engine's H5
    # secret-resolver audits every resolve with this run's id.
    run_id = await create_leased_run(
        scoped,
        doc,
        inputs,
        start_parked=True,
        lease_owner=owner,
        lease_expires_at=datetime.now(UTC) + lease,
    )
    # Record run_id + ack NOW — before any driving. A slow node
    # (longer than the queue lease) can no longer cause this event
    # to be re-claimed and re-dispatched as a duplicate run (C3):
    # from here on the run is the durable unit, not the event.
    assert event.event_seq is not None
    await queue.ack(event.event_seq, run_id=run_id)
    log_event(
        _log, logging.INFO, "dispatch.run_started",
        run_id=run_id, tenant_id=event.tenant_id,
        workflow=workflow_name, event_id=event.event_id,
    )

    # PR 3.5 private-beta gate, defense in depth: `api/workflows.py`'s
    # PUT/trigger already reject a workspace-touching doc while the
    # operator flag is unset — but a webhook-triggered run reaches HERE
    # off a doc that was ACCEPTED earlier (possibly while the flag was
    # still set) and never passes back through that check. epoch=0: this
    # row was just INSERTed by create_leased_run above and has not been
    # through engine.resume()'s acquire yet.
    if not workspace_allowed() and (node := first_workspace_node(doc)) is not None:
        await base_store.set_run_status(
            run_id, "escalated", reason="hosted:workspace_disabled", epoch=0
        )
        log_event(
            _log, logging.WARNING, "dispatch.run_workspace_disabled",
            run_id=run_id, tenant_id=event.tenant_id, workflow=workflow_name,
            node_id=node.id,
        )
        return DispatchResult(run_id=run_id, status="escalated")

    runtime = await build_tenant_runtime(
        event.tenant_id,
        base_store=base_store,
        cred_store=cred_store,
        accessor=f"worker:{owner}",
        run_id=run_id,
    )
    try:
        if getattr(runtime, "llm_managed", False):
            # Admission control: a managed run over quota parks until
            # the billing period resets (visible, durable, auto-wakes
            # via the claim-due loop) instead of driving now.
            from .billing import BillingService, next_reset, quota_reason

            billing = BillingService(await base_store._pool())
            detail = await billing.quota_error_if_exhausted(event.tenant_id)
            if detail is not None:
                now = datetime.now(UTC)
                # epoch=0: this row was just INSERTed by create_leased_run
                # above (fresh run_id, invisible to anything else until
                # queue.ack just ran) and has not been through
                # engine.resume()'s acquire yet — 0 is its only possible
                # current owner_epoch.
                await base_store.park_run(
                    run_id, wake_at=next_reset(now), reason=quota_reason(now), epoch=0
                )
                log_event(
                    _log, logging.INFO, "dispatch.run_quota_parked",
                    run_id=run_id, tenant_id=event.tenant_id, workflow=workflow_name,
                )
                return DispatchResult(run_id=run_id, status="parked")

        if on_run_started is not None:
            await on_run_started(run_id, runtime)
        # The row was created parked-at-start (with our lease already
        # on it) — resume() picks that up via the same crash-window-zero
        # path a reaped/reclaimed run uses, i.e. exactly how the worker
        # drives every OTHER claimed run.
        handle = await runtime.engine.resume(run_id, on_acquired=on_acquired)
        return DispatchResult(run_id=run_id, status=handle.status)
    finally:
        await runtime.aclose()
