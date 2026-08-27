"""Queue-event dispatch: the fuse between webhook ingress and the engine.

``dispatch_event`` takes one claimed ``webhook.trigger`` event, builds
the tenant's per-run runtime (audited credential resolves carry the
run id), maps the delivery payload into run inputs, creates the run,
and drives it. The caller (the PR5 worker loop; tests directly) acks
on success and nacks with backoff on failure — a structurally bad
event (unknown workflow, unmappable payload) is nacked toward the
dead-letter budget rather than crash-looping.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from ..core.log import log_event
from ..core.workflow.engine import start_run
from ..core.workflow.trigger_map import TriggerMapError, resolve_map
from ..core.workflow.work_queue import QueueEvent
from ..tenant_runtime import build_tenant_runtime
from .secrets import TenantCredentialStore
from .store import PostgresWorkflowStore

_log = logging.getLogger(__name__)


class DispatchError(Exception):
    """Event-level failure → nack (bounded by the attempts budget)."""


@dataclass
class DispatchResult:
    run_id: str
    status: str


async def dispatch_event(
    event: QueueEvent,
    *,
    base_store: PostgresWorkflowStore,
    cred_store: TenantCredentialStore,
    owner: str,
    on_run_started: Callable[[str, object], Awaitable[None]] | None = None,
) -> DispatchResult:
    """``on_run_started(run_id, runtime)`` fires after the run row exists
    and before the drive — the worker's hook for lease-stamping and
    heartbeat registration."""
    if event.kind != "webhook.trigger":
        raise DispatchError(f"unknown event kind {event.kind!r}")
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

    # Documents are validated at save time; ${secret:} refs are not
    # supported on the webhook path in v0 (they would re-open the
    # snapshot-embedding question per delivery) — load the YAML as-is.
    from ..core.workflow.schema import WorkflowValidationError, load_workflow_yaml_text

    try:
        doc = load_workflow_yaml_text(stored.yaml)
    except WorkflowValidationError as exc:
        raise DispatchError(f"stored document no longer valid: {exc}") from exc

    try:
        inputs = {**doc.trigger.defaults(), **resolve_map(doc.trigger.map, body)}
    except TriggerMapError as exc:
        raise DispatchError(str(exc)) from exc

    runtime = await build_tenant_runtime(
        event.tenant_id,
        base_store=base_store,
        cred_store=cred_store,
        accessor=f"worker:{owner}",
    )
    try:
        run_id = await start_run(runtime.store, doc, inputs)
        if getattr(runtime, "llm_managed", False):
            # Admission control: a managed run over quota parks until
            # the billing period resets (visible, durable, auto-wakes
            # via the claim-due loop) instead of driving now.
            from .billing import BillingService, quota_reason

            billing = BillingService(await base_store._pool())
            detail = await billing.quota_error_if_exhausted(event.tenant_id)
            if detail is not None:
                from datetime import UTC, datetime

                from .billing import next_reset

                now = datetime.now(UTC)
                await base_store.park_run(
                    run_id, wake_at=next_reset(now), reason=quota_reason(now)
                )
                log_event(
                    _log,
                    logging.INFO,
                    "dispatch.run_quota_parked",
                    run_id=run_id,
                    tenant_id=event.tenant_id,
                    workflow=workflow_name,
                )
                return DispatchResult(run_id=run_id, status="parked")
        if on_run_started is not None:
            await on_run_started(run_id, runtime)
        log_event(
            _log,
            logging.INFO,
            "dispatch.run_started",
            run_id=run_id,
            tenant_id=event.tenant_id,
            workflow=workflow_name,
            event_id=event.event_id,
        )
        handle = await runtime.engine.execute(run_id)
        return DispatchResult(run_id=run_id, status=handle.status)
    finally:
        await runtime.aclose()
