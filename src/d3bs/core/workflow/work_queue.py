"""The hosted work-queue contract (typing only; vendor-clean).

Distinct from the legacy 3-method ``EventQueue`` (core/queue.py, the
daemon's in-process queue): this Protocol carries tenancy and the
at-least-once machinery a distributed backend needs — claim leases,
ack/nack with redelivery, dead-lettering. The Postgres implementation
lives in ``d3bs.hosted.queue``; an SQS adapter maps put→SendMessage,
claim→ReceiveMessage, ack→DeleteMessage, nack→ChangeMessageVisibility
(documented in docs/hosted.md, not built).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

EventKind = Literal["webhook.trigger"]


class QueueEvent(BaseModel):
    #: Assigned by the queue backend; None until enqueued.
    event_seq: int | None = None
    tenant_id: str
    #: Idempotency key, unique PER TENANT (the same provider delivery id
    #: arriving for two tenants processes once each).
    event_id: str
    kind: EventKind = "webhook.trigger"
    payload: dict[str, Any] = Field(default_factory=dict)
    attempts: int = 0
    #: Set by ``ack`` the moment the run it dispatched exists and is
    #: durable — BEFORE that run is driven (C3). A non-None value on a
    #: claimed/redelivered row means "a run was already created for
    #: this delivery; adopt it, do not create another" (see
    #: ``hosted.dispatch.dispatch_event``).
    run_id: str | None = None


@runtime_checkable
class WorkQueue(Protocol):
    async def put(self, event: QueueEvent) -> bool:
        """Enqueue; False = duplicate (tenant_id, event_id)."""
        ...

    async def claim(
        self, *, owner: str, limit: int, lease: timedelta
    ) -> list[QueueEvent]:
        """Claim up to ``limit`` ready events (redelivers expired claims)."""
        ...

    async def ack(self, event_seq: int, *, run_id: str | None = None) -> None:
        """Mark done; ``run_id`` (if given) is recorded in the SAME
        statement so redelivery (of an already-acked row that somehow
        comes back) can adopt the run instead of duplicating it."""
        ...

    async def nack(
        self, event_seq: int, *, retry_in: timedelta, error: str | None = None
    ) -> None:
        """Return an event for redelivery; dead-letters at max attempts.
        A no-op if the event is no longer ``claimed`` (e.g. already
        acked) — never reopens a done/dead row."""
        ...
