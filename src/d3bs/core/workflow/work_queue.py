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

    async def ack(self, event_seq: int) -> None: ...

    async def nack(
        self, event_seq: int, *, retry_in: timedelta, error: str | None = None
    ) -> None:
        """Return an event for redelivery; dead-letters at max attempts."""
        ...
