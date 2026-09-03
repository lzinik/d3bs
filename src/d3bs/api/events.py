"""Live run-event fan-out for the web API.

The engine emits structured events through ``log_event`` (core/log.py)
and persists none of them; nothing in the tree sets ``propagate=False``.
So the API captures events with a ``logging.Handler`` attached to the
``d3bs`` ancestor logger — zero engine changes, and ``stage.*`` events
from the stage runner come along for free.

``stage.*`` records carry no ``run_id``; ``current_run_id`` is set by
the API's drive wrapper (``spawn_run_task``) and rescues them, because
``asyncio.create_task`` copies the ambient context into node tasks.
Scheduler-initiated resumes are not wrapped, so their ``stage.*`` frames
may be dropped — cosmetic, since ``node.start``/``node.complete``
(which do carry ``run_id``) bracket everything.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Coroutine
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from ..core.log import _STDLIB_ATTRS, JSONFormatter

if TYPE_CHECKING:
    from fastapi import FastAPI

_log = logging.getLogger(__name__)

#: The logger whose subtree carries every engine/scheduler/stage event.
CAPTURE_LOGGER = "d3bs"

current_run_id: ContextVar[str | None] = ContextVar("d3bs_api_run_id", default=None)
#: Hosted drives also carry the tenant, for per-tenant scrubbing.
current_tenant_id: ContextVar[str | None] = ContextVar("d3bs_api_tenant_id", default=None)


class EventBus:
    """Per-run fan-out to bounded subscriber queues (drop-oldest on full)."""

    def __init__(self, *, maxsize: int = 256) -> None:
        self._maxsize = maxsize
        self._subs: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}

    def subscribe(self, run_id: str) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=self._maxsize)
        self._subs.setdefault(run_id, set()).add(queue)
        return queue

    def unsubscribe(self, run_id: str, queue: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._subs.get(run_id)
        if subs is not None:
            subs.discard(queue)
            if not subs:
                del self._subs[run_id]

    def publish(self, run_id: str, payload: dict[str, Any]) -> None:
        for queue in self._subs.get(run_id, ()):
            if queue.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)


class RunEventHandler(logging.Handler):
    """Route structured log events to the bus, keyed by run id.

    ``emit`` may run on any thread (store work happens in ``to_thread``),
    so hand-off goes through ``call_soon_threadsafe`` onto the loop the
    app runs in. A logging handler must never raise.
    """

    def __init__(
        self,
        bus: EventBus,
        loop: asyncio.AbstractEventLoop,
        redactor: Any | None = None,
        *,
        tenant_redactors: dict[str, Any] | None = None,
        publisher: Any | None = None,
    ) -> None:
        super().__init__()
        self._bus = bus
        self._loop = loop
        self._redactor = redactor
        #: Worker mode: per-tenant known-literal redactors, maintained by
        #: the worker as it builds runtimes; falls back to `redactor`.
        self._tenant_redactors = tenant_redactors
        #: Worker mode: NotifyPublisher fanning events across processes.
        self._publisher = publisher

    def emit(self, record: logging.LogRecord) -> None:
        try:
            event = getattr(record, "event", None)
            if not isinstance(event, str):
                return
            run_id = getattr(record, "run_id", None) or current_run_id.get()
            if not run_id:
                return
            payload: dict[str, Any] = {
                "ts": JSONFormatter._isotime(record.created),
                "level": record.levelname,
            }
            redactor = self._redactor
            if self._tenant_redactors is not None:
                tenant = current_tenant_id.get()
                if tenant is not None:
                    redactor = self._tenant_redactors.get(tenant, redactor)
            for key, val in record.__dict__.items():
                if key not in _STDLIB_ATTRS and not key.startswith("_"):
                    # Engine error strings can carry provider/HTTP text;
                    # scrub every string before it reaches a subscriber.
                    # A field can also be a nested dict/list (e.g. node
                    # `outputs`) — recurse into those too, not just the
                    # top-level value (M8).
                    if redactor is not None:
                        if isinstance(val, str):
                            val = redactor.scrub(val).text
                        elif isinstance(val, (dict, list)):
                            val, _ = redactor.scrub_payload(val)
                    payload[key] = val
            payload["run_id"] = str(run_id)
            self._loop.call_soon_threadsafe(self._bus.publish, str(run_id), payload)
            if self._publisher is not None:
                # Scrubbed already — safe to fan out across processes.
                self._loop.call_soon_threadsafe(self._publisher.enqueue, payload)
        except Exception:  # noqa: BLE001 — a handler must never raise
            pass


def install_handler(
    bus: EventBus,
    loop: asyncio.AbstractEventLoop,
    redactor: Any | None = None,
) -> RunEventHandler:
    """Attach the capture handler; ensure INFO events actually reach it.

    Without ``setup_logging`` (tests, embedded use) the root level is
    WARNING and INFO events die at the logger check — lower the ``d3bs``
    logger only when it would block INFO, never raise it (``-v`` debug
    stays intact).
    """
    logger = logging.getLogger(CAPTURE_LOGGER)
    if logger.getEffectiveLevel() > logging.INFO:
        logger.setLevel(logging.INFO)
    handler = RunEventHandler(bus, loop, redactor)
    logger.addHandler(handler)
    return handler


def remove_handler(handler: RunEventHandler) -> None:
    logging.getLogger(CAPTURE_LOGGER).removeHandler(handler)


def spawn_run_task(
    app: FastAPI, run_id: str, coro: Coroutine[Any, Any, Any]
) -> asyncio.Task[None]:
    """Drive a run in the background, registered for liveness + shutdown.

    Sets ``current_run_id`` inside the task so nested node/stage tasks
    inherit it (contextvar copy on ``create_task``).
    """

    async def _drive() -> None:
        token = current_run_id.set(run_id)
        try:
            await coro
        except Exception:
            _log.exception(
                "api.run_task_failed", extra={"event": "api.run_task_failed", "run_id": run_id}
            )
        finally:
            current_run_id.reset(token)
            app.state.run_tasks.pop(run_id, None)

    task = asyncio.create_task(_drive())
    app.state.run_tasks[run_id] = task
    return task
