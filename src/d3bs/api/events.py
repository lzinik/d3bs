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

M15 (SSE ids + replay): every published event gets a per-run monotonic
``seq`` (``EventBus.publish`` stamps ``payload["seq"]``), which
``api/runs.py`` renders as the SSE frame's ``id: <run_id>:<seq>``. The
guarantee is honest, not global: a fresh ``EventBus`` (a restarted
``d3bs web``/``serve`` process, or — in hosted mode — a different
worker claiming a run after a lease loss) starts counting from zero
again with no memory of a previous process's numbering. ``seed_seq``
narrows that gap by bumping the floor to the run's durable
execution-seq high-water mark whenever a client (re)subscribes, so ids
keep moving forward across a restart even though they are not
guaranteed comparable to ids issued before it — see docs/web.md.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Coroutine
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from ..core.log import _STDLIB_ATTRS, JSONFormatter
from ..core.workflow.store_protocol import ExecRow, RunRow

if TYPE_CHECKING:
    from fastapi import FastAPI

_log = logging.getLogger(__name__)

#: The logger whose subtree carries every engine/scheduler/stage event.
CAPTURE_LOGGER = "d3bs"

current_run_id: ContextVar[str | None] = ContextVar("d3bs_api_run_id", default=None)
#: Hosted drives also carry the tenant, for per-tenant scrubbing.
current_tenant_id: ContextVar[str | None] = ContextVar("d3bs_api_tenant_id", default=None)

#: A run row's terminal statuses — duplicated (not imported) from
#: ``api/runs.py`` to avoid an import cycle; keep in sync with
#: ``runs.TERMINAL_STATUSES``. PR 2.3: 'cancelled' is terminal too — the
#: SSE stream must treat it as a `done` frame, not keep the connection
#: open waiting for a run that will never produce another event.
TERMINAL_RUN_STATUSES: tuple[str, ...] = ("done", "failed", "escalated", "cancelled")

#: Sentinel ``event`` value for a synthetic snapshot frame pushed
#: through the bus outside the normal engine-event flow — currently
#: only ``hosted.notify.NotifyRelay``'s reconnect snapshots (M15).
#: ``api/runs.py``'s ``stream_events`` renders it as an ``event:
#: snapshot`` SSE frame instead of ``event: log``.
SNAPSHOT_EVENT = "__snapshot__"


class EventBus:
    """Per-run fan-out to bounded subscriber queues.

    Bounded (drop-oldest on full): a full queue never blocks or drops
    the payload just published — the oldest queued frame is evicted to
    make room. This already protects a terminal (``workflow.complete``)
    frame from ever being the one dropped: the engine finalizes a run
    exactly once, so nothing publishes for that run afterward to evict
    it in turn (M15's actual drop-newest bug lives in
    ``hosted.notify.NotifyPublisher``, which has no such eviction).
    """

    def __init__(self, *, maxsize: int = 256) -> None:
        self._maxsize = maxsize
        self._subs: dict[str, set[asyncio.Queue[dict[str, Any]]]] = {}
        #: Per-run next-seq watermark (M15) — see the module docstring.
        self._seq: dict[str, int] = {}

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

    def live_run_ids(self) -> list[str]:
        """Run ids with at least one connected subscriber right now —
        what ``NotifyRelay`` needs to decide which runs to re-snapshot
        after a LISTEN reconnect (M15)."""
        return list(self._subs)

    def seed_seq(self, run_id: str, seed: int) -> None:
        """Bump this run's seq floor to at least ``seed``; never
        retreats an already-advanced counter."""
        if seed > self._seq.get(run_id, 0):
            self._seq[run_id] = seed

    def current_seq(self, run_id: str) -> int:
        """The most recently assigned (or seeded) seq for this run, or
        0 if none yet — for tagging a synthetic frame's ``id:`` without
        consuming a new number."""
        return self._seq.get(run_id, 0)

    def next_seq(self, run_id: str) -> int:
        n = self._seq.get(run_id, 0) + 1
        self._seq[run_id] = n
        return n

    def publish(self, run_id: str, payload: dict[str, Any]) -> None:
        """Fan out to every subscriber queue for ``run_id``.

        Stamps ``payload["seq"]`` (mutates in place) unless the caller
        already set one — hosted mode's ``RunEventHandler.emit`` calls
        ``bus.publish`` (its own local, subscriber-less bus, purely for
        this stamping) before handing the SAME dict to
        ``NotifyPublisher.enqueue``, so the worker's per-run counter
        rides along in the NOTIFY payload; the relay-side bus then sees
        an already-int ``seq`` and only bumps its watermark to match
        rather than assigning a second number.
        """
        seq = payload.get("seq")
        if isinstance(seq, int):
            self.seed_seq(run_id, seq)
        else:
            payload["seq"] = self.next_seq(run_id)
        for queue in self._subs.get(run_id, ()):
            if queue.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                queue.put_nowait(payload)


def build_snapshot(
    run: RunRow,
    executions: list[ExecRow],
    *,
    live: bool,
    redactor: Any | None = None,
    replay: bool = False,
) -> dict[str, Any]:
    """The ``snapshot`` SSE frame body: current run + execution state.

    Shared by the initial-connect / ``Last-Event-ID``-replay path
    (``api/runs.py`` ``stream_events``) and the hosted
    ``NotifyRelay``'s reconnect snapshots (M15) — one rendering, two
    callers. ``replay=True`` marks a snapshot emitted because the
    client is resuming (a ``Last-Event-ID`` reconnect) or because the
    server-side relay lost its LISTEN connection and is reconciling,
    rather than the very first snapshot on a fresh subscribe.
    """
    from .models import Execution, RunSummary

    return {
        "run": RunSummary.from_row(run, live=live).model_dump(mode="json"),
        "executions": [
            Execution.from_row(r, redactor=redactor).model_dump(mode="json")
            for r in executions
        ],
        "replay": replay,
    }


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
