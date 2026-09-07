"""Cross-process run-event fan-out over Postgres LISTEN/NOTIFY.

Workers publish scrubbed event payloads to the ``d3bs_run_events``
channel; each ``d3bs serve`` instance runs a ``NotifyRelay`` that
LISTENs and republishes into its local ``EventBus`` — an SSE client on
any serve instance sees any worker's events. NOTIFY payloads are capped
(~8KB hard limit): oversized events are slimmed to their identifying
fields with ``truncated: true``; the SSE snapshot-on-connect reconciles
anything a client misses.

M15: the LISTEN connection itself can drop and reconnect (network
blip, Postgres restart) — every NOTIFY sent while it was down is gone
for good; nothing redelivers it. A subscriber left waiting on a bare
``asyncio.Queue.get()`` through that gap would otherwise hang until the
SSE generator's own heartbeat re-check catches up (up to
``HEARTBEAT_SECONDS``). ``NotifyRelay`` shortens that: on every
reconnect (not the very first connect) it re-reads the current state of
every run with a live local subscriber and pushes a fresh snapshot,
same as a client reconnecting with ``Last-Event-ID`` would get.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from typing import Any

import asyncpg

from ..api.events import SNAPSHOT_EVENT, TERMINAL_RUN_STATUSES, build_snapshot
from .pg import close_connection

_log = logging.getLogger(__name__)

CHANNEL = "d3bs_run_events"
MAX_NOTIFY_BYTES = 7500
_SLIM_KEYS = ("ts", "level", "event", "run_id", "node", "status", "seq")


class NotifyPublisher:
    """Worker-side: a bounded queue drained into ``pg_notify``.

    ``enqueue`` is loop-thread-safe-callable (the log handler schedules
    it via ``call_soon_threadsafe``). A full queue drops the NEW event
    for anything but a terminal (``workflow.complete``) payload — the
    snapshot reconciles those. A terminal payload is never the one
    dropped (M15): room is made by evicting the oldest queued NON-
    terminal payload instead (this queue is shared across every run
    this worker drives, so a naive "evict whatever is oldest" could
    displace a DIFFERENT run's still-undelivered completion — any
    terminal payloads encountered while looking for room are held and
    put back rather than evicted). Losing a run's completion is exactly
    what leaves an SSE client heartbeating forever until the
    generator's own status re-check (or a relay reconnect snapshot)
    catches up.
    """

    def __init__(self, pool: asyncpg.Pool, *, maxsize: int = 512) -> None:
        self._pool = pool
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=maxsize)

    def enqueue(self, payload: dict[str, Any]) -> None:
        try:
            self._queue.put_nowait(payload)
            return
        except asyncio.QueueFull:
            pass
        if payload.get("event") != "workflow.complete":
            return  # drop the new event; the snapshot reconciles
        held: list[dict[str, Any]] = []
        while True:
            try:
                item = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if item.get("event") == "workflow.complete":
                held.append(item)  # never the one evicted; put back below
            else:
                break  # evicted a non-terminal payload — room made
        for item in held:
            with contextlib.suppress(asyncio.QueueFull):
                self._queue.put_nowait(item)
        with contextlib.suppress(asyncio.QueueFull):
            self._queue.put_nowait(payload)

    async def run(self) -> None:
        while True:
            payload = await self._queue.get()
            text = json.dumps(payload, default=str)
            if len(text.encode()) > MAX_NOTIFY_BYTES:
                slim: dict[str, Any] = {
                    k: payload[k] for k in _SLIM_KEYS if k in payload
                }
                slim["truncated"] = True
                text = json.dumps(slim, default=str)
            try:
                await self._pool.execute("SELECT pg_notify($1, $2)", CHANNEL, text)
            except Exception:  # never let event fan-out kill the worker
                _log.debug("pg_notify failed", exc_info=True)


class NotifyRelay:
    """Serve-side: LISTEN → local EventBus, reconnecting with backoff.

    ``store`` (optional, the unscoped base ``PostgresWorkflowStore``) is
    what lets a reconnect emit fresh snapshots (M15) — omitted (e.g. in
    a test that only cares about plain fan-out), reconnects just don't
    emit them, same as before this fix.
    """

    def __init__(self, dsn: str, bus: Any, *, store: Any | None = None) -> None:
        self._dsn = dsn
        self._bus = bus
        self._store = store
        self.connected = False
        self._ever_connected = False

    def _on_notify(self, conn: Any, pid: int, channel: str, payload: str) -> None:
        try:
            data = json.loads(payload)
            run_id = data.get("run_id")
            if isinstance(run_id, str):
                self._bus.publish(run_id, data)
        except Exception:
            _log.debug("bad notify payload", exc_info=True)

    async def _emit_reconnect_snapshots(self) -> None:
        """M15: push a fresh snapshot for every run with a live local
        subscriber — whatever NOTIFY traffic arrived while the LISTEN
        connection was down is unrecoverable, so this is the relay's
        own version of a client's ``Last-Event-ID`` replay. Best-effort:
        a lookup failure for one run must never stop the others or the
        relay loop itself.

        The snapshot is built UNREDACTED: the relay reads the base,
        unscoped store and has no request, so it cannot know which
        tenant's known literals apply. Scrubbing happens on the request
        path instead — ``api/runs.py`` ``stream_events`` re-scrubs every
        relayed snapshot with its own tenant-scoped redactor before
        yielding it (M8). Anything else that grows a taste for these
        payloads owes them the same treatment."""
        if self._store is None:
            return
        for run_id in self._bus.live_run_ids():
            try:
                run = await self._store.get_run(run_id)
                if run is None:
                    continue
                executions = await self._store.list_executions(run_id)
                live = await self._store.run_is_leased(run_id)
            except Exception:
                _log.debug("reconnect snapshot failed for %s", run_id, exc_info=True)
                continue
            snapshot = build_snapshot(run, executions, live=live, replay=True)
            self._bus.publish(
                run_id,
                {
                    "event": SNAPSHOT_EVENT,
                    "run_id": run_id,
                    "snapshot": snapshot,
                    "terminal": run.status in TERMINAL_RUN_STATUSES,
                },
            )

    async def run(self) -> None:
        backoff = 1.0
        while True:
            conn: asyncpg.Connection | None = None
            try:
                conn = await asyncpg.connect(self._dsn)
                await conn.add_listener(CHANNEL, self._on_notify)
                self.connected = True
                if self._ever_connected:
                    # A reconnect, not the very first connect at process
                    # start — subscribers may have missed NOTIFYs while
                    # this connection was down.
                    await self._emit_reconnect_snapshots()
                self._ever_connected = True
                backoff = 1.0
                while not conn.is_closed():
                    await asyncio.sleep(1.0)
                raise ConnectionError("listener connection closed")
            except asyncio.CancelledError:
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await close_connection(conn)
                raise
            except Exception:
                self.connected = False
                _log.warning("notify relay reconnecting in %.0fs", backoff)
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await close_connection(conn)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 15.0)
