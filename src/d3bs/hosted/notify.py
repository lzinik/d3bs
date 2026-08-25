"""Cross-process run-event fan-out over Postgres LISTEN/NOTIFY.

Workers publish scrubbed event payloads to the ``d3bs_run_events``
channel; each ``d3bs serve`` instance runs a ``NotifyRelay`` that
LISTENs and republishes into its local ``EventBus`` — an SSE client on
any serve instance sees any worker's events. NOTIFY payloads are capped
(~8KB hard limit): oversized events are slimmed to their identifying
fields with ``truncated: true``; the SSE snapshot-on-connect reconciles
anything a client misses.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from typing import Any

import asyncpg

_log = logging.getLogger(__name__)

CHANNEL = "d3bs_run_events"
MAX_NOTIFY_BYTES = 7500
_SLIM_KEYS = ("ts", "level", "event", "run_id", "node", "status", "seq")


class NotifyPublisher:
    """Worker-side: a bounded queue drained into ``pg_notify``.

    ``enqueue`` is loop-thread-safe-callable (the log handler schedules
    it via ``call_soon_threadsafe``); a full queue drops oldest-first
    semantics are unnecessary here — drop the new event, the snapshot
    reconciles.
    """

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=512)

    def enqueue(self, payload: dict[str, Any]) -> None:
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
    """Serve-side: LISTEN → local EventBus, reconnecting with backoff."""

    def __init__(self, dsn: str, bus: Any) -> None:
        self._dsn = dsn
        self._bus = bus
        self.connected = False

    def _on_notify(self, conn: Any, pid: int, channel: str, payload: str) -> None:
        try:
            data = json.loads(payload)
            run_id = data.get("run_id")
            if isinstance(run_id, str):
                self._bus.publish(run_id, data)
        except Exception:
            _log.debug("bad notify payload", exc_info=True)

    async def run(self) -> None:
        backoff = 1.0
        while True:
            conn: asyncpg.Connection | None = None
            try:
                conn = await asyncpg.connect(self._dsn)
                await conn.add_listener(CHANNEL, self._on_notify)
                self.connected = True
                backoff = 1.0
                while not conn.is_closed():
                    await asyncio.sleep(1.0)
                raise ConnectionError("listener connection closed")
            except asyncio.CancelledError:
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await conn.close()
                raise
            except Exception:
                self.connected = False
                _log.warning("notify relay reconnecting in %.0fs", backoff)
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await conn.close()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 15.0)
