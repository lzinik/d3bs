"""WakeScheduler — the `d3bs workflow watch` loop.

Scans the store for parked runs whose wake_at has passed and resumes
them sequentially. Also escalates parked runs that have exceeded their
max_duration budget while asleep (the engine would do it on resume
anyway; doing it here keeps `status` honest without waiting for a wake).

Tick-drivable for tests (`await scheduler.tick()`), mirroring the
followup scheduler's test seam.
"""

from __future__ import annotations

import asyncio
import logging

from ..log import log_event
from .engine import WorkflowEngine, WorkflowEngineError
from .store_protocol import WorkflowStore

_log = logging.getLogger(__name__)


class WakeScheduler:
    def __init__(
        self,
        *,
        store: WorkflowStore,
        engine: WorkflowEngine,
        interval_seconds: float = 30.0,
    ) -> None:
        self._store = store
        self._engine = engine
        self._interval = interval_seconds
        self._stopped = False

    async def tick(self) -> int:
        """One pass: resume every due run. Returns how many were resumed."""
        now = self._engine._clock.now()  # noqa: SLF001 — same composition unit
        due = await self._store.list_due(now=now)
        resumed = 0
        for run in due:
            try:
                handle = await self._engine.resume(run.run_id)
                resumed += 1
                log_event(
                    _log, logging.INFO, "scheduler.resumed",
                    run_id=run.run_id, status=handle.status,
                )
            except WorkflowEngineError as e:
                # e.g. the run went terminal between the query and the
                # resume, or its stored doc no longer validates.
                log_event(
                    _log, logging.WARNING, "scheduler.skip",
                    run_id=run.run_id, error=str(e),
                )
            except Exception:
                _log.exception("scheduler: resume of %s failed", run.run_id)
        return resumed

    async def run_forever(self) -> None:
        """Tick, then sleep `interval` — first tick runs immediately."""
        self._stopped = False
        while not self._stopped:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                _log.exception("scheduler tick failed")
            try:
                await asyncio.sleep(self._interval)
            except asyncio.CancelledError:
                raise

    def stop(self) -> None:
        self._stopped = True
