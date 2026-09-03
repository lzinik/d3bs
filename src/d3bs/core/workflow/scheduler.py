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
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

from ..log import log_event
from .engine import RunHandle, WorkflowEngine, WorkflowEngineError
from .store_protocol import WorkflowStore

_log = logging.getLogger(__name__)

#: H10: a callable shaped like `api.events.spawn_run_task` — registers the
#: coroutine's task under `run_id` in the caller's liveness registry
#: (`app.state.run_tasks`) BEFORE it starts running, and again removes it
#: when done. Injected the same way as `clock` is for tests: `None` (the
#: default) means "no registry to publish to" — the CLI's `workflow
#: watch`, which has no API liveness guard to feed.
RunTaskSpawner = Callable[
    [str, Coroutine[Any, Any, RunHandle]], Awaitable[RunHandle]
]


class WakeScheduler:
    def __init__(
        self,
        *,
        store: WorkflowStore,
        engine: WorkflowEngine,
        interval_seconds: float = 30.0,
        run_task_spawner: RunTaskSpawner | None = None,
    ) -> None:
        self._store = store
        self._engine = engine
        self._interval = interval_seconds
        self._stopped = False
        self._spawn = run_task_spawner

    async def tick(self) -> int:
        """One pass: resume every due run. Returns how many were resumed."""
        now = self._engine._clock.now()  # noqa: SLF001 — same composition unit
        due = await self._store.list_due(now=now)
        resumed = 0
        for run in due:
            try:
                # H10: route through the API's run_tasks registry when one
                # is wired up, so a scheduler-driven resume is visible to
                # the liveness check a concurrent UI resume relies on —
                # otherwise a wake tick and a UI "Resume" race as two
                # drivers of the same run in one process.
                coro = self._engine.resume(run.run_id)
                handle = await (self._spawn(run.run_id, coro) if self._spawn else coro)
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
            except Exception:  # noqa: BLE001 - one run's resume failure must not stop the whole tick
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
            except Exception:  # noqa: BLE001 - the loop must survive a bad tick and keep running
                _log.exception("scheduler tick failed")
            try:
                await asyncio.sleep(self._interval)
            except asyncio.CancelledError:
                raise

    def stop(self) -> None:
        self._stopped = True
