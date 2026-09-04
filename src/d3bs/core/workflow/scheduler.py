"""WakeScheduler — the `d3bs workflow watch` loop.

Scans the store for parked runs whose wake_at has passed and resumes
them sequentially. Also escalates parked runs that have exceeded their
max_duration budget while asleep (the engine would do it on resume
anyway; doing it here keeps `status` honest without waiting for a wake).

PR 5.2: after the resume pass, a SECOND pass claims due `schedule`
trigger bindings (`store.claim_due_schedules`) and starts a fresh run
for each — the self-hosted (`d3bs web` / `workflow watch`) half of the
cron trigger; hosted mode's equivalent is `HostedWorker.tick`
(`hosted/worker.py`). Misfire policy: however late a schedule is
claimed, it fires ONCE and reschedules from "now" (the claim already
did that, atomically, in the store) — a broken/deleted workflow or
malformed document just logs `scheduler.schedule_skip` and does not
stop the tick, exactly like the resume pass's `WorkflowEngineError`
handling above it.

Tick-drivable for tests (`await scheduler.tick()`), mirroring the
followup scheduler's test seam.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine
from datetime import datetime
from typing import Any

from .. import telemetry
from ..log import log_event
from .engine import RunHandle, WorkflowEngine, WorkflowEngineError
from .schema import WorkflowValidationError, load_workflow_yaml_text
from .store_protocol import WorkflowStore

_log = logging.getLogger(__name__)

#: Due schedules claimed per tick — generous relative to any realistic
#: number of distinct workflows a single self-hosted `d3bs web`/
#: `workflow watch` process manages; excess due schedules simply wait
#: for the next tick (their `next_fire_at` only advances once actually
#: claimed, so nothing is lost or double-fired).
_SCHEDULE_CLAIM_LIMIT = 50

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
        """One pass: resume every due run, then fire every due cron
        schedule. Returns how many runs were RESUMED — schedule fires
        start brand-new runs, a distinct count, logged/countered
        separately (`scheduler.schedule_fired` /
        `d3bs_schedule_fires_total`) rather than folded into this
        return value, to keep existing callers' "N resumed" contract
        unchanged."""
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
        await self._fire_due_schedules(now)
        return resumed

    async def _fire_due_schedules(self, now: datetime) -> None:
        due_schedules = await self._store.claim_due_schedules(
            now=now, limit=_SCHEDULE_CLAIM_LIMIT
        )
        for sched in due_schedules:
            try:
                stored = await self._store.get_workflow(sched.workflow_name)
                if stored is None:
                    log_event(
                        _log, logging.WARNING, "scheduler.schedule_skip",
                        workflow=sched.workflow_name, error="workflow no longer stored",
                    )
                    continue
                doc = load_workflow_yaml_text(stored.yaml)
                if doc.trigger.type != "schedule":
                    log_event(
                        _log, logging.WARNING, "scheduler.schedule_skip",
                        workflow=sched.workflow_name,
                        error="trigger is no longer type: schedule",
                    )
                    continue
                run_id = await self._engine.start_run(doc, doc.trigger.defaults())
                coro = self._engine.execute(run_id)
                handle = await (self._spawn(run_id, coro) if self._spawn else coro)
                await self._store.mark_schedule_run(sched.workflow_name, run_id)
                telemetry.counter("d3bs_schedule_fires_total").add(1)
                log_event(
                    _log, logging.INFO, "scheduler.schedule_fired",
                    workflow=sched.workflow_name, run_id=run_id, status=handle.status,
                )
            except (WorkflowValidationError, WorkflowEngineError) as e:
                log_event(
                    _log, logging.WARNING, "scheduler.schedule_skip",
                    workflow=sched.workflow_name, error=str(e),
                )
            except Exception:  # noqa: BLE001 - one schedule's misfire must not stop the whole tick
                _log.exception(
                    "scheduler: firing schedule %s failed", sched.workflow_name
                )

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
