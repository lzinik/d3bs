"""Run the followup tasks on intervals inside the daemon's event loop.

For each registered task, the scheduler maintains a long-running asyncio
task that:

  1. Sleeps ``task.interval_seconds``.
  2. Reads the active records from the store.
  3. For each record, calls ``task.check()`` to get a decision.
  4. Dispatches the decision (noop / remediate / escalate / terminate)
     under a per-MR advisory lock.
  5. Persists the updated record (last_polled_at, failure_streak,
     metadata, status) back to the store.

Per-MR advisory locks prevent two tasks from acting on the same MR
simultaneously — e.g. CIWatcher dispatching a "fix_ci" pipeline while
RebaseWatcher tries to "rebase" the same branch.

Remediation handlers are pluggable via the ``RemediationDispatcher``
protocol. The default dispatcher hands off to functions in
:mod:`d3bs.orchestrator` (``solve_ticket`` for ``fix_ci``,
``handle_comments`` for ``handle_comments``, a deterministic git rebase
for ``rebase``, etc.). Tests provide a no-op dispatcher.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Protocol

from ..log import log_event
from .store import FollowupRecord, FollowupStore
from .tasks import FollowupAction, FollowupTask

if TYPE_CHECKING:
    from ..config import DevflowConfig
    from ..providers.gitlab import GitLabClient

_log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
#  Remediation dispatcher
# ---------------------------------------------------------------------------


class RemediationDispatcher(Protocol):
    """How a ``remediate`` decision becomes an actual side-effect.

    The default production implementation hands off to
    :mod:`d3bs.orchestrator`. Tests inject a no-op or recorder.
    """

    async def dispatch(
        self,
        kind: str,
        record: FollowupRecord,
        action: FollowupAction,
    ) -> bool:
        """Execute the remediation. Return True on success, False on failure.

        Failure increments the record's ``failure_streak``.
        """
        ...


class NoopDispatcher:
    """Default for tests / dry-run mode — records calls but does nothing."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, FollowupAction]] = []

    async def dispatch(
        self,
        kind: str,
        record: FollowupRecord,
        action: FollowupAction,
    ) -> bool:
        self.calls.append((kind, record.mr_id, action))
        _log.info(
            "NoopDispatcher: would have dispatched %s for MR %s on %s",
            kind, record.mr_id, record.repo_path,
        )
        return True


# ---------------------------------------------------------------------------
#  Scheduler
# ---------------------------------------------------------------------------


class FollowupScheduler:
    """Runs N FollowupTasks on independent intervals.

    Lifecycle:
        scheduler = FollowupScheduler(store, tasks, config, gitlab, dispatcher)
        await scheduler.start()
        ...
        await scheduler.stop()
    """

    def __init__(
        self,
        *,
        store: FollowupStore,
        tasks: list[FollowupTask],
        config: DevflowConfig,
        gitlab: GitLabClient,
        dispatcher: RemediationDispatcher | None = None,
    ) -> None:
        self._store = store
        self._tasks = tasks
        self._config = config
        self._gitlab = gitlab
        self._dispatcher = dispatcher or NoopDispatcher()

        # Per-MR advisory lock so two tasks can't act simultaneously.
        self._mr_locks: dict[tuple[str, str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )

        self._task_handles: list[asyncio.Task] = []
        self._stopped = False

        # Counters for /status introspection.
        self.counts: dict[str, int] = defaultdict(int)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Spawn one asyncio task per registered FollowupTask."""
        if self._task_handles:
            raise RuntimeError("FollowupScheduler already started")
        await self._store.init()
        self._stopped = False
        for task in self._tasks:
            handle = asyncio.create_task(
                self._run_task_loop(task), name=f"followup-{task.name}"
            )
            self._task_handles.append(handle)
        _log.info(
            "FollowupScheduler started with %d task(s): %s",
            len(self._tasks),
            ", ".join(t.name for t in self._tasks),
        )

    async def stop(self) -> None:
        """Cancel all task loops, wait for them to finish."""
        self._stopped = True
        for h in self._task_handles:
            h.cancel()
        if self._task_handles:
            await asyncio.gather(*self._task_handles, return_exceptions=True)
        self._task_handles.clear()
        _log.info("FollowupScheduler stopped.")

    @property
    def stopped(self) -> bool:
        return self._stopped

    def live_loops(self) -> int:
        """Count of task loops still running. For /health degradation signaling."""
        return sum(1 for h in self._task_handles if not h.done())

    # ------------------------------------------------------------------
    # Per-task loop
    # ------------------------------------------------------------------

    async def _run_task_loop(self, task: FollowupTask) -> None:
        _log.debug("Followup task %s loop started", task.name)
        try:
            while not self._stopped:
                try:
                    await self._tick(task)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # Never let a bad iteration crash the loop. The next
                    # tick gives the world a chance to recover.
                    _log.exception(
                        "Followup task %s tick raised — continuing",
                        task.name,
                    )
                # Sleep first OR last? We sleep AFTER so the first tick
                # runs immediately on startup — useful when the daemon
                # restarts with already-stale records.
                try:
                    await asyncio.sleep(task.interval_seconds)
                except asyncio.CancelledError:
                    return
        except asyncio.CancelledError:
            _log.debug("Followup task %s loop cancelled", task.name)
            return

    async def _tick(self, task: FollowupTask) -> None:
        records = await self._store.list_active()
        for record in records:
            # Per-MR lock: serialise actions on the same MR across tasks.
            lock = self._mr_locks[record.primary_key]
            async with lock:
                # Re-fetch within the lock — another task may have changed
                # status since list_active().
                fresh = await self._store.get(
                    repo_host=record.repo_host,
                    repo_path=record.repo_path,
                    mr_id=record.mr_id,
                )
                if fresh is None or fresh.status != "watching":
                    continue
                await self._process_record(task, fresh)

    async def _process_record(
        self, task: FollowupTask, record: FollowupRecord
    ) -> None:
        action = await task.check(record, self._config, self._gitlab)
        log_event(
            _log,
            logging.INFO,
            "followup.check",
            task=task.name,
            mr_id=record.mr_id,
            repo=record.repo_path,
            decision=action.decision,
            reason=action.reason,
        )
        self.counts[f"{task.name}.{action.decision}"] += 1

        await self._dispatch_action(task, record, action)

    async def _dispatch_action(
        self,
        task: FollowupTask,
        record: FollowupRecord,
        action: FollowupAction,
    ) -> None:
        """Translate a FollowupAction into store mutations + side effects."""
        record.last_polled_at = datetime.now(timezone.utc)

        if action.decision == "noop":
            await self._store.update(record)
            return

        if action.decision == "terminate":
            terminal = action.metadata.get("terminal_status", "closed")
            record.status = terminal if terminal in ("merged", "closed") else "closed"
            log_event(
                _log,
                logging.INFO,
                "followup.terminate",
                task=task.name,
                mr_id=record.mr_id,
                repo=record.repo_path,
                terminal_status=record.status,
            )
            await self._store.update(record)
            return

        if action.decision == "escalate":
            record.status = "escalated"
            log_event(
                _log,
                logging.WARNING,
                "followup.escalate",
                task=task.name,
                mr_id=record.mr_id,
                repo=record.repo_path,
                reason=action.reason,
            )
            await self._store.update(record)
            return

        if action.decision == "remediate":
            kind = action.metadata.get("remediation", "unknown")
            log_event(
                _log,
                logging.INFO,
                "followup.remediate",
                task=task.name,
                mr_id=record.mr_id,
                repo=record.repo_path,
                kind=kind,
                reason=action.reason,
            )
            try:
                ok = await self._dispatcher.dispatch(kind, record, action)
            except Exception:  # noqa: BLE001 — dispatcher errors must not crash the loop
                _log.exception(
                    "Remediation dispatcher raised for MR %s task %s",
                    record.mr_id, task.name,
                )
                ok = False

            if ok:
                # Reset failure streak on a successful remediation.
                record.failure_streak = 0
            else:
                record.failure_streak += 1
                if record.failure_streak >= task.max_failures_before_escalate:
                    record.status = "escalated"
                    log_event(
                        _log,
                        logging.WARNING,
                        "followup.escalate",
                        task=task.name,
                        mr_id=record.mr_id,
                        repo=record.repo_path,
                        reason="max_failures_exceeded",
                        failure_streak=record.failure_streak,
                    )
            await self._store.update(record)
            return

        # Unknown decision — log and noop.
        _log.warning(
            "Unknown followup decision %r from task %s on MR %s",
            action.decision, task.name, record.mr_id,
        )
        await self._store.update(record)


__all__ = ["FollowupScheduler", "NoopDispatcher", "RemediationDispatcher"]
