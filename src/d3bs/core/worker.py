"""Worker pool that drains the event queue and dispatches to pipeline functions.

Each worker:
  1. Gets an event from the queue
  2. Acquires a per-ticket advisory lock (prevents two events for the same
     ticket/MR running in parallel)
  3. Routes to solve_ticket() or handle_comments() based on event_type
  4. On failure: logs the traceback, posts a "needs human" note, continues

The pool tracks running/completed/failed counts for the /status endpoint.
"""

from __future__ import annotations

import asyncio
import logging
import time
import traceback
from collections import defaultdict
from typing import TYPE_CHECKING

# Import at module level so they're patchable in tests.
# These are lazy-ish but present at module scope.
from ..orchestrator import handle_comments, solve_ticket  # noqa: E402
from .config import DevflowConfig
from .log import log_event
from .providers import RepoRef
from .queue import EventQueue
from .webhooks import PipelineEvent

if TYPE_CHECKING:
    from .session_store import SessionStore

_log = logging.getLogger(__name__)


class WorkerPool:
    """Manages N concurrent asyncio workers draining an EventQueue."""

    def __init__(
        self,
        queue: EventQueue,
        config: DevflowConfig,
        concurrency: int = 3,
        session_store: SessionStore | None = None,
    ) -> None:
        self._queue = queue
        self._config = config
        self._concurrency = concurrency
        self._session_store = session_store

        # Per-ticket advisory locks — prevents parallel runs on same ticket/MR
        self._ticket_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

        # Status counters for /status endpoint
        self.status_counts: dict[str, int] = {
            "running": 0,
            "completed": 0,
            "failed": 0,
        }

        self._tasks: list[asyncio.Task] = []
        self._stopped = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start N worker tasks."""
        self._stopped = False
        self._tasks = [
            asyncio.create_task(self._worker(i), name=f"d3bs-worker-{i}")
            for i in range(self._concurrency)
        ]
        _log.info("WorkerPool started with %d workers", self._concurrency)

    # ------------------------------------------------------------------
    # Health introspection (consumed by /health endpoint)
    # ------------------------------------------------------------------

    def live_workers(self) -> int:
        """Return the count of worker tasks that are still alive (not done).

        A worker that crashed or finished early would otherwise be invisible
        to a load balancer — it'd see uvicorn responding 200 on /health while
        the queue silently grew. ``live_workers() < concurrency`` is a
        signal that the pool is degraded.
        """
        return sum(1 for t in self._tasks if not t.done())

    @property
    def expected_workers(self) -> int:
        """Configured worker count — what ``live_workers()`` should equal."""
        return self._concurrency

    @property
    def stopped(self) -> bool:
        return self._stopped

    async def stop(self) -> None:
        """Graceful shutdown: drain queue (up to 30s), then cancel workers."""
        self._stopped = True
        _log.info("WorkerPool stopping — draining queue (up to 30s)...")

        # Give workers time to drain the queue
        if hasattr(self._queue, "join"):
            try:
                await asyncio.wait_for(self._queue.join(), timeout=30.0)
            except TimeoutError:
                _log.warning("Queue drain timed out after 30s; cancelling workers.")

        # Cancel all worker tasks
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        _log.info("WorkerPool stopped.")

    # ------------------------------------------------------------------
    # Worker loop
    # ------------------------------------------------------------------

    async def _worker(self, worker_id: int) -> None:
        """Main loop for a single worker."""
        _log.debug("Worker %d started", worker_id)
        while not self._stopped:
            try:
                event = await self._queue.get()
            except asyncio.CancelledError:
                _log.debug("Worker %d cancelled", worker_id)
                return

            try:
                await self._process_event(event)
            except asyncio.CancelledError:
                # Signal task_done so join() doesn't hang, then re-raise
                if hasattr(self._queue, "task_done"):
                    self._queue.task_done()
                raise
            finally:
                if hasattr(self._queue, "task_done"):
                    self._queue.task_done()

    async def _process_event(self, event: PipelineEvent) -> None:
        """Route an event to the appropriate pipeline function under an advisory lock."""
        lock_key = event.ticket_id or event.mr_id or event.event_id
        lock = self._ticket_locks[lock_key]

        async with lock:
            self.status_counts["running"] += 1
            _t0 = time.monotonic()
            try:
                await self._dispatch(event)
                self.status_counts["completed"] += 1
            except Exception:
                self.status_counts["failed"] += 1
                _log.error(
                    "Worker failed processing event %s (%s):\n%s",
                    event.event_id,
                    event.event_type,
                    traceback.format_exc(),
                )
                log_event(
                    _log, logging.ERROR, "worker.error",
                    event_type=event.event_type,
                    event_id=event.event_id,
                    ticket_id=event.ticket_id,
                    repo=event.repo_path,
                    duration_ms=int((time.monotonic() - _t0) * 1000),
                )
                await self._post_needs_human(event)
            finally:
                self.status_counts["running"] -= 1

    async def _dispatch(self, event: PipelineEvent) -> None:
        """Route to solve_ticket or handle_comments based on event_type."""
        # Use module-level references (imported above) so tests can patch them.
        repo = self._build_repo_ref(event)
        _t0 = time.monotonic()

        if event.event_type == "jira.ticket_triggered":
            if not event.ticket_id:
                raise ValueError(f"Event {event.event_id} has no ticket_id")
            log_event(
                _log, logging.INFO, "worker.dispatch",
                event_type=event.event_type, event_id=event.event_id,
                ticket_id=event.ticket_id, repo=event.repo_path,
            )
            solve_result = await solve_ticket(
                event.ticket_id,
                repo=repo,
                config=self._config,
            )
            log_event(
                _log, logging.INFO, "worker.complete",
                event_type=event.event_type, ticket_id=event.ticket_id,
                repo=event.repo_path, status=solve_result.status,
                duration_ms=int((time.monotonic() - _t0) * 1000),
            )
            if self._session_store and solve_result.status in ("merged-ready", "escalated", "failed"):
                await self._session_store.record_completion(event.ticket_id)

        elif event.event_type == "gitlab.note_added":
            if not event.mr_id:
                raise ValueError(f"Event {event.event_id} has no mr_id")
            log_event(
                _log, logging.INFO, "worker.dispatch",
                event_type=event.event_type, event_id=event.event_id,
                mr_id=event.mr_id, repo=event.repo_path,
            )
            comments_result = await handle_comments(
                event.mr_id,
                repo=repo,
                config=self._config,
            )
            log_event(
                _log, logging.INFO, "worker.complete",
                event_type=event.event_type, mr_id=event.mr_id,
                repo=event.repo_path, status=comments_result.status,
                duration_ms=int((time.monotonic() - _t0) * 1000),
            )

        else:
            _log.warning("Unknown event_type %r; skipping.", event.event_type)

    def _build_repo_ref(self, event: PipelineEvent) -> RepoRef:
        """Build a RepoRef from the event's repo_path and repo_host."""
        parts = event.repo_path.strip("/").split("/")
        if len(parts) < 2:
            # Fallback — use whatever we have
            namespace = parts[0] if parts else "unknown"
            name = "unknown"
        else:
            namespace = "/".join(parts[:-1])
            name = parts[-1]

        return RepoRef(
            host=event.repo_host or "gitlab.example.com",
            namespace=namespace,
            name=name,
        )

    async def _post_needs_human(self, event: PipelineEvent) -> None:
        """Best-effort: try to post a human-escalation note on the ticket/MR."""
        try:
            from ..orchestrator import _post_needs_human as _jira_needs_human

            # Only attempt if we have enough context for Jira
            if event.ticket_id:
                jira_cfg = self._config.providers.get("jira")
                if jira_cfg:
                    from .providers.jira import JiraClient
                    jira = JiraClient(jira_cfg)
                    try:
                        from .providers import Ticket
                        ticket = Ticket(id=event.ticket_id, title="", body="")
                        await _jira_needs_human(
                            jira,
                            ticket,
                            "Worker exception — see daemon logs for details.",
                        )
                    finally:
                        await jira.aclose()
        except Exception:
            _log.debug(
                "Failed to post needs-human note for event %s", event.event_id
            )
