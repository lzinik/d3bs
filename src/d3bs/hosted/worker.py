"""The hosted execution worker: ``d3bs worker``.

One tick = reap expired leases → claim queue events (webhook triggers)
→ claim due runs (timers + resume requests) → drive each in a bounded
task pool. A heartbeat task renews leases for everything in flight;
losing a lease (0-row renew) cancels the local driving task — the run
was reaped and another worker owns it now.

Events emitted while driving are scrubbed with the tenant's redactor
and fanned out over LISTEN/NOTIFY so any serve instance's SSE clients
see them.
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets as pysecrets
import socket
from datetime import timedelta
from typing import Any

from ..api.events import EventBus, RunEventHandler, current_run_id, current_tenant_id
from ..core.log import log_event
from ..core.secret_scrubber import SecretRedactor
from ..core.workflow.work_queue import QueueEvent
from ..tenant_runtime import build_tenant_runtime
from .dispatch import DispatchError, dispatch_event
from .lease import (
    DEFAULT_GRACE,
    DEFAULT_LEASE,
    ClaimedRun,
    claim_due_runs,
    heartbeat,
    mark_running,
    reap_expired,
    release_run,
)
from .notify import NotifyPublisher
from .queue import PostgresWorkQueue
from .secrets import PostgresCredentialStore
from .store import PostgresWorkflowStore

_log = logging.getLogger(__name__)

CAPTURE_LOGGER = "d3bs"


class HostedWorker:
    def __init__(
        self,
        dsn: str,
        *,
        concurrency: int = 4,
        tick_seconds: float = 5.0,
        lease: timedelta = DEFAULT_LEASE,
        heartbeat_seconds: float = 15.0,
        grace: timedelta = DEFAULT_GRACE,
    ) -> None:
        master = os.environ.get("D3BS_MASTER_KEY")
        if not master:
            raise RuntimeError("d3bs worker requires D3BS_MASTER_KEY")
        self._master = master
        self._store = PostgresWorkflowStore(dsn)
        self._concurrency = concurrency
        self._tick_seconds = tick_seconds
        self._lease = lease
        self._hb_seconds = heartbeat_seconds
        self._grace = grace
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{pysecrets.token_hex(2)}"
        self._active: dict[str, asyncio.Task[Any]] = {}
        self._tenant_redactors: dict[str, Any] = {}
        self._stopping = False
        self._cred_store: PostgresCredentialStore | None = None
        self._queue: PostgresWorkQueue | None = None
        self._pool: Any = None

    # -- lifecycle -----------------------------------------------------

    async def _setup(self) -> RunEventHandler:
        await self._store.init()
        self._pool = await self._store._pool()
        self._cred_store = PostgresCredentialStore(self._pool, self._master)
        self._queue = PostgresWorkQueue(self._pool)
        publisher = NotifyPublisher(self._pool)
        self._publisher_task = asyncio.create_task(publisher.run())
        bus = EventBus()  # local-only; SSE lives on serve via NOTIFY
        logger = logging.getLogger(CAPTURE_LOGGER)
        if logger.getEffectiveLevel() > logging.INFO:
            logger.setLevel(logging.INFO)
        handler = RunEventHandler(
            bus,
            asyncio.get_running_loop(),
            SecretRedactor([]),
            tenant_redactors=self._tenant_redactors,
            publisher=publisher,
        )
        logger.addHandler(handler)
        return handler

    def _register_redactor(self, tenant_id: str, runtime: Any) -> None:
        known = [
            secret
            for p in runtime.config.providers.values()
            if (secret := (p.auth.token or p.auth.password))
        ]
        if runtime.config.llm.api_key:
            known.append(runtime.config.llm.api_key)
        self._tenant_redactors[tenant_id] = SecretRedactor(known)

    # -- drives --------------------------------------------------------

    async def _drive_event(self, event: QueueEvent) -> None:
        assert self._cred_store is not None and self._queue is not None
        run_token = current_run_id.set(None)
        tenant_token = current_tenant_id.set(event.tenant_id)
        run_id_holder: list[str] = []

        async def on_run_started(run_id: str, runtime: Any) -> None:
            run_id_holder.append(run_id)
            current_run_id.set(run_id)
            self._register_redactor(event.tenant_id, runtime)
            await mark_running(self._pool, run_id, owner=self.owner, lease=self._lease)
            if getattr(runtime, "llm_managed", False):
                await self._store.mark_llm_managed(run_id)
            self._active[run_id] = asyncio.current_task()  # type: ignore[assignment]

        try:
            result = await dispatch_event(
                event,
                base_store=self._store,
                cred_store=self._cred_store,
                owner=self.owner,
                on_run_started=on_run_started,
            )
            assert event.event_seq is not None
            await self._queue.ack(event.event_seq)
            log_event(
                _log, logging.INFO, "worker.event_done",
                run_id=result.run_id, status=result.status, owner=self.owner,
            )
        except DispatchError as exc:
            assert event.event_seq is not None
            await self._queue.nack(
                event.event_seq, retry_in=timedelta(seconds=30), error=str(exc)
            )
            log_event(
                _log, logging.WARNING, "worker.event_nacked",
                event_id=event.event_id, error=str(exc), owner=self.owner,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.exception("worker.event_crashed")
            if event.event_seq is not None:
                await self._queue.nack(
                    event.event_seq, retry_in=timedelta(seconds=60), error="crash"
                )
        finally:
            for run_id in run_id_holder:
                self._active.pop(run_id, None)
                await release_run(self._pool, run_id, owner=self.owner)
            current_run_id.reset(run_token)
            current_tenant_id.reset(tenant_token)

    async def _drive_resume(self, claimed: ClaimedRun) -> None:
        assert self._cred_store is not None
        run_token = current_run_id.set(claimed.run_id)
        tenant_token = current_tenant_id.set(claimed.tenant_id)
        self._active[claimed.run_id] = asyncio.current_task()  # type: ignore[assignment]
        runtime = None
        try:
            runtime = await build_tenant_runtime(
                claimed.tenant_id,
                base_store=self._store,
                cred_store=self._cred_store,
                accessor=f"worker:{self.owner}",
                run_id=claimed.run_id,
            )
            self._register_redactor(claimed.tenant_id, runtime)
            if runtime.llm_managed:
                from .billing import QUOTA_REASON_PREFIX

                run = await self._store.get_run(claimed.run_id)
                if (
                    run is not None
                    and (run.status_reason or "").startswith(QUOTA_REASON_PREFIX)
                ):
                    # Quota-parked run waking at period reset: re-check;
                    # still over → re-park to the NEXT reset.
                    from datetime import UTC, datetime

                    from .billing import BillingService, next_reset, quota_reason

                    billing = BillingService(self._pool)
                    if await billing.quota_error_if_exhausted(claimed.tenant_id):
                        now = datetime.now(UTC)
                        await self._store.park_run(
                            claimed.run_id,
                            wake_at=next_reset(now),
                            reason=quota_reason(now),
                        )
                        log_event(
                            _log, logging.INFO, "worker.resume_quota_parked",
                            run_id=claimed.run_id, owner=self.owner,
                        )
                        return
                await self._store.mark_llm_managed(claimed.run_id)
            handle = await runtime.engine.resume(claimed.run_id, force=claimed.force)
            log_event(
                _log, logging.INFO, "worker.resume_done",
                run_id=claimed.run_id, status=handle.status, owner=self.owner,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.exception("worker.resume_crashed")
        finally:
            self._active.pop(claimed.run_id, None)
            await release_run(self._pool, claimed.run_id, owner=self.owner)
            if runtime is not None:
                await runtime.aclose()
            current_run_id.reset(run_token)
            current_tenant_id.reset(tenant_token)

    # -- loop ----------------------------------------------------------

    async def tick(self) -> dict[str, int]:
        """One pass (the test seam, mirroring WakeScheduler.tick)."""
        assert self._queue is not None
        reaped = await reap_expired(self._pool, grace=self._grace)
        free = max(0, self._concurrency - len(self._active))
        events: list[QueueEvent] = []
        runs: list[ClaimedRun] = []
        if free:
            events = await self._queue.claim(
                owner=self.owner, limit=free, lease=self._lease
            )
            for event in events:
                asyncio.create_task(self._drive_event(event))
            free -= len(events)
        if free:
            runs = await claim_due_runs(
                self._pool, owner=self.owner, limit=free, lease=self._lease
            )
            for claimed in runs:
                asyncio.create_task(self._drive_resume(claimed))
        return {"reaped": len(reaped), "events": len(events), "runs": len(runs)}

    async def _heartbeat_forever(self) -> None:
        while True:
            await asyncio.sleep(self._hb_seconds)
            in_flight = list(self._active.keys())
            if not in_flight:
                continue
            renewed = await heartbeat(
                self._pool, owner=self.owner, run_ids=in_flight, lease=self._lease
            )
            for run_id in set(in_flight) - renewed:
                task = self._active.pop(run_id, None)
                if task is not None:
                    log_event(
                        _log, logging.WARNING, "worker.lease_lost",
                        run_id=run_id, owner=self.owner,
                    )
                    task.cancel()

    async def run_forever(self) -> None:
        handler = await self._setup()
        hb_task = asyncio.create_task(self._heartbeat_forever())
        log_event(_log, logging.INFO, "worker.started", owner=self.owner)
        try:
            while not self._stopping:
                try:
                    await self.tick()
                except Exception:
                    _log.exception("worker.tick_failed")
                await asyncio.sleep(self._tick_seconds)
        finally:
            hb_task.cancel()
            self._publisher_task.cancel()
            drains = [t for t in self._active.values() if not t.done()]
            if drains:
                _log.info("draining %d active runs", len(drains))
                await asyncio.wait(drains, timeout=30)
            for task in drains:
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                hb_task, self._publisher_task, *drains, return_exceptions=True
            )
            logging.getLogger(CAPTURE_LOGGER).removeHandler(handler)
            await self._store.close()

    def stop(self) -> None:
        self._stopping = True
