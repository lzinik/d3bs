"""The hosted execution worker: ``d3bs worker``.

One tick = reap expired leases → claim queue events (webhook triggers)
→ claim due runs (timers + resume requests) → drive each in a bounded
task pool. A heartbeat task renews leases for everything in flight;
losing a lease (0-row renew) cancels the local driving task — the run
was reaped and another worker owns it now. The same heartbeat also
polls ``cancel_requested`` (PR 2.3) for every run it still holds after
renewal and cancels those drives too — the engine's own
``CancelledError`` handler re-reads the flag to tell a genuine cancel
request apart from an ordinary lease loss and writes the terminal
``cancelled`` status itself.

``dispatch_event`` (see ``hosted.dispatch``) creates + leases + acks a
webhook-triggered run BEFORE driving it, so nothing here ever drives
while holding an unrenewed queue claim (C3) — the claim is done in a
few statements; the run's own lease (renewed by the heartbeat below,
same as any resumed run) owns the drive from then on.

The heartbeat is fail-stop (H9): a DB error renewing leases no longer
silently kills the heartbeat task while this worker keeps driving with
leases nobody is renewing. After a few consecutive failures every
active drive is cancelled (the same path as an ordinary lease loss) and
``run_forever`` exits with an exception — a process supervisor restarts
a clean worker rather than one that has quietly stopped protecting its
runs.

Events emitted while driving are scrubbed with the tenant's redactor
and fanned out over LISTEN/NOTIFY so any serve instance's SSE clients
see them.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import secrets as pysecrets
import socket
from datetime import UTC, datetime, timedelta
from typing import Any

from ..api.events import EventBus, RunEventHandler, current_run_id, current_tenant_id
from ..api.workflows import first_workspace_node, workspace_allowed
from ..core import telemetry
from ..core.config import resolve_master_keys, resolve_tenant_max_concurrent_runs
from ..core.log import log_event, register_known_secrets
from ..core.secret_scrubber import SecretRedactor
from ..core.workflow.schema import WorkflowDoc, WorkflowValidationError, load_workflow_yaml_text
from ..core.workflow.store_protocol import ScheduleRow
from ..core.workflow.work_queue import QueueEvent
from ..tenant_runtime import build_tenant_runtime
from .billing import BillingService
from .dispatch import DispatchError, create_leased_run, dispatch_event
from .lease import (
    DEFAULT_GRACE,
    DEFAULT_LEASE,
    ClaimedRun,
    claim_due_runs,
    count_tenant_cap_deferrals,
    heartbeat,
    poll_cancel_requested,
    reap_expired,
    release_run,
)
from .notify import NotifyPublisher
from .queue import PostgresWorkQueue
from .secrets import PostgresCredentialStore
from .store import PostgresWorkflowStore

_log = logging.getLogger(__name__)

CAPTURE_LOGGER = "d3bs"

#: H9: consecutive heartbeat-renewal failures before fail-stop.
DEFAULT_HEARTBEAT_MAX_FAILURES = 3


def _scrub_store_writes(store: Any, redactor: SecretRedactor) -> None:
    """M8 write-time scrub hook: wrap the node-execution / run-status /
    journal writes on `store` so outputs, errors, journal results, and
    status reasons are redacted with `redactor` BEFORE they reach
    Postgres — the serve read path is then safe even if a given reader
    applies no redactor of its own.

    `tenant_runtime.build_tenant_runtime` hands the SAME scoped-store
    object to both `TenantRuntime.store` and the `WorkflowEngine` built
    alongside it, so monkeypatching the three writes on that one
    instance covers everything the engine persists — without touching
    `store.py`/`engine.py`, which other Phase-1 PRs own.
    """
    original_complete = store.complete_execution
    original_set_status = store.set_run_status
    original_journal = store.journal_complete

    async def complete_execution(
        run_id: str,
        seq: int,
        *,
        status: str,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        token_usage: dict[str, Any] | None = None,
        fires: Any = None,
        epoch: int,
    ) -> None:
        if outputs is not None:
            outputs, _ = redactor.scrub_payload(outputs)
        if error is not None:
            error = redactor.scrub(error).text
        await original_complete(
            run_id,
            seq,
            status=status,
            outputs=outputs,
            error=error,
            token_usage=token_usage,
            fires=fires,
            epoch=epoch,
        )

    async def set_run_status(
        run_id: str, status: str, *, reason: str | None = None, epoch: int
    ) -> None:
        if reason is not None:
            reason = redactor.scrub(reason).text
        await original_set_status(run_id, status, reason=reason, epoch=epoch)

    async def journal_complete(
        *,
        run_id: str,
        idem_key: str,
        status: str,
        result: dict[str, Any] | None = None,
        epoch: int,
    ) -> None:
        if result is not None:
            result, _ = redactor.scrub_payload(result)
        await original_journal(
            run_id=run_id, idem_key=idem_key, status=status, result=result, epoch=epoch
        )

    store.complete_execution = complete_execution
    store.set_run_status = set_run_status
    store.journal_complete = journal_complete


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
        heartbeat_max_failures: int = DEFAULT_HEARTBEAT_MAX_FAILURES,
    ) -> None:
        master = resolve_master_keys()
        if not master:
            raise RuntimeError("d3bs worker requires D3BS_MASTER_KEYS (or D3BS_MASTER_KEY)")
        self._master = master
        self._store = PostgresWorkflowStore(dsn)
        self._concurrency = concurrency
        self._tick_seconds = tick_seconds
        self._lease = lease
        self._hb_seconds = heartbeat_seconds
        self._grace = grace
        self._hb_max_failures = heartbeat_max_failures
        self.owner = f"{socket.gethostname()}:{os.getpid()}:{pysecrets.token_hex(2)}"
        self._active: dict[str, asyncio.Task[Any]] = {}
        # Phase 2.1: the owner_epoch this worker's engine acquired for
        # each in-flight run — populated by the `on_acquired` callback
        # threaded into `engine.resume()` (see `_drive_resume`/
        # `_drive_event`) the moment the acquire succeeds, i.e. before
        # any node runs. The heartbeat only renews a lease whose row
        # STILL carries this exact epoch (see `lease.heartbeat`'s
        # docstring) — a run reaped and reclaimed by another worker
        # shows up here as an epoch mismatch, not just a missing row.
        self._active_epochs: dict[str, int] = {}
        self._tenant_redactors: dict[str, Any] = {}
        self._stopping = False
        self._healthy = True
        self._cred_store: PostgresCredentialStore | None = None
        self._queue: PostgresWorkQueue | None = None
        self._pool: Any = None

    @property
    def healthy(self) -> bool:
        """False once the heartbeat has fail-stopped (H9)."""
        return self._healthy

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

    def _register_redactor(
        self, tenant_id: str, runtime: Any, *, extra: list[str] | None = None
    ) -> None:
        """Build this run's known-literal redactor and install the
        write-time scrub hook (M8) on the runtime's store before it
        drives — so node executions/errors, journal results, and run
        status_reason are scrubbed BEFORE they reach Postgres, and the
        serve read path is safe regardless of its own redactor.

        ``extra`` is every credential value `PostgresCredentialStore`
        actually resolved while building this runtime (see the
        `watch`/`unwatch` calls around `build_tenant_runtime` in
        `_drive_event`/`_drive_resume`) — this catches embeddings keys
        and anything else resolved beyond the providers/LLM config
        walked below, with no need to keep this list in sync by hand.
        """
        known = [
            secret
            for p in runtime.config.providers.values()
            if (secret := (p.auth.token or p.auth.password))
        ]
        if runtime.config.llm.api_key:
            known.append(runtime.config.llm.api_key)
        if extra:
            known.extend(extra)
        redactor = SecretRedactor(known)
        self._tenant_redactors[tenant_id] = redactor
        _scrub_store_writes(runtime.store, redactor)
        # M8: this tenant's secrets are also fair game for a raw
        # `logger.exception`/`_log.warning` call anywhere in the drive —
        # feed them to the process-wide logging scrubber too.
        register_known_secrets(known)

    def _cancel_active(self, run_id: str, *, reason: str) -> None:
        task = self._active.pop(run_id, None)
        self._active_epochs.pop(run_id, None)
        if task is not None and not task.done():
            log_event(
                _log, logging.WARNING, "worker.lease_lost",
                run_id=run_id, owner=self.owner, reason=reason,
            )
            task.cancel()

    def _cancel_all_active(self, *, reason: str) -> None:
        for run_id in list(self._active):
            self._cancel_active(run_id, reason=reason)

    # -- drives --------------------------------------------------------

    async def _drive_event(self, event: QueueEvent) -> None:
        assert self._cred_store is not None and self._queue is not None
        run_token = current_run_id.set(None)
        tenant_token = current_tenant_id.set(event.tenant_id)
        run_id_holder: list[str] = []
        # M8: every credential `dispatch_event`'s `build_tenant_runtime`
        # resolves for this tenant (LLM, git providers, embeddings, ...)
        # lands here, so `_register_redactor` below can seed the run's
        # redactor from what was ACTUALLY used, not just the config
        # fields this file already knows to walk.
        resolved: list[str] = []
        self._cred_store.watch(event.tenant_id, resolved.append)

        async def on_run_started(run_id: str, runtime: Any) -> None:
            # dispatch_event already created this run leased-and-acked
            # in one insert (H11/C3) — nothing left to stamp here.
            # owner_epoch is still 0 (this row was just INSERTed and
            # has not been through `acquire_run` yet — that happens
            # inside dispatch_event's own `engine.resume()` call, right
            # after this callback returns; see `on_acquired` below).
            run_id_holder.append(run_id)
            current_run_id.set(run_id)
            self._register_redactor(event.tenant_id, runtime, extra=resolved)
            if getattr(runtime, "llm_managed", False):
                await self._store.mark_llm_managed(run_id, epoch=0)
            self._active[run_id] = asyncio.current_task()  # type: ignore[assignment]

        def on_acquired(epoch: int) -> None:
            # Phase 2.1: fires once `engine.resume()` (inside
            # dispatch_event, below) acquires this run — capture the
            # epoch the heartbeat must renew against. `run_id_holder`
            # already has the run id by this point (on_run_started ran
            # first).
            if run_id_holder:
                self._active_epochs[run_id_holder[-1]] = epoch

        try:
            result = await dispatch_event(
                event,
                base_store=self._store,
                cred_store=self._cred_store,
                queue=self._queue,
                owner=self.owner,
                lease=self._lease,
                on_run_started=on_run_started,
                on_acquired=on_acquired,
            )
            log_event(
                _log, logging.INFO, "worker.event_done",
                run_id=result.run_id, status=result.status, owner=self.owner,
            )
        except DispatchError as exc:
            # Nothing was ever created/acked for this event (DispatchError
            # is raised before any run exists) — nack toward the DLQ.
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
            # dispatch_event acks (or adopts-and-acks) the event before
            # any drive starts, so by the time an exception surfaces
            # here the queue side is very likely already durable; nack
            # is still safe to attempt — it is a no-op unless the event
            # is still 'claimed' (hosted.queue.PostgresWorkQueue.nack),
            # so it can never reopen an already-acked/dead row. A run
            # that crashed mid-drive keeps its own lease and is
            # recovered via the normal claim_due_runs/reaper path, not
            # via queue redelivery.
            if event.event_seq is not None:
                await self._queue.nack(
                    event.event_seq, retry_in=timedelta(seconds=60), error="crash"
                )
        finally:
            self._cred_store.unwatch(event.tenant_id)
            for run_id in run_id_holder:
                self._active.pop(run_id, None)
                self._active_epochs.pop(run_id, None)
                await release_run(self._pool, run_id, owner=self.owner)
            current_run_id.reset(run_token)
            current_tenant_id.reset(tenant_token)

    async def _drive_resume(self, claimed: ClaimedRun) -> None:
        assert self._cred_store is not None
        run_token = current_run_id.set(claimed.run_id)
        tenant_token = current_tenant_id.set(claimed.tenant_id)
        self._active[claimed.run_id] = asyncio.current_task()  # type: ignore[assignment]
        runtime = None
        # M8: see `_drive_event` — capture every credential value this
        # resume actually resolves, for the run's write-time redactor.
        resolved: list[str] = []
        self._cred_store.watch(claimed.tenant_id, resolved.append)

        def on_acquired(epoch: int) -> None:
            # Phase 2.1: fires the instant `engine.resume()` (below)
            # acquires this run — the heartbeat renews leases only
            # against this exact epoch (see `lease.heartbeat`).
            self._active_epochs[claimed.run_id] = epoch

        try:
            # PR 3.5 private-beta gate, defense in depth: a resume can
            # reach a workspace-touching doc that was accepted (PUT'd, or
            # dispatched from a webhook) while the operator flag was set,
            # then parked (a timer node, a plain resume request) and
            # resumed after the flag was turned back off. `_drive_event`
            # (fresh runs) checks the same way; see `hosted/dispatch.py`.
            current = await self._store.get_run(claimed.run_id)
            if current is not None and not workspace_allowed():
                node = first_workspace_node(
                    WorkflowDoc.model_validate(json.loads(current.doc_json))
                )
                if node is not None:
                    await self._store.set_run_status(
                        claimed.run_id, "escalated",
                        reason="hosted:workspace_disabled", epoch=current.owner_epoch,
                    )
                    log_event(
                        _log, logging.WARNING, "worker.resume_workspace_disabled",
                        run_id=claimed.run_id, owner=self.owner, node_id=node.id,
                    )
                    return
            runtime = await build_tenant_runtime(
                claimed.tenant_id,
                base_store=self._store,
                cred_store=self._cred_store,
                accessor=f"worker:{self.owner}",
                run_id=claimed.run_id,
            )
            self._register_redactor(claimed.tenant_id, runtime, extra=resolved)
            if runtime.llm_managed:
                # M5: re-check admission on EVERY drive of an llm_managed
                # run, not just ones already parked for quota — a run
                # parked for any other reason (a timer node, a plain
                # resume request) used to skip straight back onto the
                # platform credential with no quota check at all. This
                # mirrors the trigger/resume-endpoint admission gate and
                # is independent of it (the endpoint check can pass and
                # quota can still be exhausted by the time a worker
                # actually claims the run).
                from datetime import UTC, datetime

                from .billing import BillingService, next_reset, quota_reason

                billing = BillingService(self._pool)
                # These two writes happen BEFORE `engine.resume()` (below)
                # ever acquires this run, so there is no `rs.epoch` to
                # fence with yet — fetch the row's CURRENT owner_epoch
                # fresh instead. Nothing else legitimately bumps it
                # between claim_due_runs (which only stamps the DB
                # lease, not owner_epoch) and this worker's own resume.
                current = await self._store.get_run(claimed.run_id)
                current_epoch = current.owner_epoch if current is not None else 0
                if await billing.quota_error_if_exhausted(claimed.tenant_id):
                    now = datetime.now(UTC)
                    await self._store.park_run(
                        claimed.run_id,
                        wake_at=next_reset(now),
                        reason=quota_reason(now),
                        epoch=current_epoch,
                    )
                    log_event(
                        _log, logging.INFO, "worker.resume_quota_parked",
                        run_id=claimed.run_id, owner=self.owner,
                    )
                    return
                await self._store.mark_llm_managed(claimed.run_id, epoch=current_epoch)
            handle = await runtime.engine.resume(
                claimed.run_id, force=claimed.force, on_acquired=on_acquired
            )
            log_event(
                _log, logging.INFO, "worker.resume_done",
                run_id=claimed.run_id, status=handle.status, owner=self.owner,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            _log.exception("worker.resume_crashed")
        finally:
            self._cred_store.unwatch(claimed.tenant_id)
            self._active.pop(claimed.run_id, None)
            self._active_epochs.pop(claimed.run_id, None)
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
        # M14: poison claims (attempts exhausted, claim expired) never
        # satisfy claim()'s reclaim predicate again — dead-letter them.
        await self._queue.dead_letter_exhausted()
        free = max(0, self._concurrency - len(self._active))
        events: list[QueueEvent] = []
        runs: list[ClaimedRun] = []
        # Phase 4 (plan §5, §3.10): per-tenant concurrency cap, applied
        # in claim_due_runs' own claim predicate — a tenant already at
        # its cap is simply skipped this tick, not an error. Read fresh
        # each tick so an operator's env change takes effect without a
        # restart. `d3bs_worker_active_drives` is a point-in-time gauge
        # of this worker's own in-flight drives — NOT scrapable today
        # (this process runs no HTTP server, and `telemetry.gauge()` is
        # Prometheus-only by design, never mirrored to OTel — see
        # `core/telemetry.py`'s module docstring); recorded anyway so a
        # future worker-side `/metrics` (or a push-based OTel gauge
        # equivalent) has nothing left to wire up at the call site.
        default_cap = resolve_tenant_max_concurrent_runs()
        telemetry.gauge("d3bs_worker_active_drives").set(len(self._active))
        if free:
            events = await self._queue.claim(
                owner=self.owner, limit=free, lease=self._lease
            )
            for event in events:
                asyncio.create_task(self._drive_event(event))
            free -= len(events)
        if free:
            runs = await claim_due_runs(
                self._pool, owner=self.owner, limit=free, lease=self._lease,
                default_max_concurrent_runs=default_cap,
            )
            for claimed in runs:
                asyncio.create_task(self._drive_resume(claimed))
            free -= len(runs)
        # PR 5.2: `schedule` trigger fires — respecting whatever capacity
        # events/runs claiming above left. Claiming a due schedule
        # atomically advances its `next_fire_at` (the store's CAS) EVEN
        # IF this worker then declines to actually create a run (no
        # capacity this tick, admission refused) — so a schedule never
        # double-fires and never catches up in a storm; an unclaimed
        # due schedule (free==0) just waits for a later tick, its
        # `next_fire_at` untouched.
        schedules_fired = 0
        if free:
            due_schedules = await self._store.claim_due_schedules(
                now=datetime.now(UTC), limit=free
            )
            for sched in due_schedules:
                if await self._fire_schedule(sched):
                    schedules_fired += 1
        with contextlib.suppress(Exception):
            deferred = await count_tenant_cap_deferrals(
                self._pool, default_max_concurrent_runs=default_cap
            )
            if deferred:
                telemetry.counter("d3bs_tenant_cap_deferrals_total").add(deferred)
        return {
            "reaped": len(reaped), "events": len(events), "runs": len(runs),
            "schedules": schedules_fired,
        }

    async def _fire_schedule(self, sched: ScheduleRow) -> bool:
        """Resolve + admit + start ONE claimed due schedule.

        The new run is created 'parked'-and-claimable (``start_parked=
        True``, no lease stamped) rather than driven immediately — it
        joins the pool ``claim_due_runs`` picks up (this tick's later
        pass, or a future one), the same as any other webhook- or
        API-triggered run. Returns True iff a run was actually started
        (for the `schedules` tick counter) — a missing/invalid document
        or a refused admission just logs and returns False; the
        schedule itself is NOT disabled (`enabled` stays true) so it
        fires again at its next scheduled time.
        """
        assert self._cred_store is not None
        scoped = self._store.scoped(sched.tenant_id)
        stored = await scoped.get_workflow(sched.workflow_name)
        if stored is None:
            log_event(
                _log, logging.WARNING, "worker.schedule_skip",
                tenant_id=sched.tenant_id, workflow=sched.workflow_name,
                error="workflow no longer stored",
            )
            return False
        try:
            doc = load_workflow_yaml_text(stored.yaml)
        except WorkflowValidationError as exc:
            log_event(
                _log, logging.WARNING, "worker.schedule_skip",
                tenant_id=sched.tenant_id, workflow=sched.workflow_name, error=str(exc),
            )
            return False
        if doc.trigger.type != "schedule":
            log_event(
                _log, logging.WARNING, "worker.schedule_skip",
                tenant_id=sched.tenant_id, workflow=sched.workflow_name,
                error="trigger is no longer type: schedule",
            )
            return False
        billing = BillingService(self._pool)
        detail = await billing.managed_admission_error(self._cred_store, sched.tenant_id)
        if detail is not None:
            log_event(
                _log, logging.INFO, "worker.schedule_deferred",
                tenant_id=sched.tenant_id, workflow=sched.workflow_name, detail=detail,
            )
            return False
        run_id = await create_leased_run(
            scoped, doc, doc.trigger.defaults(), start_parked=True
        )
        await scoped.mark_schedule_run(sched.workflow_name, run_id)
        telemetry.counter("d3bs_schedule_fires_total").add(1, tenant_id=sched.tenant_id)
        log_event(
            _log, logging.INFO, "worker.schedule_fired",
            tenant_id=sched.tenant_id, workflow=sched.workflow_name, run_id=run_id,
        )
        return True

    async def _heartbeat_forever(self) -> None:
        """H9: fail-stop instead of dying silently. A transient DB error
        renewing leases is logged and retried on the next tick; after
        ``self._hb_max_failures`` consecutive failures every active
        drive is cancelled (same as an ordinary lease loss) and this
        task raises, so ``run_forever`` can exit non-zero rather than
        keep driving runs whose leases nobody is renewing."""
        consecutive_failures = 0
        while True:
            await asyncio.sleep(self._hb_seconds)
            # Phase 2.1: every active run is still heartbeat-renewed
            # (preserving "run_forever must not ignore the heartbeat
            # task" even for one whose epoch isn't known yet) — but a
            # run between claim and its engine's `on_acquired` firing
            # has no CONFIRMED epoch, so it defaults to 0 (a fresh
            # run's actual starting epoch; its initial DB lease already
            # covers this brief window regardless). See
            # `lease.heartbeat`'s docstring for why the epoch is part
            # of the renewal condition, not just `owner_id`.
            in_flight = {
                run_id: self._active_epochs.get(run_id, 0) for run_id in self._active
            }
            if not in_flight:
                continue
            try:
                renewed = await heartbeat(
                    self._pool, owner=self.owner, runs=in_flight, lease=self._lease
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                consecutive_failures += 1
                _log.exception(
                    "worker.heartbeat_failed (consecutive=%d)", consecutive_failures
                )
                if consecutive_failures < self._hb_max_failures:
                    continue
                self._healthy = False
                self._cancel_all_active(reason="heartbeat failing")
                raise RuntimeError(
                    f"heartbeat failed {consecutive_failures} consecutive times; "
                    "leases may be unrenewed"
                ) from exc
            consecutive_failures = 0
            for run_id in set(in_flight) - renewed:
                self._cancel_active(run_id, reason="lease lost")
            # PR 2.3: cooperative cancel — one batch query for every run
            # still actively leased by this worker (leases just lost
            # above are already being cancelled; no need to poll those
            # too). A transient failure here is logged and retried next
            # tick, same posture as an ordinary missed poll — it must
            # never itself trip the heartbeat's own fail-stop counter,
            # which exists to protect LEASES, not this best-effort nudge
            # (a request that lands mid-outage is still durable in the
            # store; the next successful poll, or `resume()`'s own
            # start-of-call check, still catches it).
            if renewed:
                try:
                    cancelled = await poll_cancel_requested(self._pool, list(renewed))
                except asyncio.CancelledError:
                    raise
                except Exception:
                    _log.exception("worker.cancel_poll_failed")
                    cancelled = set()
                for run_id in cancelled:
                    self._cancel_active(run_id, reason="cancel requested")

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
                if hb_task.done():
                    # Fail-stopped (H9) or otherwise finished — do not
                    # keep ticking with an unmonitored heartbeat.
                    break
                # Sleep for tick_seconds, but wake early if the
                # heartbeat task finishes — observing its completion is
                # the point (rather than ignoring it, as before).
                done, _pending = await asyncio.wait(
                    {hb_task}, timeout=self._tick_seconds
                )
                if hb_task in done:
                    break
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

        if not hb_task.cancelled():
            hb_exc = hb_task.exception()
            if hb_exc is not None:
                raise hb_exc

    def stop(self) -> None:
        self._stopping = True
