"""PostgresWorkflowStore — the hosted, multi-tenant store backend.

Implements the exact ``WorkflowStore`` contract (see
``core/workflow/store_protocol.py``) over an asyncpg pool.

Correctness notes:
- asyncpg autocommits each statement (no implicit transactions), which
  preserves the engine's exactly-once design: a ``journal_begin`` row is
  durable and visible to other connections BEFORE the journaled side
  effect runs. Never wrap these methods in an outer transaction.
- ``begin_execution`` seqs come from a global sequence — monotonically
  increasing per run (the engine's requirement; gaps are fine), with no
  cross-process races and no lock.
- Tenancy: an unscoped store sees every tenant (claim loops, reaper);
  ``scoped(tenant_id)`` returns a view that writes rows under that
  tenant and reads only its own — a foreign ``run_id`` probe returns
  ``None``, which the API surfaces as 404 with zero endpoint changes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, Literal
from zoneinfo import ZoneInfo

import asyncpg

from ..core.workflow.cron import CronError, next_after, parse_cron
from ..core.workflow.engine import StaleOwnerError
from ..core.workflow.schema import TERMINAL_SENTINELS
from ..core.workflow.store_protocol import (
    DEFAULT_TENANT,
    AgentRow,
    EdgeFire,
    ExecRow,
    ExecStatus,
    JournalRow,
    NodeKind,
    RevisionRow,
    RunRow,
    RunStatus,
    ScheduleRow,
    TenantLookup,
    VerifiedPrincipal,
    WebhookBinding,
    WorkflowRow,
)
from .pg import init_pg
from .tenants import verify_token as _verify_tenant_token

__all__ = ["PostgresWorkflowStore"]

_log = logging.getLogger(__name__)

# H9 (fail-stopped worker never exits): graceful `Pool.close()` waits for
# every acquired connection to be released; asyncpg 0.31's
# `PoolConnectionHolder.release()` early-returns on `is_closed()` and the
# `connection_lost` "closing" branch skips `Connection._cleanup()`, so a
# connection killed mid-operation (e.g. `pg_terminate_backend` during a DB
# outage) can leave a holder "in use" forever and `Pool.close()` waiting
# forever. Observed as a fail-stopped worker (H9) that logged "Pool.close()
# is taking over 60 seconds" and never exited (phase5_exit H9
# returncode=None, 2 of 10 runs). 10s is generous for legitimately
# in-flight statements at shutdown (the worker already drains runs for up
# to 30s before closing) while keeping fail-stop -> exit well inside the
# harness's 30s window.
POOL_CLOSE_TIMEOUT_SECONDS: float = 10.0


def _now() -> datetime:
    return datetime.now(UTC)


class _PoolHolder:
    """One lazily-created pool shared by a root store and its scoped views."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None
        self._lock = asyncio.Lock()
        #: Bumped by every `close()`. A `get()` that was still building a
        #: pool when a close gave up waiting for the lock (see below)
        #: compares this before publishing it, so a closed holder can
        #: never be overtaken by an in-flight creation and left owning a
        #: live pool nothing will ever close.
        self._generation = 0

    async def get(self) -> asyncpg.Pool:
        async with self._lock:
            if self._pool is None:
                generation = self._generation
                pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=10)
                try:
                    await init_pg(pool)
                except BaseException:
                    # Never leave a live pool behind when creation is
                    # abandoned: nothing else has a reference to it yet.
                    pool.terminate()
                    raise
                if generation != self._generation:
                    pool.terminate()
                    raise RuntimeError(
                        "store was closed while its pool was being created"
                    )
                self._pool = pool
            return self._pool

    async def close(self, *, timeout: float = POOL_CLOSE_TIMEOUT_SECONDS) -> None:
        # Bound the wait for the lock, not just the close it guards.
        # `get()` holds this lock across `create_pool` (asyncpg bounds the
        # connect itself, at its own 60s default) and across `init_pg`,
        # whose statements can wait on Postgres locks with no deadline at
        # all — so an unbounded acquire here would defeat the timeout
        # below against exactly the unreachable or degraded database this
        # method exists to survive. `asyncio.Lock.acquire` is
        # cancellation-safe on our 3.12 floor: a timed-out waiter removes
        # itself and hands the lock to the next one.
        try:
            await asyncio.wait_for(self._lock.acquire(), timeout)
        except TimeoutError:
            pool, self._pool = self._pool, None
            self._generation += 1
            _log.warning(
                "Pool close could not take the holder lock within %.1fs — a"
                " concurrent pool creation is wedged (unreachable database?)."
                " Terminating the pool instead of waiting: shutdown must not"
                " block on it.",
                timeout,
            )
            if pool is not None:
                # Synchronous, so it cannot block the way close() can.
                pool.terminate()
            return
        try:
            self._generation += 1
            if self._pool is not None:
                try:
                    await asyncio.wait_for(self._pool.close(), timeout)
                except TimeoutError:
                    _log.warning(
                        "Pool.close() did not complete within %.1fs;"
                        " terminating the pool. At least one connection was"
                        " never released to its holder (asyncpg 0.31 quirk:"
                        " a connection aborted mid-operation skips the"
                        " cleanup that would normally free it) — see"
                        " POOL_CLOSE_TIMEOUT_SECONDS.",
                        timeout,
                    )
                    # asyncpg's cancelled close() already calls
                    # self.terminate() internally on CancelledError, but
                    # call it again defensively — terminate() is idempotent
                    # once the pool is _closed, and we never want to rely on
                    # an implementation detail of a library we don't own.
                    self._pool.terminate()
                finally:
                    # Even an outer cancellation (SIGTERM mid-shutdown) must
                    # not leave a terminated pool bound here for a later
                    # `get()`.
                    self._pool = None
        finally:
            self._lock.release()


def _run_from_record(r: asyncpg.Record) -> RunRow:
    return RunRow(
        run_id=r["run_id"],
        workflow_name=r["workflow_name"],
        doc_json=r["doc_json"],
        trigger=json.loads(r["trigger_json"]),
        status=r["status"],
        status_reason=r["status_reason"],
        wake_at=r["wake_at"],
        created_at=r["created_at"],
        updated_at=r["updated_at"],
        tenant_id=r["tenant_id"],
        llm_managed=bool(r["llm_managed"]) if "llm_managed" in r else False,
        owner_epoch=int(r["owner_epoch"]) if "owner_epoch" in r else 0,
    )


def _exec_from_record(r: asyncpg.Record) -> ExecRow:
    return ExecRow(
        run_id=r["run_id"],
        seq=r["seq"],
        node_id=r["node_id"],
        node_kind=r["node_kind"],
        attempt=r["attempt"],
        status=r["status"],
        wake_at=r["wake_at"],
        started_at=r["started_at"],
        finished_at=r["finished_at"],
        outputs=json.loads(r["outputs_json"]) if r["outputs_json"] else {},
        error=r["error"],
        token_usage=json.loads(r["token_usage_json"]) if r["token_usage_json"] else None,
    )


def _workflow_from_record(r: asyncpg.Record) -> WorkflowRow:
    return WorkflowRow(
        name=r["name"],
        yaml=r["yaml"],
        layout=json.loads(r["layout_json"]) if r["layout_json"] else None,
        created_at=r["created_at"],
        updated_at=r["updated_at"],
        tenant_id=r["tenant_id"],
        rev=int(r["rev"]),
    )


def _revision_from_record(r: asyncpg.Record, *, with_yaml: bool = False) -> RevisionRow:
    return RevisionRow(
        name=r["name"],
        rev=r["rev"],
        created_at=r["created_at"],
        created_by=r["created_by"],
        message=r["message"],
        size_bytes=int(r["size_bytes"]),
        yaml=r["yaml"] if with_yaml else None,
    )


def _revisions_keep() -> int:
    """``D3BS_WORKFLOW_REVISIONS_KEEP`` (default 200, floor 1) — read
    fresh on every call, mirroring ``core.workflow.store``'s copy (each
    backend keeps its own — see that module's docstring on why ``_now``
    is duplicated the same way)."""
    raw = os.environ.get("D3BS_WORKFLOW_REVISIONS_KEEP", "200")
    try:
        n = int(raw)
    except ValueError:
        n = 200
    return max(1, n)


def _schedule_from_record(r: asyncpg.Record) -> ScheduleRow:
    return ScheduleRow(
        workflow_name=r["workflow_name"],
        cron=r["cron"],
        timezone=r["timezone"],
        next_fire_at=r["next_fire_at"],
        last_fired_at=r["last_fired_at"],
        last_run_id=r["last_run_id"],
        enabled=bool(r["enabled"]),
        updated_at=r["updated_at"],
        tenant_id=r["tenant_id"],
    )


def _agent_from_record(r: asyncpg.Record) -> AgentRow:
    return AgentRow(
        name=r["name"],
        description=r["description"],
        prompt_template=r["prompt_template"],
        model=r["model"],
        tools=json.loads(r["tools_json"]),
        max_iterations=r["max_iterations"],
        timeout_seconds=r["timeout_seconds"],
        hooks=json.loads(r["hooks_json"]),
        created_at=r["created_at"],
        updated_at=r["updated_at"],
        tenant_id=r["tenant_id"],
    )


class PostgresWorkflowStore:
    """See module docstring. ``tenant=None`` = unscoped (sees all)."""

    def __init__(
        self,
        dsn: str,
        *,
        tenant: str | None = None,
        _holder: _PoolHolder | None = None,
    ) -> None:
        self._dsn = dsn
        self._tenant = tenant
        self._holder = _holder or _PoolHolder(dsn)

    def scoped(self, tenant_id: str) -> PostgresWorkflowStore:
        return PostgresWorkflowStore(self._dsn, tenant=tenant_id, _holder=self._holder)

    @property
    def tenant(self) -> str | None:
        return self._tenant

    # -- lifecycle -----------------------------------------------------

    async def init(self) -> None:
        await self._holder.get()

    async def close(self, *, timeout: float = POOL_CLOSE_TIMEOUT_SECONDS) -> None:
        """Closes the shared pool — call on the root store at shutdown.

        Bounded by ``timeout`` (default ``POOL_CLOSE_TIMEOUT_SECONDS``): a
        graceful asyncpg ``Pool.close()`` can hang forever if a connection
        was aborted mid-operation and its holder never got released (see
        the ``POOL_CLOSE_TIMEOUT_SECONDS`` comment) — this ensures a
        fail-stopped worker's shutdown always exits. The same bound covers
        waiting for the holder's own lock, which a concurrent pool
        creation against an unreachable database can otherwise hold for
        longer than any close timeout.
        """
        await self._holder.close(timeout=timeout)

    async def _pool(self) -> asyncpg.Pool:
        return await self._holder.get()

    def _write_tenant(self) -> str:
        return self._tenant if self._tenant is not None else DEFAULT_TENANT

    # -- runs ----------------------------------------------------------

    async def create_run(
        self,
        *,
        run_id: str,
        workflow_name: str,
        doc_json: str,
        trigger: dict[str, Any],
        created_at: datetime | None = None,
        start_parked: bool = False,
        lease_owner: str | None = None,
        lease_expires_at: datetime | None = None,
    ) -> None:
        """Create the run row. Additive knobs close H11 (a run 'running'
        with no lease, unrecoverable by any claim path) at the source —
        every field a caller needs is set in this ONE insert instead of
        a follow-up statement that could be lost to a crash in between:

        - ``start_parked``: create directly as 'parked', wake_at=now()
          (immediately claimable by ``claim_due_runs``) instead of
          'running' — the API trigger path uses this; it never drives
          locally, so 'running'-with-nothing-driving-it would itself be
          an H11 instance.
        - ``lease_owner``/``lease_expires_at``: stamp the lease the
          dispatching worker already holds, so it can drive the row
          immediately (via ``engine.resume``) without a separate
          lease-stamping statement. Compatible with ``start_parked`` —
          a parked-but-self-leased row is invisible to every OTHER
          worker's ``claim_due_runs`` until the lease lapses.
        """
        now = created_at if created_at is not None else _now()
        status: RunStatus = "parked" if start_parked else "running"
        wake_at = now if start_parked else None
        # Computed in Python rather than a SQL CASE: a CASE arm mixing a
        # bare NULL literal with a $-param confuses asyncpg/Postgres's
        # parameter type inference (it fell back to `text` for a
        # TIMESTAMPTZ column) — passing the already-resolved value
        # sidesteps that entirely.
        claimed_at = now if lease_owner is not None else None
        pool = await self._pool()
        await pool.execute(
            "INSERT INTO workflow_runs (run_id, tenant_id, workflow_name, doc_json,"
            " trigger_json, status, wake_at, owner_id, lease_expires_at, claimed_at,"
            " created_at, updated_at)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)",
            run_id,
            self._write_tenant(),
            workflow_name,
            doc_json,
            json.dumps(trigger),
            status,
            wake_at,
            lease_owner,
            lease_expires_at,
            claimed_at,
            now,
        )

    async def get_run(self, run_id: str) -> RunRow | None:
        pool = await self._pool()
        if self._tenant is None:
            row = await pool.fetchrow(
                "SELECT * FROM workflow_runs WHERE run_id = $1", run_id
            )
        else:
            row = await pool.fetchrow(
                "SELECT * FROM workflow_runs WHERE run_id = $1 AND tenant_id = $2",
                run_id,
                self._tenant,
            )
        return _run_from_record(row) if row else None

    async def acquire_run(
        self,
        run_id: str,
        *,
        expected_epoch: int,
        allowed_statuses: Sequence[RunStatus],
    ) -> int | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "UPDATE workflow_runs SET owner_epoch = owner_epoch + 1,"
            " status = 'running', updated_at = $4"
            " WHERE run_id = $1 AND owner_epoch = $2 AND status = ANY($3::text[])"
            " RETURNING owner_epoch",
            run_id,
            expected_epoch,
            list(allowed_statuses),
            _now(),
        )
        return int(row["owner_epoch"]) if row is not None else None

    async def _fence(self, pool: asyncpg.Pool, run_id: str, epoch: int) -> None:
        """After a fenced write's UPDATE/INSERT matched 0 rows: build a
        decent StaleOwnerError (or note the run plain doesn't exist).
        Not itself atomic with the failed write — that's fine, it only
        decides which MESSAGE to raise; the write already changed
        nothing either way."""
        current = await pool.fetchval(
            "SELECT owner_epoch FROM workflow_runs WHERE run_id = $1", run_id
        )
        if current is None:
            raise StaleOwnerError(f"run {run_id!r} does not exist")
        raise StaleOwnerError(
            f"run {run_id!r}: stale owner_epoch {epoch} (current {current}) "
            "— a later acquirer already took over this run"
        )

    async def set_run_status(
        self, run_id: str, status: RunStatus, *, reason: str | None = None, epoch: int
    ) -> None:
        pool = await self._pool()
        # Invariant: wake_at is only meaningful while parked.
        tag = await pool.execute(
            "UPDATE workflow_runs SET status = $2, status_reason = $3,"
            " updated_at = $4,"
            " wake_at = CASE WHEN $2 = 'parked' THEN wake_at ELSE NULL END"
            " WHERE run_id = $1 AND owner_epoch = $5",
            run_id,
            status,
            reason,
            _now(),
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def park_run(
        self, run_id: str, *, wake_at: datetime, reason: str, epoch: int
    ) -> None:
        """Park with an explicit wake time (quota-parked runs resume
        when the billing period resets)."""
        pool = await self._pool()
        tag = await pool.execute(
            "UPDATE workflow_runs SET status = 'parked', status_reason = $2,"
            " wake_at = $3, updated_at = $4 WHERE run_id = $1 AND owner_epoch = $5",
            run_id,
            reason,
            wake_at,
            _now(),
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def refresh_run_wake(self, run_id: str, *, epoch: int) -> datetime | None:
        pool = await self._pool()
        # Single statement: no read-modify-write race across workers.
        row = await pool.fetchrow(
            "UPDATE workflow_runs SET updated_at = $2, wake_at = ("
            "  SELECT MIN(wake_at) FROM node_executions"
            "  WHERE run_id = $1 AND status = 'started' AND wake_at IS NOT NULL)"
            " WHERE run_id = $1 AND owner_epoch = $3 RETURNING wake_at",
            run_id,
            _now(),
            epoch,
        )
        if row is None:
            await self._fence(pool, run_id, epoch)
        return row["wake_at"]

    async def request_cancel(self, run_id: str, *, reason: str) -> RunStatus | None:
        """See ``WorkflowStore.request_cancel``: sets the flag and, for a
        currently-parked run, performs the immediate cancelled
        transition in the SAME statement — the CASE arms all read the
        row's status as it stood before this UPDATE (Postgres evaluates
        every SET expression against the pre-update row), so a run
        that raced to 'running' just before this lands only gets the
        flag; its own driver (or the worker heartbeat) finalizes it."""
        pool = await self._pool()
        row = await pool.fetchrow(
            "UPDATE workflow_runs SET"
            " cancel_requested = true,"
            " status = CASE WHEN status = 'parked' THEN 'cancelled' ELSE status END,"
            " status_reason = CASE WHEN status = 'parked' THEN $2 ELSE status_reason END,"
            " wake_at = CASE WHEN status = 'parked' THEN NULL ELSE wake_at END,"
            " updated_at = now()"
            " WHERE run_id = $1 AND status IN ('running', 'parked')"
            " RETURNING status",
            run_id,
            reason,
        )
        return row["status"] if row is not None else None

    async def cancel_requested(self, run_id: str) -> bool:
        pool = await self._pool()
        return bool(
            await pool.fetchval(
                "SELECT cancel_requested FROM workflow_runs WHERE run_id = $1",
                run_id,
            )
        )

    async def list_runs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: RunStatus | None = None,
        workflow: str | None = None,
    ) -> list[RunRow]:
        where: list[str] = []
        params: list[Any] = []
        if self._tenant is not None:
            params.append(self._tenant)
            where.append(f"tenant_id = ${len(params)}")
        if status is not None:
            params.append(status)
            where.append(f"status = ${len(params)}")
        if workflow is not None:
            params.append(workflow)
            where.append(f"workflow_name = ${len(params)}")
        clause = f" WHERE {' AND '.join(where)}" if where else ""
        params.append(limit)
        limit_ph = len(params)
        params.append(offset)
        offset_ph = len(params)
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM workflow_runs"
            f"{clause} ORDER BY updated_at DESC LIMIT ${limit_ph} OFFSET ${offset_ph}",
            *params,
        )
        return [_run_from_record(r) for r in rows]

    async def run_status_counts(self) -> dict[str, int]:
        pool = await self._pool()
        if self._tenant is None:
            rows = await pool.fetch(
                "SELECT status, COUNT(*) AS n FROM workflow_runs GROUP BY status"
            )
        else:
            rows = await pool.fetch(
                "SELECT status, COUNT(*) AS n FROM workflow_runs"
                " WHERE tenant_id = $1 GROUP BY status",
                self._tenant,
            )
        return {str(r["status"]): int(r["n"]) for r in rows}

    async def list_due(self, *, now: datetime) -> list[RunRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM workflow_runs WHERE status = 'parked'"
            " AND wake_at IS NOT NULL AND wake_at <= $1 ORDER BY wake_at ASC",
            now,
        )
        return [_run_from_record(r) for r in rows]

    async def list_parked(self) -> list[RunRow]:
        pool = await self._pool()
        rows = await pool.fetch("SELECT * FROM workflow_runs WHERE status = 'parked'")
        return [_run_from_record(r) for r in rows]

    # -- hosted-only helpers (not on the Protocol) ---------------------

    async def make_claimable(self, run_id: str) -> None:
        """Fresh run → immediately claimable by any worker: parked with
        wake_at = now (the claim-due loop's normal path)."""
        pool = await self._pool()
        await pool.execute(
            "UPDATE workflow_runs SET status = 'parked', wake_at = now(),"
            " updated_at = now() WHERE run_id = $1",
            run_id,
        )

    async def request_resume(self, run_id: str, *, force: bool) -> bool:
        """Record resume intent; a worker claims it and clears the flag.

        Replaces run.resume queue events: the run row itself carries the
        request, so resume shares the claim-due machinery.

        Also matches the H11 orphan: ``status='running' AND
        lease_expires_at IS NULL`` (a dispatch or drive crashed before
        ever stamping — or after clearing — the lease; the row is
        legitimately stuck, unreachable by ``claim_due_runs`` because it
        isn't 'parked'). That case is nudged all the way to 'parked' +
        resume-requested in the same statement, not just flagged, since
        nothing else will ever move it off 'running'.

        Returns whether a row actually matched — callers that used to
        get a bare 202 with zero rows updated (H11) can now tell."""
        pool = await self._pool()
        tag = await pool.execute(
            """
            UPDATE workflow_runs
            SET status = 'parked',
                resume_requested_at = now(), resume_force = $2,
                wake_at = COALESCE(wake_at, now()), updated_at = now()
            WHERE run_id = $1
              AND (status = 'parked'
                   OR (status = 'running' AND lease_expires_at IS NULL))
            """,
            run_id,
            force,
        )
        # asyncpg command tags look like "UPDATE <n>".
        return tag.rsplit(" ", 1)[-1] != "0"

    async def mark_llm_managed(self, run_id: str, *, epoch: int) -> None:
        """Flag a run as driven on the platform LLM credential. Set-only
        (never cleared): a run ever billed managed stays flagged."""
        pool = await self._pool()
        tag = await pool.execute(
            "UPDATE workflow_runs SET llm_managed = true"
            " WHERE run_id = $1 AND owner_epoch = $2",
            run_id,
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def run_is_leased(self, run_id: str) -> bool:
        """A live worker holds this run (serve-mode liveness/409 guard)."""
        pool = await self._pool()
        return bool(
            await pool.fetchval(
                "SELECT owner_id IS NOT NULL AND lease_expires_at > now()"
                " FROM workflow_runs WHERE run_id = $1",
                run_id,
            )
        )

    async def is_orphaned_running(self, run_id: str) -> bool:
        """The H11 crash window: ``status='running'`` with NO lease at
        all — distinct from a normal in-flight run whose lease merely
        expired (``reap_expired`` already handles that on its own
        schedule). Used by a queue-event redelivery to decide whether
        the run it already dispatched needs a nudge back to claimable
        rather than a no-op (see ``hosted.dispatch``)."""
        pool = await self._pool()
        return bool(
            await pool.fetchval(
                "SELECT status = 'running' AND lease_expires_at IS NULL"
                " FROM workflow_runs WHERE run_id = $1",
                run_id,
            )
        )

    # -- usage metering ------------------------------------------------

    async def usage_summary(
        self, *, since: datetime, until: datetime
    ) -> dict[str, Any]:
        pool = await self._pool()
        params: list[Any] = [since, until]
        tenant_clause = ""
        if self._tenant is not None:
            params.append(self._tenant)
            tenant_clause = " AND e.tenant_id = $3"
        base = (
            "FROM node_executions e JOIN workflow_runs r USING (run_id)"
            " WHERE e.token_usage_json IS NOT NULL"
            " AND e.started_at >= $1 AND e.started_at < $2" + tenant_clause
        )

        def col(key: str) -> str:
            # Drivers differ on cache keys; guard odd payloads (typeof)
            # so one weird row can never 500 the endpoint.
            return (
                "COALESCE(SUM(CASE WHEN jsonb_typeof(e.token_usage_json::jsonb"
                f"->'{key}') = 'number' THEN (e.token_usage_json::jsonb"
                f"->>'{key}')::bigint ELSE 0 END), 0)"
            )

        sums = (
            f"{col('input_tokens')} AS input_tokens,"
            f" {col('output_tokens')} AS output_tokens,"
            f" {col('cache_read_input_tokens')} AS cache_read_input_tokens,"
            f" {col('cache_creation_input_tokens')} AS cache_creation_input_tokens,"
            " COUNT(*) AS llm_calls, COUNT(DISTINCT e.run_id) AS runs"
        )
        totals_row = await pool.fetchrow(f"SELECT {sums} {base}", *params)
        managed_row = await pool.fetchrow(
            f"SELECT {sums} {base} AND r.llm_managed", *params
        )
        by_workflow = await pool.fetch(
            f"SELECT r.workflow_name, {sums} {base}"
            " GROUP BY r.workflow_name"
            " ORDER BY 2 + 3 DESC LIMIT 20",
            *params,
        )
        by_day = await pool.fetch(
            f"SELECT date_trunc('day', e.started_at) AS day, {sums} {base}"
            " GROUP BY day ORDER BY day",
            *params,
        )
        assert totals_row is not None and managed_row is not None

        def row_dict(r: asyncpg.Record) -> dict[str, int]:
            return {
                "input_tokens": int(r["input_tokens"]),
                "output_tokens": int(r["output_tokens"]),
                "cache_read_input_tokens": int(r["cache_read_input_tokens"]),
                "cache_creation_input_tokens": int(r["cache_creation_input_tokens"]),
                "llm_calls": int(r["llm_calls"]),
                "runs": int(r["runs"]),
            }

        return {
            "totals": row_dict(totals_row),
            "managed": row_dict(managed_row),
            "by_workflow": [
                {"workflow": r["workflow_name"], **row_dict(r)} for r in by_workflow
            ],
            "by_day": [
                {"date": r["day"].date().isoformat(), **row_dict(r)} for r in by_day
            ],
        }

    # -- node executions ----------------------------------------------

    async def begin_execution(
        self,
        *,
        run_id: str,
        node_id: str,
        node_kind: NodeKind,
        attempt: int = 1,
        wake_at: datetime | None = None,
        epoch: int,
    ) -> int:
        pool = await self._pool()
        seq = await pool.fetchval(
            "INSERT INTO node_executions"
            " (run_id, seq, tenant_id, node_id, node_kind, attempt, status,"
            "  wake_at, started_at)"
            " SELECT $1, nextval('node_exec_seq'), r.tenant_id, $2, $3, $4,"
            "        'started', $5, $6"
            " FROM workflow_runs r WHERE r.run_id = $1 AND r.owner_epoch = $7"
            " RETURNING seq",
            run_id,
            node_id,
            node_kind,
            attempt,
            wake_at,
            _now(),
            epoch,
        )
        if seq is None:
            await self._fence(pool, run_id, epoch)
        return int(seq)

    async def update_execution_attempt(
        self, run_id: str, seq: int, attempt: int, *, epoch: int
    ) -> None:
        pool = await self._pool()
        tag = await pool.execute(
            "UPDATE node_executions ne SET attempt = $3"
            " FROM workflow_runs r"
            " WHERE ne.run_id = $1 AND ne.seq = $2"
            " AND r.run_id = ne.run_id AND r.owner_epoch = $4",
            run_id,
            seq,
            attempt,
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def complete_execution(
        self,
        run_id: str,
        seq: int,
        *,
        status: ExecStatus,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        token_usage: dict[str, Any] | None = None,
        fires: Sequence[EdgeFire] | None = None,
        epoch: int,
    ) -> None:
        pool = await self._pool()
        now = _now()
        if not fires:
            tag = await pool.execute(
                "UPDATE node_executions ne SET status = $3, outputs_json = $4,"
                " error = $5, token_usage_json = $6, finished_at = $7, wake_at = NULL"
                " FROM workflow_runs r"
                " WHERE ne.run_id = $1 AND ne.seq = $2"
                " AND r.run_id = ne.run_id AND r.owner_epoch = $8",
                run_id,
                seq,
                status,
                json.dumps(outputs) if outputs is not None else None,
                error,
                json.dumps(token_usage) if token_usage is not None else None,
                now,
                epoch,
            )
            if tag.rsplit(" ", 1)[-1] == "0":
                await self._fence(pool, run_id, epoch)
            return
        # 2.2: one round trip for the exec row AND every fired edge's
        # row, via a data-modifying CTE — "node completed + its fires"
        # is one durable checkpoint. `chk` re-checks owner_epoch so a
        # stale write inserts NEITHER the exec-row update NOR any fire
        # row (both downstream CTEs are gated on it matching).
        updated = await pool.fetchval(
            "WITH chk AS ("
            "  SELECT 1 FROM workflow_runs WHERE run_id = $1 AND owner_epoch = $8"
            " ),"
            " exec_upd AS ("
            "  UPDATE node_executions SET status = $3, outputs_json = $4,"
            "  error = $5, token_usage_json = $6, finished_at = $7, wake_at = NULL"
            "  WHERE run_id = $1 AND seq = $2 AND EXISTS (SELECT 1 FROM chk)"
            "  RETURNING run_id"
            " ),"
            " fires_ins AS ("
            "  INSERT INTO edge_fires"
            "   (run_id, from_execution_seq, edge_index, to_node_id, fired_at, epoch)"
            "  SELECT $1, $2, idx, tgt, $7, $8"
            "  FROM unnest($9::int[], $10::text[]) AS t(idx, tgt)"
            "  WHERE EXISTS (SELECT 1 FROM exec_upd)"
            "  ON CONFLICT (run_id, from_execution_seq, edge_index) DO NOTHING"
            "  RETURNING 1"
            " )"
            " SELECT COUNT(*) FROM exec_upd",
            run_id,
            seq,
            status,
            json.dumps(outputs) if outputs is not None else None,
            error,
            json.dumps(token_usage) if token_usage is not None else None,
            now,
            epoch,
            [f.edge_index for f in fires],
            [f.to_node_id for f in fires],
        )
        if not updated:
            await self._fence(pool, run_id, epoch)

    async def edge_fire_counts(self, run_id: str) -> dict[str, int]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT ne.node_id AS from_node, ef.edge_index, ef.to_node_id,"
            " COUNT(*) AS n"
            " FROM edge_fires ef JOIN node_executions ne"
            "   ON ef.run_id = ne.run_id AND ef.from_execution_seq = ne.seq"
            " WHERE ef.run_id = $1"
            " GROUP BY ne.node_id, ef.edge_index, ef.to_node_id",
            run_id,
        )
        return {
            f"{r['from_node']}->{r['to_node_id']}[{r['edge_index']}]": int(r["n"])
            for r in rows
        }

    async def fired_edge_indices(self, run_id: str, seq: int) -> set[int]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT edge_index FROM edge_fires"
            " WHERE run_id = $1 AND from_execution_seq = $2",
            run_id,
            seq,
        )
        return {int(r["edge_index"]) for r in rows}

    async def record_edge_fires(
        self, run_id: str, from_execution_seq: int, fires: Sequence[EdgeFire], *, epoch: int
    ) -> None:
        if not fires:
            return
        pool = await self._pool()
        now = _now()
        # `RETURNING 1` (not used) intentionally omitted: ON CONFLICT DO
        # NOTHING means 0 rows inserted is ALSO the ordinary "replay
        # re-derived an already-recorded fire" case, not itself proof of
        # staleness — the epoch is checked separately below instead of
        # inferred from the insert's row count.
        await pool.execute(
            "WITH chk AS ("
            "  SELECT 1 FROM workflow_runs WHERE run_id = $1 AND owner_epoch = $3"
            " )"
            " INSERT INTO edge_fires"
            "  (run_id, from_execution_seq, edge_index, to_node_id, fired_at, epoch)"
            " SELECT $1, $2, idx, tgt, $4, $3"
            " FROM unnest($5::int[], $6::text[]) AS t(idx, tgt), chk"
            " ON CONFLICT (run_id, from_execution_seq, edge_index) DO NOTHING",
            run_id,
            from_execution_seq,
            epoch,
            now,
            [f.edge_index for f in fires],
            [f.to_node_id for f in fires],
        )
        current = await pool.fetchval(
            "SELECT owner_epoch FROM workflow_runs WHERE run_id = $1", run_id
        )
        if current is None or int(current) != epoch:
            await self._fence(pool, run_id, epoch)

    async def stranded_fire_targets(self, run_id: str) -> set[str]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT DISTINCT ef.to_node_id FROM edge_fires ef"
            " WHERE ef.run_id = $1"
            " AND ef.to_node_id != ALL($2::text[])"
            " AND NOT EXISTS ("
            "   SELECT 1 FROM node_executions ne"
            "   WHERE ne.run_id = ef.run_id AND ne.node_id = ef.to_node_id"
            "     AND ne.seq > ef.from_execution_seq"
            " )",
            run_id,
            list(TERMINAL_SENTINELS),
        )
        return {r["to_node_id"] for r in rows}

    async def list_executions(
        self, run_id: str, *, limit: int | None = None
    ) -> list[ExecRow]:
        pool = await self._pool()
        if limit is not None:
            rows = await pool.fetch(
                "SELECT * FROM node_executions WHERE run_id = $1"
                " ORDER BY seq ASC LIMIT $2",
                run_id,
                limit,
            )
        else:
            rows = await pool.fetch(
                "SELECT * FROM node_executions WHERE run_id = $1 ORDER BY seq ASC",
                run_id,
            )
        return [_exec_from_record(r) for r in rows]

    async def frontier(self, run_id: str) -> list[ExecRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM node_executions WHERE run_id = $1"
            " AND status = 'started' ORDER BY seq ASC",
            run_id,
        )
        return [_exec_from_record(r) for r in rows]

    async def channels(self, run_id: str) -> dict[str, ExecRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM node_executions WHERE run_id = $1"
            " AND status != 'started' ORDER BY seq ASC",
            run_id,
        )
        out: dict[str, ExecRow] = {}
        for r in rows:  # ascending seq: later rows overwrite earlier
            exec_row = _exec_from_record(r)
            out[exec_row.node_id] = exec_row
        return out

    async def counts(self, run_id: str) -> dict[str, int]:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT COUNT(*) AS total,"
            " COALESCE(SUM(attempt) FILTER (WHERE node_kind = 'agent'), 0) AS llm"
            " FROM node_executions WHERE run_id = $1",
            run_id,
        )
        assert row is not None
        return {"node_executions": int(row["total"]), "llm_calls": int(row["llm"])}

    # -- human/approval node mailbox (PR 5.1) --------------------------
    #
    # Real concurrent connections here (unlike SQLite's single-lock
    # connection), so both writes are single statements rather than a
    # read-then-write pair. `set_execution_outputs` is fenced the same
    # way every other engine write in this module is: the UPDATE's own
    # WHERE gates on `owner_epoch = $epoch`, so a stale write simply
    # matches 0 rows; a SEPARATE epoch re-check afterward only decides
    # whether 0-rows means "stale epoch" (raise) or "row wasn't
    # `started`" (silent no-op, matching the SQLite backend and this
    # method's own contract) — `_fence` itself always raises, so it is
    # deliberately NOT called until that distinction is made.
    # `submit_node_input` is UNFENCED (see store_protocol.py): its own
    # WITH-target CTE is the sole source of atomicity — it selects the
    # one waiting row (if any) and the UPDATE only touches that exact
    # row, so two racing submissions can never both win.

    async def set_execution_outputs(
        self, run_id: str, seq: int, outputs: dict[str, Any], *, epoch: int
    ) -> None:
        pool = await self._pool()
        tag = await pool.execute(
            "UPDATE node_executions ne SET outputs_json = ("
            "  COALESCE(ne.outputs_json::jsonb, '{}'::jsonb) || $3::jsonb"
            ")::text"
            " FROM workflow_runs r"
            " WHERE ne.run_id = $1 AND ne.seq = $2 AND ne.status = 'started'"
            " AND r.run_id = ne.run_id AND r.owner_epoch = $4",
            run_id,
            seq,
            json.dumps(outputs),
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] != "0":
            return
        current = await pool.fetchval(
            "SELECT owner_epoch FROM workflow_runs WHERE run_id = $1", run_id
        )
        if current is None or int(current) != epoch:
            await self._fence(pool, run_id, epoch)
        # else: epoch is still current — the row simply was not
        # `started` (already completed) — no-op, same as SQLite.

    async def submit_node_input(
        self, run_id: str, node_id: str, payload: dict[str, Any]
    ) -> ExecRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "WITH target AS ("
            "  SELECT ne.seq, ne.outputs_json"
            "  FROM node_executions ne"
            "  JOIN workflow_runs r ON r.run_id = ne.run_id"
            "  WHERE ne.run_id = $1 AND ne.node_id = $2 AND ne.node_kind = 'human'"
            "    AND ne.status = 'started'"
            "    AND NOT (COALESCE(ne.outputs_json::jsonb, '{}'::jsonb) ? 'decision')"
            "    AND r.status = 'parked'"
            "  ORDER BY ne.seq DESC"
            "  LIMIT 1"
            ")"
            " UPDATE node_executions ne"
            " SET outputs_json = (COALESCE(target.outputs_json::jsonb, '{}'::jsonb)"
            "   || $3::jsonb)::text"
            " FROM target"
            " WHERE ne.run_id = $1 AND ne.seq = target.seq"
            " RETURNING ne.*",
            run_id,
            node_id,
            json.dumps(payload),
        )
        return _exec_from_record(row) if row is not None else None

    async def waiting_inputs(self, run_id: str) -> list[ExecRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM node_executions"
            " WHERE run_id = $1 AND node_kind = 'human' AND status = 'started'"
            "   AND NOT (COALESCE(outputs_json::jsonb, '{}'::jsonb) ? 'decision')"
            " ORDER BY seq ASC",
            run_id,
        )
        return [_exec_from_record(r) for r in rows]

    # -- action journal ------------------------------------------------

    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str, epoch: int
    ) -> None:
        pool = await self._pool()
        tag = await pool.execute(
            "WITH chk AS ("
            "  SELECT 1 FROM workflow_runs WHERE run_id = $1 AND owner_epoch = $6"
            " )"
            " INSERT INTO action_journal"
            " (run_id, idem_key, exec_seq, action, status, result_json, created_at,"
            "  finished_at)"
            " SELECT $1, $2, $3, $4, 'pending', NULL, $5, NULL FROM chk"
            " ON CONFLICT (run_id, idem_key) DO UPDATE SET"
            "  exec_seq = excluded.exec_seq, action = excluded.action,"
            "  status = 'pending', result_json = NULL,"
            "  created_at = excluded.created_at, finished_at = NULL",
            run_id,
            idem_key,
            exec_seq,
            action,
            _now(),
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: Literal["done", "failed"],
        result: dict[str, Any] | None = None,
        epoch: int,
    ) -> None:
        pool = await self._pool()
        tag = await pool.execute(
            "UPDATE action_journal aj SET status = $3, result_json = $4, finished_at = $5"
            " FROM workflow_runs r"
            " WHERE aj.run_id = $1 AND aj.idem_key = $2"
            " AND r.run_id = aj.run_id AND r.owner_epoch = $6",
            run_id,
            idem_key,
            status,
            json.dumps(result) if result is not None else None,
            _now(),
            epoch,
        )
        if tag.rsplit(" ", 1)[-1] == "0":
            await self._fence(pool, run_id, epoch)

    async def journal_get(self, run_id: str, idem_key: str) -> JournalRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT * FROM action_journal WHERE run_id = $1 AND idem_key = $2",
            run_id,
            idem_key,
        )
        if row is None:
            return None
        return JournalRow(
            run_id=row["run_id"],
            idem_key=row["idem_key"],
            exec_seq=row["exec_seq"],
            action=row["action"],
            status=row["status"],
            result=json.loads(row["result_json"]) if row["result_json"] else None,
        )

    # -- workflow documents (web CRUD) ---------------------------------

    async def put_workflow(
        self,
        name: str,
        yaml: str,
        *,
        layout: dict[str, Any] | None = None,
        created_by: str | None = None,
        message: str | None = None,
    ) -> int:
        """Upsert; returns the resulting current rev. See
        ``WorkflowStore.put_workflow`` for the revision-append/prune
        contract this implements."""
        pool = await self._pool()
        now = _now()
        tenant = self._write_tenant()
        layout_json = json.dumps(layout) if layout is not None else None
        existing = await pool.fetchrow(
            "SELECT yaml, rev FROM workflows WHERE tenant_id = $1 AND name = $2",
            tenant,
            name,
        )
        if existing is None:
            rev = 1
            await pool.execute(
                "INSERT INTO workflows"
                " (tenant_id, name, yaml, layout_json, rev, created_at, updated_at)"
                " VALUES ($1, $2, $3, $4, $5, $6, $6)",
                tenant,
                name,
                yaml,
                layout_json,
                rev,
                now,
            )
            changed = True
        else:
            changed = existing["yaml"] != yaml
            rev = int(existing["rev"]) + 1 if changed else int(existing["rev"])
            await pool.execute(
                "UPDATE workflows SET yaml = $3,"
                " layout_json = COALESCE($4, layout_json),"
                " rev = $5, updated_at = $6"
                " WHERE tenant_id = $1 AND name = $2",
                tenant,
                name,
                yaml,
                layout_json,
                rev,
                now,
            )
        if changed:
            await pool.execute(
                "INSERT INTO workflow_revisions"
                " (tenant_id, name, rev, yaml, created_at, created_by, message)"
                " VALUES ($1, $2, $3, $4, $5, $6, $7)",
                tenant,
                name,
                rev,
                yaml,
                now,
                created_by,
                message,
            )
            keep = _revisions_keep()
            await pool.execute(
                "DELETE FROM workflow_revisions WHERE tenant_id = $1 AND name = $2"
                " AND rev NOT IN ("
                "  SELECT rev FROM workflow_revisions WHERE tenant_id = $1 AND name = $2"
                "  ORDER BY rev DESC LIMIT $3)",
                tenant,
                name,
                keep,
            )
        return rev

    async def put_workflow_layout(self, name: str, layout: dict[str, Any]) -> bool:
        pool = await self._pool()
        row = await pool.fetchval(
            "UPDATE workflows SET layout_json = $3, updated_at = $4"
            " WHERE tenant_id = $1 AND name = $2 RETURNING name",
            self._write_tenant(),
            name,
            json.dumps(layout),
            _now(),
        )
        return row is not None

    async def get_workflow(self, name: str) -> WorkflowRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT * FROM workflows WHERE tenant_id = $1 AND name = $2",
            self._write_tenant(),
            name,
        )
        return _workflow_from_record(row) if row else None

    async def list_workflows(self) -> list[WorkflowRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM workflows WHERE tenant_id = $1 ORDER BY name ASC",
            self._write_tenant(),
        )
        return [_workflow_from_record(r) for r in rows]

    async def delete_workflow(self, name: str) -> bool:
        """Cascades to ``workflow_revisions`` via its
        ``(tenant_id, name)`` FK's ``ON DELETE CASCADE``."""
        pool = await self._pool()
        row = await pool.fetchval(
            "DELETE FROM workflows WHERE tenant_id = $1 AND name = $2 RETURNING name",
            self._write_tenant(),
            name,
        )
        # PR 5.2: a deleted workflow's schedule binding, if any, must not
        # keep firing into a doc that no longer exists.
        await pool.execute(
            "DELETE FROM workflow_schedules WHERE tenant_id = $1 AND workflow_name = $2",
            self._write_tenant(),
            name,
        )
        return row is not None

    async def list_revisions(
        self, name: str, *, limit: int = 50, offset: int = 0
    ) -> list[RevisionRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT name, rev, created_at, created_by, message,"
            " octet_length(yaml) AS size_bytes"
            " FROM workflow_revisions WHERE tenant_id = $1 AND name = $2"
            " ORDER BY rev DESC LIMIT $3 OFFSET $4",
            self._write_tenant(),
            name,
            limit,
            offset,
        )
        return [_revision_from_record(r) for r in rows]

    async def get_revision(self, name: str, rev: int) -> RevisionRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT name, rev, yaml, created_at, created_by, message,"
            " octet_length(yaml) AS size_bytes"
            " FROM workflow_revisions WHERE tenant_id = $1 AND name = $2 AND rev = $3",
            self._write_tenant(),
            name,
            rev,
        )
        return _revision_from_record(row, with_yaml=True) if row is not None else None

    # -- schedule trigger bindings (PR 5.2) -----------------------------

    async def sync_schedule(
        self, name: str, *, cron: str, timezone: str, now: datetime
    ) -> ScheduleRow:
        pool = await self._pool()
        # Always computed — used only when the row is new or its cron/
        # timezone actually changed (the CASE below keeps the existing
        # value otherwise); belt-and-braces (schema.py already validated
        # both at document-load time).
        next_fire = next_after(parse_cron(cron), now, ZoneInfo(timezone))
        row = await pool.fetchrow(
            "INSERT INTO workflow_schedules"
            " (tenant_id, workflow_name, cron, timezone, next_fire_at, enabled,"
            "  updated_at)"
            " VALUES ($1, $2, $3, $4, $5, true, $6)"
            " ON CONFLICT (tenant_id, workflow_name) DO UPDATE SET"
            "   cron = excluded.cron,"
            "   timezone = excluded.timezone,"
            "   next_fire_at = CASE"
            "     WHEN workflow_schedules.cron = excluded.cron"
            "      AND workflow_schedules.timezone = excluded.timezone"
            "     THEN workflow_schedules.next_fire_at"
            "     ELSE excluded.next_fire_at"
            "   END,"
            "   enabled = true,"
            "   updated_at = excluded.updated_at"
            " RETURNING *",
            self._write_tenant(),
            name,
            cron,
            timezone,
            next_fire,
            now,
        )
        assert row is not None
        return _schedule_from_record(row)

    async def delete_schedule(self, name: str) -> bool:
        pool = await self._pool()
        row = await pool.fetchval(
            "DELETE FROM workflow_schedules WHERE tenant_id = $1 AND workflow_name = $2"
            " RETURNING workflow_name",
            self._write_tenant(),
            name,
        )
        return row is not None

    async def get_schedule(self, name: str) -> ScheduleRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT * FROM workflow_schedules WHERE tenant_id = $1 AND workflow_name = $2",
            self._write_tenant(),
            name,
        )
        return _schedule_from_record(row) if row else None

    async def list_schedules(self) -> list[ScheduleRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM workflow_schedules WHERE tenant_id = $1"
            " ORDER BY workflow_name ASC",
            self._write_tenant(),
        )
        return [_schedule_from_record(r) for r in rows]

    async def claim_due_schedules(self, *, now: datetime, limit: int) -> list[ScheduleRow]:
        pool = await self._pool()
        if self._tenant is not None:
            rows = await pool.fetch(
                "SELECT * FROM workflow_schedules WHERE enabled = true"
                " AND next_fire_at IS NOT NULL AND next_fire_at <= $1"
                " AND tenant_id = $3 ORDER BY next_fire_at ASC LIMIT $2",
                now, limit, self._tenant,
            )
        else:
            # Unscoped (root) store: due rows across EVERY tenant — the
            # hosted worker's claim loop.
            rows = await pool.fetch(
                "SELECT * FROM workflow_schedules WHERE enabled = true"
                " AND next_fire_at IS NOT NULL AND next_fire_at <= $1"
                " ORDER BY next_fire_at ASC LIMIT $2",
                now, limit,
            )
        claimed: list[ScheduleRow] = []
        for row in rows:
            try:
                new_next = next_after(parse_cron(row["cron"]), now, ZoneInfo(row["timezone"]))
            except CronError:
                # A stored cron that no longer parses (shouldn't happen —
                # schema.py validates at PUT time — but never let one bad
                # row wedge the whole claim pass).
                continue
            updated = await pool.fetchrow(
                "UPDATE workflow_schedules SET next_fire_at = $1, last_fired_at = $2,"
                " updated_at = $2"
                " WHERE tenant_id = $3 AND workflow_name = $4 AND next_fire_at = $5"
                " RETURNING *",
                new_next,
                now,
                row["tenant_id"],
                row["workflow_name"],
                row["next_fire_at"],
            )
            if updated is not None:
                claimed.append(_schedule_from_record(updated))
            # else: another concurrent claimer's CAS already won this row.
        return claimed

    async def mark_schedule_run(self, name: str, run_id: str) -> None:
        pool = await self._pool()
        await pool.execute(
            "UPDATE workflow_schedules SET last_run_id = $3, updated_at = now()"
            " WHERE tenant_id = $1 AND workflow_name = $2",
            self._write_tenant(),
            name,
            run_id,
        )

    # -- stored agents (web CRUD; shadow builtins by name) -------------

    async def put_agent(
        self,
        name: str,
        *,
        description: str,
        prompt_template: str,
        model: str | None,
        tools: list[str],
        max_iterations: int | None,
        timeout_seconds: float | None,
        hooks: dict[str, Any],
    ) -> None:
        pool = await self._pool()
        now = _now()
        await pool.execute(
            "INSERT INTO agents (tenant_id, name, description, prompt_template,"
            " model, tools_json, max_iterations, timeout_seconds, hooks_json,"
            " created_at, updated_at)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)"
            " ON CONFLICT (tenant_id, name) DO UPDATE SET"
            "  description = excluded.description,"
            "  prompt_template = excluded.prompt_template,"
            "  model = excluded.model,"
            "  tools_json = excluded.tools_json,"
            "  max_iterations = excluded.max_iterations,"
            "  timeout_seconds = excluded.timeout_seconds,"
            "  hooks_json = excluded.hooks_json,"
            "  updated_at = excluded.updated_at",
            self._write_tenant(),
            name,
            description,
            prompt_template,
            model,
            json.dumps(tools),
            max_iterations,
            timeout_seconds,
            json.dumps(hooks),
            now,
        )

    async def get_agent(self, name: str) -> AgentRow | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT * FROM agents WHERE tenant_id = $1 AND name = $2",
            self._write_tenant(),
            name,
        )
        return _agent_from_record(row) if row else None

    async def list_agents(self) -> list[AgentRow]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT * FROM agents WHERE tenant_id = $1 ORDER BY name ASC",
            self._write_tenant(),
        )
        return [_agent_from_record(r) for r in rows]

    async def delete_agent(self, name: str) -> bool:
        pool = await self._pool()
        row = await pool.fetchval(
            "DELETE FROM agents WHERE tenant_id = $1 AND name = $2 RETURNING name",
            self._write_tenant(),
            name,
        )
        return row is not None

    # -- TenantDirectory / ClaimableStore (PR 3.5) ----------------------
    #
    # The Protocol surface `api/*.py` uses instead of reaching for
    # `self._pool()` directly — see `core/workflow/store_protocol.py`'s
    # module-level docstring for why these exist as a separate contract
    # from `WorkflowStore`. Callable on either an unscoped store
    # (`app.state.base_store`/`tenant_directory` — `verify_token` and the
    # webhook-token lookup have no tenant to scope to yet) or a scoped
    # one (`tenant_id` is always explicit here, never `self._write_tenant()`
    # — unlike the tenant-scoped CRUD above, these are addressed by a
    # caller-supplied id regardless of which view they're called on).

    async def verify_token(self, token: str) -> VerifiedPrincipal | None:
        pool = await self._pool()
        verified = await _verify_tenant_token(pool, token)
        if verified is None:
            return None
        return VerifiedPrincipal(
            tenant_id=verified.tenant_id,
            tenant_name=verified.tenant_name,
            key_id=verified.key_id,
        )

    async def get_tenant_by_webhook_token(self, token: str) -> TenantLookup | None:
        pool = await self._pool()
        row = await pool.fetchrow(
            "SELECT tenant_id, status FROM tenants WHERE webhook_token = $1", token
        )
        if row is None:
            return None
        return TenantLookup(tenant_id=row["tenant_id"], status=row["status"])

    async def webhook_token_for_tenant(self, tenant_id: str) -> str | None:
        pool = await self._pool()
        return await pool.fetchval(
            "SELECT webhook_token FROM tenants WHERE tenant_id = $1", tenant_id
        )

    async def sync_webhook_binding(
        self, tenant_id: str, *, provider: str, workflow_name: str, events: list[str]
    ) -> None:
        pool = await self._pool()
        await pool.execute(
            "INSERT INTO webhook_bindings (tenant_id, provider, workflow_name,"
            " events_json) VALUES ($1, $2, $3, $4)"
            " ON CONFLICT (tenant_id, provider, workflow_name)"
            " DO UPDATE SET events_json = excluded.events_json",
            tenant_id,
            provider,
            workflow_name,
            json.dumps(events),
        )
        # a provider change must not leave a stale binding behind
        await pool.execute(
            "DELETE FROM webhook_bindings WHERE tenant_id = $1"
            " AND workflow_name = $2 AND provider != $3",
            tenant_id,
            workflow_name,
            provider,
        )

    async def delete_webhook_binding(self, tenant_id: str, workflow_name: str) -> None:
        pool = await self._pool()
        await pool.execute(
            "DELETE FROM webhook_bindings WHERE tenant_id = $1 AND workflow_name = $2",
            tenant_id,
            workflow_name,
        )

    async def list_webhook_bindings(
        self, tenant_id: str, provider: str
    ) -> list[WebhookBinding]:
        pool = await self._pool()
        rows = await pool.fetch(
            "SELECT workflow_name, events_json FROM webhook_bindings"
            " WHERE tenant_id = $1 AND provider = $2",
            tenant_id,
            provider,
        )
        return [
            WebhookBinding(workflow_name=r["workflow_name"], events=json.loads(r["events_json"]))
            for r in rows
        ]

    # -- hosted service factories (PR 3.5) -------------------------------
    #
    # `api/app.py`'s `_serve_lifespan` used to grab `pool = await
    # base_store._pool()` and construct these itself — the last place
    # `api/` touched an asyncpg pool directly. These factories keep every
    # asyncpg token inside `hosted/`; each shares the SAME underlying pool
    # (`_PoolHolder` caches it), so this is a construction-site move only,
    # not a new connection per service.

    async def credential_store(self, master_keys: Sequence[str]) -> Any:
        from .secrets import PostgresCredentialStore

        return PostgresCredentialStore(await self._pool(), master_keys)

    async def work_queue(self) -> Any:
        from .queue import PostgresWorkQueue

        return PostgresWorkQueue(await self._pool())

    async def context_store(self) -> Any:
        from .retrieval import PgContextStore

        return PgContextStore(await self._pool())

    async def billing_service(self) -> Any:
        from .billing import BillingService

        return BillingService(await self._pool())
