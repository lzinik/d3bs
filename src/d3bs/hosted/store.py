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
from datetime import UTC, datetime
from typing import Any, Literal

import asyncpg

from ..core.workflow.store_protocol import (
    DEFAULT_TENANT,
    AgentRow,
    ExecRow,
    ExecStatus,
    JournalRow,
    NodeKind,
    RunRow,
    RunStatus,
    WorkflowRow,
)
from .pg import init_pg

__all__ = ["PostgresWorkflowStore"]


def _now() -> datetime:
    return datetime.now(UTC)


class _PoolHolder:
    """One lazily-created pool shared by a root store and its scoped views."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None
        self._lock = asyncio.Lock()

    async def get(self) -> asyncpg.Pool:
        async with self._lock:
            if self._pool is None:
                pool = await asyncpg.create_pool(self._dsn, min_size=1, max_size=10)
                await init_pg(pool)
                self._pool = pool
            return self._pool

    async def close(self) -> None:
        async with self._lock:
            if self._pool is not None:
                await self._pool.close()
                self._pool = None


def _run_from_record(r: asyncpg.Record) -> RunRow:
    return RunRow(
        run_id=r["run_id"],
        workflow_name=r["workflow_name"],
        doc_json=r["doc_json"],
        trigger=json.loads(r["trigger_json"]),
        status=r["status"],
        status_reason=r["status_reason"],
        edge_fires=json.loads(r["edge_fires_json"]),
        wake_at=r["wake_at"],
        created_at=r["created_at"],
        updated_at=r["updated_at"],
        tenant_id=r["tenant_id"],
        llm_managed=bool(r["llm_managed"]) if "llm_managed" in r else False,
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

    async def close(self) -> None:
        """Closes the shared pool — call on the root store at shutdown."""
        await self._holder.close()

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

    async def set_run_status(
        self, run_id: str, status: RunStatus, *, reason: str | None = None
    ) -> None:
        pool = await self._pool()
        # Invariant: wake_at is only meaningful while parked.
        await pool.execute(
            "UPDATE workflow_runs SET status = $2, status_reason = $3,"
            " updated_at = $4,"
            " wake_at = CASE WHEN $2 = 'parked' THEN wake_at ELSE NULL END"
            " WHERE run_id = $1",
            run_id,
            status,
            reason,
            _now(),
        )

    async def park_run(
        self, run_id: str, *, wake_at: datetime, reason: str
    ) -> None:
        """Park with an explicit wake time (quota-parked runs resume
        when the billing period resets)."""
        pool = await self._pool()
        await pool.execute(
            "UPDATE workflow_runs SET status = 'parked', status_reason = $2,"
            " wake_at = $3, updated_at = $4 WHERE run_id = $1",
            run_id,
            reason,
            wake_at,
            _now(),
        )

    async def set_edge_fires(self, run_id: str, fires: dict[str, int]) -> None:
        pool = await self._pool()
        await pool.execute(
            "UPDATE workflow_runs SET edge_fires_json = $2, updated_at = $3"
            " WHERE run_id = $1",
            run_id,
            json.dumps(fires),
            _now(),
        )

    async def refresh_run_wake(self, run_id: str) -> datetime | None:
        pool = await self._pool()
        # Single statement: no read-modify-write race across workers.
        return await pool.fetchval(
            "UPDATE workflow_runs SET updated_at = $2, wake_at = ("
            "  SELECT MIN(wake_at) FROM node_executions"
            "  WHERE run_id = $1 AND status = 'started' AND wake_at IS NOT NULL)"
            " WHERE run_id = $1 RETURNING wake_at",
            run_id,
            _now(),
        )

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

    async def mark_llm_managed(self, run_id: str) -> None:
        """Flag a run as driven on the platform LLM credential. Set-only
        (never cleared): a run ever billed managed stays flagged."""
        pool = await self._pool()
        await pool.execute(
            "UPDATE workflow_runs SET llm_managed = true WHERE run_id = $1", run_id
        )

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
    ) -> int:
        pool = await self._pool()
        seq = await pool.fetchval(
            "INSERT INTO node_executions"
            " (run_id, seq, tenant_id, node_id, node_kind, attempt, status,"
            "  wake_at, started_at)"
            " SELECT $1, nextval('node_exec_seq'), r.tenant_id, $2, $3, $4,"
            "        'started', $5, $6"
            " FROM workflow_runs r WHERE r.run_id = $1"
            " RETURNING seq",
            run_id,
            node_id,
            node_kind,
            attempt,
            wake_at,
            _now(),
        )
        if seq is None:
            raise RuntimeError(f"begin_execution for unknown run {run_id!r}")
        return int(seq)

    async def update_execution_attempt(self, run_id: str, seq: int, attempt: int) -> None:
        pool = await self._pool()
        await pool.execute(
            "UPDATE node_executions SET attempt = $3 WHERE run_id = $1 AND seq = $2",
            run_id,
            seq,
            attempt,
        )

    async def complete_execution(
        self,
        run_id: str,
        seq: int,
        *,
        status: ExecStatus,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        token_usage: dict[str, Any] | None = None,
        edge_fires: dict[str, int] | None = None,
    ) -> None:
        pool = await self._pool()
        now = _now()
        if edge_fires is None:
            await pool.execute(
                "UPDATE node_executions SET status = $3, outputs_json = $4,"
                " error = $5, token_usage_json = $6, finished_at = $7, wake_at = NULL"
                " WHERE run_id = $1 AND seq = $2",
                run_id,
                seq,
                status,
                json.dumps(outputs) if outputs is not None else None,
                error,
                json.dumps(token_usage) if token_usage is not None else None,
                now,
            )
            return
        # M10: one round trip for both the exec row and the run's
        # edge_fires cycle-cap counter, via a data-modifying CTE, instead
        # of a second network hop to set_edge_fires.
        await pool.execute(
            "WITH exec_upd AS ("
            " UPDATE node_executions SET status = $3, outputs_json = $4,"
            " error = $5, token_usage_json = $6, finished_at = $7, wake_at = NULL"
            " WHERE run_id = $1 AND seq = $2 RETURNING run_id"
            " )"
            " UPDATE workflow_runs SET edge_fires_json = $8, updated_at = $7"
            " WHERE run_id = $1",
            run_id,
            seq,
            status,
            json.dumps(outputs) if outputs is not None else None,
            error,
            json.dumps(token_usage) if token_usage is not None else None,
            now,
            json.dumps(edge_fires),
        )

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

    # -- action journal ------------------------------------------------

    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str
    ) -> None:
        pool = await self._pool()
        await pool.execute(
            "INSERT INTO action_journal"
            " (run_id, idem_key, exec_seq, action, status, result_json, created_at,"
            "  finished_at)"
            " VALUES ($1, $2, $3, $4, 'pending', NULL, $5, NULL)"
            " ON CONFLICT (run_id, idem_key) DO UPDATE SET"
            "  exec_seq = excluded.exec_seq, action = excluded.action,"
            "  status = 'pending', result_json = NULL,"
            "  created_at = excluded.created_at, finished_at = NULL",
            run_id,
            idem_key,
            exec_seq,
            action,
            _now(),
        )

    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: Literal["done", "failed"],
        result: dict[str, Any] | None = None,
    ) -> None:
        pool = await self._pool()
        await pool.execute(
            "UPDATE action_journal SET status = $3, result_json = $4, finished_at = $5"
            " WHERE run_id = $1 AND idem_key = $2",
            run_id,
            idem_key,
            status,
            json.dumps(result) if result is not None else None,
            _now(),
        )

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
        self, name: str, yaml: str, *, layout: dict[str, Any] | None = None
    ) -> None:
        pool = await self._pool()
        now = _now()
        await pool.execute(
            "INSERT INTO workflows (tenant_id, name, yaml, layout_json, created_at,"
            " updated_at) VALUES ($1, $2, $3, $4, $5, $5)"
            " ON CONFLICT (tenant_id, name) DO UPDATE SET"
            "  yaml = excluded.yaml,"
            "  layout_json = COALESCE(excluded.layout_json, workflows.layout_json),"
            "  updated_at = excluded.updated_at",
            self._write_tenant(),
            name,
            yaml,
            json.dumps(layout) if layout is not None else None,
            now,
        )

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
        pool = await self._pool()
        row = await pool.fetchval(
            "DELETE FROM workflows WHERE tenant_id = $1 AND name = $2 RETURNING name",
            self._write_tenant(),
            name,
        )
        return row is not None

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
