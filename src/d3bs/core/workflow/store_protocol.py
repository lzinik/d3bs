"""The workflow-store contract: row types + the backend Protocol.

Typing and plain dataclasses only — zero I/O, zero driver imports. The
SQLite backend (``store.py``, self-hosted default) and the Postgres
backend (``d3bs.hosted.store``, multi-tenant) both implement this
surface; a shared contract-test mixin runs against each.

Tenancy enters through exactly one seam: ``scoped(tenant_id)`` returns
a store view whose reads/writes are confined to that tenant. The
single-tenant SQLite backend returns itself (tenant ``"default"``);
the engine and API only ever see an already-scoped store.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

RunStatus = Literal["running", "parked", "done", "failed", "escalated", "cancelled"]
ExecStatus = Literal["started", "ok", "failed", "skipped", "escalated"]
# agent = LLM-backed (counts toward max_llm_calls); runner = non-LLM
# StageRunner ("builtin:*"); action / timer as in the schema.
NodeKind = Literal["agent", "runner", "action", "timer"]

DEFAULT_TENANT = "default"


class StoreError(RuntimeError):
    """Base class for store-lifecycle errors shared across backends."""


class StoreClosedError(StoreError):
    """Raised by any call on a store instance after ``close()`` (M12).

    A store instance is single-use: once closed it never transparently
    reopens its connection/pool — an orphan task that still holds a
    reference after shutdown gets a clear error instead of silently
    resurrecting a closed database."""


def parse_dt(value: datetime | str | None) -> datetime | None:
    """Timestamps arrive as ISO text from SQLite and as ``datetime``
    from Postgres drivers; normalize either."""
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(value) if value else None


@dataclass
class RunRow:
    run_id: str
    workflow_name: str
    doc_json: str
    trigger: dict[str, Any]
    status: RunStatus
    status_reason: str | None
    edge_fires: dict[str, int]
    wake_at: datetime | None
    created_at: datetime
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT
    #: Hosted metering: the run was driven on the platform LLM
    #: credential (always False on the single-tenant SQLite backend).
    llm_managed: bool = False


@dataclass
class ExecRow:
    run_id: str
    seq: int
    node_id: str
    node_kind: NodeKind
    attempt: int
    status: ExecStatus
    wake_at: datetime | None
    started_at: datetime
    finished_at: datetime | None
    outputs: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    token_usage: dict[str, Any] | None = None


@dataclass
class WorkflowRow:
    """A stored (user-authored) workflow document. ``yaml`` is the
    source of truth; ``layout`` is the visual editor's position sidecar."""

    name: str
    yaml: str
    layout: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT


@dataclass
class JournalRow:
    run_id: str
    idem_key: str
    exec_seq: int
    action: str
    status: Literal["pending", "done", "failed"]
    result: dict[str, Any] | None


@dataclass
class AgentRow:
    """A stored (user-authored or customized-builtin) agent definition.

    Stored agents are **complete specs**, not sparse overlays: the UI
    loads the full builtin before customizing, so a row is
    self-sufficient. A row whose ``name`` matches a builtin *shadows*
    it (delete = revert to builtin); ``parameters`` are always derived
    from the Jinja template, never stored."""

    name: str
    description: str
    prompt_template: str
    model: str | None
    tools: list[str]
    max_iterations: int | None
    timeout_seconds: float | None
    hooks: dict[str, Any]
    created_at: datetime
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT


@runtime_checkable
class WorkflowStore(Protocol):
    """The store surface the engine, scheduler, API, and CLI consume.

    Correctness contract every backend must honor (the engine's
    exactly-once design rests on it):

    - Every method call is durably committed when it returns — no
      implicit transactions batching calls together. In particular a
      ``journal_begin`` row must be visible to other connections
      BEFORE the caller performs the journaled side effect.
    - ``begin_execution`` seqs are monotonically increasing per run
      (gaps are fine; reuse is not).
    - ``set_run_status`` clears ``wake_at`` unless the status is
      ``parked``.
    """

    # -- lifecycle -----------------------------------------------------
    async def init(self) -> None: ...
    async def close(self) -> None: ...

    # -- runs ----------------------------------------------------------
    async def create_run(
        self,
        *,
        run_id: str,
        workflow_name: str,
        doc_json: str,
        trigger: dict[str, Any],
        created_at: datetime | None = None,
        #: Hosted-only (H11): create the row already 'parked',
        #: wake_at=now() instead of 'running' — for a caller that will
        #: never drive it locally (a worker's claim-due loop will).
        #: The SQLite backend accepts and honors it too, for Protocol
        #: parity; single-tenant `d3bs web` has no caller that needs it.
        start_parked: bool = False,
        #: Hosted-only (H11/C3): stamp a lease in the SAME insert, for
        #: a caller (the dispatching worker) that already owns it and
        #: is about to drive it via `engine.resume`. No-op on SQLite,
        #: which has no distributed lease columns.
        lease_owner: str | None = None,
        lease_expires_at: datetime | None = None,
    ) -> None: ...
    async def get_run(self, run_id: str) -> RunRow | None: ...
    async def set_run_status(
        self, run_id: str, status: RunStatus, *, reason: str | None = None
    ) -> None: ...
    async def set_edge_fires(self, run_id: str, fires: dict[str, int]) -> None: ...
    async def refresh_run_wake(self, run_id: str) -> datetime | None: ...
    async def request_cancel(
        self, run_id: str, *, reason: str
    ) -> RunStatus | None:
        """PR 2.3: idempotently flag ``run_id`` for cooperative
        cancellation. Allowed while ``running`` or ``parked``; a no-op
        for a terminal run (returns ``None`` — the caller 404/409s).

        A ``parked`` run has no driver to notice the flag, so this
        performs the terminal transition itself, atomically, in the
        SAME statement: ``status`` -> ``cancelled``, ``status_reason``
        -> ``reason``, ``wake_at`` -> ``NULL``. A ``running`` run only
        gets ``cancel_requested`` set; its own driver (or, in hosted
        mode, the worker's heartbeat) notices at its next poll point
        (``WorkflowEngine._refresh_cancel_flag``) and finalizes it.

        Returns the run's status immediately AFTER this call: usually
        the status that already stood (``running``) or ``cancelled``
        for the immediate-parked case; ``None`` if the run was already
        terminal (nothing changed). Racing a claim between the
        caller's own status read and this call is safe — the CASE
        expression evaluates against the row's CURRENT status at
        write time, not whatever the caller last observed.
        """
        ...
    async def cancel_requested(self, run_id: str) -> bool:
        """PR 2.3: read-only poll of the durable cancel flag — cheap,
        used by the engine's cooperative checkpoints and (in hosted
        mode) the worker's heartbeat loop. ``False`` for an unknown
        run id."""
        ...
    async def list_runs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: RunStatus | None = None,
        workflow: str | None = None,
    ) -> list[RunRow]: ...
    async def run_status_counts(self) -> dict[str, int]: ...
    async def list_due(self, *, now: datetime) -> list[RunRow]: ...
    async def list_parked(self) -> list[RunRow]: ...

    # -- node executions ----------------------------------------------
    async def begin_execution(
        self,
        *,
        run_id: str,
        node_id: str,
        node_kind: NodeKind,
        attempt: int = 1,
        wake_at: datetime | None = None,
    ) -> int: ...
    async def update_execution_attempt(
        self, run_id: str, seq: int, attempt: int
    ) -> None: ...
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
        """``edge_fires``, when given, is persisted to the run row in the
        SAME call (M10) — the max_fires cycle cap otherwise only synced
        at park/finalize, so a crash mid-drive silently reset it. ``None``
        (the default) skips that write entirely."""
        ...
    async def list_executions(
        self, run_id: str, *, limit: int | None = None
    ) -> list[ExecRow]: ...
    async def frontier(self, run_id: str) -> list[ExecRow]: ...
    async def channels(self, run_id: str) -> dict[str, ExecRow]: ...
    async def counts(self, run_id: str) -> dict[str, int]: ...

    # -- action journal ------------------------------------------------
    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str
    ) -> None: ...
    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: Literal["done", "failed"],
        result: dict[str, Any] | None = None,
    ) -> None: ...
    async def journal_get(self, run_id: str, idem_key: str) -> JournalRow | None: ...

    # -- workflow documents (web CRUD) ---------------------------------
    async def put_workflow(
        self, name: str, yaml: str, *, layout: dict[str, Any] | None = None
    ) -> None: ...
    async def put_workflow_layout(self, name: str, layout: dict[str, Any]) -> bool: ...
    async def get_workflow(self, name: str) -> WorkflowRow | None: ...
    async def list_workflows(self) -> list[WorkflowRow]: ...
    async def delete_workflow(self, name: str) -> bool: ...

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
    ) -> None: ...
    async def get_agent(self, name: str) -> AgentRow | None: ...
    async def list_agents(self) -> list[AgentRow]: ...
    async def delete_agent(self, name: str) -> bool: ...

    # -- usage metering ------------------------------------------------
    async def usage_summary(
        self, *, since: datetime, until: datetime
    ) -> dict[str, Any]:
        """Token totals + managed split + by_workflow + by_day over the
        window (see the API's /api/usage for the exact shape)."""
        ...

    # -- tenancy seam --------------------------------------------------
    def scoped(self, tenant_id: str) -> WorkflowStore: ...
