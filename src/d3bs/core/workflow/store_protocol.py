"""The workflow-store contract: row types + the backend Protocol.

Typing and plain dataclasses only — zero I/O, zero driver imports. The
SQLite backend (``store.py``, self-hosted default) and the Postgres
backend (``d3bs.hosted.store``, multi-tenant) both implement this
surface; a shared contract-test mixin runs against each.

Tenancy enters through exactly one seam: ``scoped(tenant_id)`` returns
a store view whose reads/writes are confined to that tenant. The
single-tenant SQLite backend returns itself (tenant ``"default"``);
the engine and API only ever see an already-scoped store.

Phase 2.1 (owner epoch + fires-as-rows): every run row carries an
``owner_epoch`` counter. Acquiring a run to drive (``acquire_run``)
atomically bumps it; every subsequent run-keyed WRITE this drive makes
must pass the epoch it acquired and is REJECTED — 0 rows affected,
``StaleOwnerError`` (``core.workflow.engine``) — the instant a later
acquirer bumps the counter again. At most one epoch's writes land;
older epochs are rejected at the store, by construction, not by
convention. Reads are unfenced (any epoch may read). See
``ARCHITECTURE.md`` §4 for the full invariant and ``engine.py``'s
``_acquire``/``StaleOwnerError`` handling for how the engine reacts to
being fenced (cancel tasks, tear down the workspace, write nothing
further, return).

Edge fires are rows (``edge_fires`` table / Protocol methods below),
one per (run_id, from_execution_seq, edge_index) — unique, so a replay
that re-derives the same fire is a harmless no-op insert. ``max_fires``
and "did this completed node's edges already fire" are both DERIVED by
counting/checking rows, never a heuristic over sibling timing.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

RunStatus = Literal["running", "parked", "done", "failed", "escalated", "cancelled"]
ExecStatus = Literal["started", "ok", "failed", "skipped", "escalated"]
# agent = LLM-backed (counts toward max_llm_calls); runner = non-LLM
# StageRunner ("builtin:*"); action / timer / human as in the schema.
NodeKind = Literal["agent", "runner", "action", "timer", "human"]

DEFAULT_TENANT = "default"

#: Statuses `acquire_run` may transition FROM. `execute()` (a fresh,
#: never-driven run) acquires from `("running",)` — `create_run`
#: defaults every new row to that status with `owner_epoch=0`, so the
#: CAS's epoch check alone fences a stray second `execute()` call.
#: `resume()` acquires from `("running", "parked")` — `"parked"` is the
#: ordinary wake path; `"running"` is crash-recovery (a process died
#: mid-drive, SQLite has no lease to have flipped the row back to
#: `"parked"`; hosted's reaper/`request_resume` already do that before
#: a worker ever calls `resume()`, so `"running"` there only matches a
#: row nothing has reclaimed yet). See the module docstring: this does
#: NOT prevent a second acquirer from succeeding while a first drive is
#: still live — it only prevents two acquirers from both winning the
#: SAME race. Safety against a live second driver comes from every
#: later WRITE being fenced by the epoch the acquire returned.
ACQUIRE_FROM_FRESH: tuple[RunStatus, ...] = ("running",)
ACQUIRE_FROM_RESUME: tuple[RunStatus, ...] = ("running", "parked")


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
    wake_at: datetime | None
    created_at: datetime
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT
    #: Hosted metering: the run was driven on the platform LLM
    #: credential (always False on the single-tenant SQLite backend).
    llm_managed: bool = False
    #: Phase 2.1: bumped by `acquire_run` every time some driver starts
    #: (or resumes) driving this run. Every run-keyed write this PR
    #: fences carries the epoch its driver acquired; a write against a
    #: run whose CURRENT epoch has since moved on is rejected.
    owner_epoch: int = 0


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
    source of truth; ``layout`` is the visual editor's position sidecar.

    PR 5.5: ``rev`` is the document's CURRENT revision number — bumped
    by ``put_workflow`` exactly when the stored ``yaml`` text changes
    (see that method's docstring); a layout-only save or a no-op PUT
    leaves it untouched. See ``RevisionRow``/``list_revisions``/
    ``get_revision`` for the append-only history this counts."""

    name: str
    yaml: str
    layout: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT
    rev: int = 1


@dataclass
class RevisionRow:
    """One saved revision of a workflow document (PR 5.5).

    ``list_revisions`` returns these WITHOUT ``yaml`` (``None`` —
    ``size_bytes`` is the cheap stand-in for a list view);
    ``get_revision`` populates it. Rows are append-only and immutable
    once written; ``SqliteWorkflowStore``/``PostgresWorkflowStore``
    prune to the newest ``D3BS_WORKFLOW_REVISIONS_KEEP`` (default 200)
    per workflow after each insert."""

    name: str
    rev: int
    created_at: datetime
    created_by: str | None
    message: str | None
    size_bytes: int
    yaml: str | None = None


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


@dataclass
class ScheduleRow:
    """A stored ``schedule`` trigger binding (PR 5.2) — the projection
    ``api/workflows.py``'s PUT keeps in sync with a workflow document's
    ``trigger: {type: schedule, ...}`` block, one row per (tenant,
    workflow). ``next_fire_at``/``last_fired_at``/``last_run_id`` are
    maintained by :meth:`WorkflowStore.claim_due_schedules` /
    :meth:`WorkflowStore.mark_schedule_run` — never written directly by
    ``sync_schedule`` past the initial computation."""

    workflow_name: str
    cron: str
    timezone: str
    next_fire_at: datetime | None
    last_fired_at: datetime | None
    last_run_id: str | None
    enabled: bool
    updated_at: datetime
    tenant_id: str = DEFAULT_TENANT


@dataclass(frozen=True)
class EdgeFire:
    """One edge that fired out of a specific completed node execution.

    ``edge_index`` is the position `WorkflowDoc.edges_from(node_id)`
    assigned this edge (stable per source node, per doc — matches the
    ``[idx]`` suffix the engine's in-memory ``edge_fires`` cap-tracking
    dict has always used). Persisted rows are unique on ``(run_id,
    from_execution_seq, edge_index)`` — a replay that re-derives the
    same fire is a harmless no-op (``ON CONFLICT DO NOTHING`` /
    ``INSERT OR IGNORE``), which is what makes replay structural rather
    than best-effort: "did node X's edge N already fire" is answered by
    a row lookup, not a heuristic over sibling execution timing.
    """

    edge_index: int
    to_node_id: str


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
    - Owner-epoch fencing (Phase 2.1): every run-keyed WRITE below
      takes an ``epoch`` kwarg and only applies if it still matches the
      run's CURRENT ``owner_epoch`` — otherwise it raises
      ``core.workflow.engine.StaleOwnerError`` and changes NOTHING (no
      partial write). Reads never take an epoch and are never fenced.
      ``acquire_run`` is the only way to move the epoch forward.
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
        #: which has no distributed lease columns. This is the DB-lease
        #: column pair (`owner_id`/`lease_expires_at`), NOT the engine
        #: `owner_epoch` — a fresh row always starts at epoch 0
        #: regardless of `lease_owner`; the dispatching worker's
        #: subsequent `engine.resume()` call is what acquires (bumps)
        #: the epoch, same as any other resume.
        lease_owner: str | None = None,
        lease_expires_at: datetime | None = None,
    ) -> None: ...
    async def get_run(self, run_id: str) -> RunRow | None: ...
    async def acquire_run(
        self,
        run_id: str,
        *,
        expected_epoch: int,
        allowed_statuses: Sequence[RunStatus],
    ) -> int | None:
        """CAS: iff the run's CURRENT status is one of
        ``allowed_statuses`` AND its current ``owner_epoch`` equals
        ``expected_epoch``, atomically bump ``owner_epoch`` by 1, set
        ``status='running'``, and return the new epoch. Otherwise
        (status not allowed, or the epoch has already moved on since
        the caller read it) changes nothing and returns ``None`` — the
        engine raises ``RunBusyError``. Single statement; no separate
        read-then-write race window."""
        ...
    async def set_run_status(
        self, run_id: str, status: RunStatus, *, reason: str | None = None, epoch: int
    ) -> None: ...
    async def refresh_run_wake(self, run_id: str, *, epoch: int) -> datetime | None: ...
    async def request_cancel(
        self, run_id: str, *, reason: str
    ) -> RunStatus | None:
        """PR 2.3: idempotently flag ``run_id`` for cooperative
        cancellation. Allowed while ``running`` or ``parked``; a no-op
        for a terminal run (returns ``None`` — the caller 404/409s).

        Deliberately NOT epoch-fenced (Phase 2.1): this is a
        control-plane write from the API, which never acquired an
        epoch and has no business knowing the current one — a cancel
        request must land regardless of who currently drives the run,
        the same way hosted's ``resume_requested_at``/``resume_force``
        ride along unconditionally. Safety here does not come from
        rejecting a stale writer (there is no "stale" concept for an
        intent flag); it comes from every WRITE the engine itself makes
        being fenced, plus the flag being read (``cancel_requested``,
        below — also unfenced, like every read) at cooperative
        checkpoints rather than acted on destructively by this call
        for a ``running`` row.

        A ``parked`` run has no driver to notice the flag, so this
        performs the terminal transition itself, atomically, in the
        SAME statement: ``status`` -> ``cancelled``, ``status_reason``
        -> ``reason``, ``wake_at`` -> ``NULL``. A ``running`` run only
        gets ``cancel_requested`` set; its own driver (or, in hosted
        mode, the worker's heartbeat) notices at its next poll point
        (``WorkflowEngine._refresh_cancel_flag``) and finalizes it
        through the normal fenced ``set_run_status`` path, using
        WHATEVER epoch that driver currently holds — so a cancel of a
        run that gets reaped and reclaimed between the request and the
        old driver noticing still finalizes under the NEW owner's
        epoch, not a stale one.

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
        epoch: int,
    ) -> int: ...
    async def update_execution_attempt(
        self, run_id: str, seq: int, attempt: int, *, epoch: int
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
        fires: Sequence[EdgeFire] | None = None,
        epoch: int,
    ) -> None:
        """``fires``, when given (even empty), persists the exec row AND
        every fired edge as ``edge_fires`` rows in the SAME call —
        "node completed + its fires" is one durable checkpoint, not two
        (M10, structurally: the fire rows ARE the max_fires counter,
        there is nothing left to lose on a crash between them and the
        exec row). ``None`` records no fires (a timer/action row that
        fired nothing, or a caller with nothing new to persist)."""
        ...
    async def list_executions(
        self, run_id: str, *, limit: int | None = None
    ) -> list[ExecRow]: ...
    async def frontier(self, run_id: str) -> list[ExecRow]: ...
    async def channels(self, run_id: str) -> dict[str, ExecRow]: ...
    async def counts(self, run_id: str) -> dict[str, int]: ...

    # -- human/approval node mailbox (PR 5.1) --------------------------
    #
    # A human node's `started` row's outputs_json IS its mailbox: the
    # engine seeds it with {prompt, choices} at node start
    # (`set_execution_outputs`, fenced — an ordinary engine write); a
    # person's decision lands via `submit_node_input`, UNFENCED like
    # `request_cancel` — it is a control-plane write from the API/CLI,
    # not a step of whichever drive currently owns the run's epoch, and
    # must land regardless of whether anything currently holds that
    # epoch (a parked run has no live driver at all). Never changes any
    # row's status; the engine's own resume path is what completes the
    # execution once a decision (or a timeout) is durably recorded.
    async def set_execution_outputs(
        self, run_id: str, seq: int, outputs: dict[str, Any], *, epoch: int
    ) -> None:
        """Fenced merge of ``outputs`` into a ``started`` row's mailbox —
        the engine seeding {prompt, choices} at a human node's start.
        A no-op if the row is not `started` (or the epoch is stale, in
        which case it raises ``StaleOwnerError`` like every other
        fenced write)."""
        ...
    async def submit_node_input(
        self, run_id: str, node_id: str, payload: dict[str, Any]
    ) -> ExecRow | None:
        """UNFENCED: atomically merge ``payload`` into the LATEST
        ``started`` row of kind ``human`` for ``node_id`` whose outputs
        lack a ``decision`` key, only while the run is currently
        ``parked``. Returns the updated row, or ``None`` if there is no
        such waiting row (unknown node/already decided/nothing waiting)
        or the run is not parked. Never changes any row's or the run's
        status — the caller (API/CLI) separately triggers a resume."""
        ...
    async def waiting_inputs(self, run_id: str) -> list[ExecRow]:
        """Every ``started`` row of kind ``human`` for this run whose
        outputs do not yet carry a ``decision`` — the open approval
        gates a caller can submit input to. Read-only, unfenced."""
        ...

    # -- edge fires (Phase 2.1: rows, not a JSON blob) -----------------
    async def edge_fire_counts(self, run_id: str) -> dict[str, int]:
        """Every edge that has ever fired in this run, aggregated to
        the SAME ``"<from>-><to>[<idx>]"`` key shape the engine's
        in-memory max_fires cache has always used — derived by
        ``COUNT(*) ... GROUP BY``, not read off a denormalized column.
        Loaded once per `_load()` to seed a resumed drive's cache."""
        ...
    async def fired_edge_indices(self, run_id: str, seq: int) -> set[int]:
        """Which of execution ``seq``'s OWN outgoing edges (by index)
        already have a fire row — the structural replacement for H8's
        "did something that looks like this edge's target already run"
        heuristic. A completed execution with an empty result here is
        exactly "completed but unfired": replay must (re-)fire it."""
        ...
    async def record_edge_fires(
        self, run_id: str, from_execution_seq: int, fires: Sequence[EdgeFire], *, epoch: int
    ) -> None:
        """Standalone fire-row insert for replay (`_replay_unfired_edges`
        fires edges for an ALREADY-completed execution — there is no
        exec-row write to bundle these with, unlike `complete_execution`).
        A no-op for an empty ``fires``."""
        ...
    async def stranded_fire_targets(self, run_id: str) -> set[str]:
        """``to_node_id``s with a durable fire row but no execution row
        of their own at a later seq — H8's residual crash window (found
        by PR #65's kill9 property tests): ``_fire_edges`` stages a
        fire and calls ``_schedule`` (creating the successor's task)
        BEFORE the source node's own ``complete_execution`` persists
        that fire row, so a crash between "fire row committed" and
        "successor's begin_execution committed" leaves a fire row whose
        consequence was never carried out. Structural, like
        ``fired_edge_indices``: one row lookup, not a heuristic over
        sibling timing. Terminal sentinels (``done``/``failed``/
        ``escalated``) never have execution rows and are excluded —
        their fire is resolved by the run's own terminal status write,
        not by scheduling anything."""
        ...

    # -- action journal ------------------------------------------------
    async def journal_begin(
        self, *, run_id: str, idem_key: str, exec_seq: int, action: str, epoch: int
    ) -> None: ...
    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: Literal["done", "failed"],
        result: dict[str, Any] | None = None,
        epoch: int,
    ) -> None: ...
    async def journal_get(self, run_id: str, idem_key: str) -> JournalRow | None: ...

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
        """Upsert a stored document; returns the resulting CURRENT rev
        (``WorkflowRow.rev`` after this call, also the newest row's
        ``rev`` in the revision history).

        A new revision is appended to the history ONLY when ``yaml``
        differs from what is currently stored — a layout-only save
        (``yaml`` unchanged) or a no-op re-PUT bumps neither ``rev``
        nor the history, keeping "save without editing" from spamming
        the log. ``created_by``/``message`` are recorded on the new
        revision when one IS appended (ignored otherwise). Every insert
        prunes that workflow's history to the newest
        ``D3BS_WORKFLOW_REVISIONS_KEEP`` (default 200, floor 1) rows —
        see ``RevisionRow``."""
        ...
    async def put_workflow_layout(self, name: str, layout: dict[str, Any]) -> bool: ...
    async def get_workflow(self, name: str) -> WorkflowRow | None: ...
    async def list_workflows(self) -> list[WorkflowRow]: ...
    async def delete_workflow(self, name: str) -> bool:
        """Deletes the document AND cascades its entire revision
        history (foreign key, both backends — see the ``workflow_revisions``
        table) AND its schedule binding, if any (PR 5.2)."""
        ...
    async def list_revisions(
        self, name: str, *, limit: int = 50, offset: int = 0
    ) -> list[RevisionRow]:
        """Newest-first history for ``name`` (``[]`` for an unknown or
        never-revised document) — no ``yaml`` body (see ``RevisionRow``)."""
        ...
    async def get_revision(self, name: str, rev: int) -> RevisionRow | None:
        """One revision, WITH its ``yaml`` body; ``None`` if ``name``/``rev``
        does not exist."""
        ...

    # -- schedule trigger bindings (PR 5.2) -----------------------------
    async def sync_schedule(
        self, name: str, *, cron: str, timezone: str, now: datetime
    ) -> ScheduleRow:
        """Upsert the schedule binding for workflow ``name``.

        Re-syncing with an IDENTICAL ``cron``/``timezone`` (the common
        case — every PUT of an unchanged document) keeps the existing
        ``next_fire_at`` untouched; a genuinely new binding, or one
        whose ``cron``/``timezone`` changed, recomputes it fresh from
        ``next_after(parse_cron(cron), now, tz)``. Atomic — no
        read-then-write race even under concurrent PUTs of the same
        workflow.
        """
        ...
    async def delete_schedule(self, name: str) -> bool: ...
    async def get_schedule(self, name: str) -> ScheduleRow | None: ...
    async def list_schedules(self) -> list[ScheduleRow]: ...
    async def claim_due_schedules(self, *, now: datetime, limit: int) -> list[ScheduleRow]:
        """Claim up to ``limit`` due, enabled schedules: read due rows,
        then per row a CAS ``UPDATE ... SET next_fire_at =
        next_after(cron, now, tz), last_fired_at = now WHERE ... AND
        next_fire_at = <value just read>`` — the winner's row updates
        (it fires), a loser (another concurrent claimer already moved
        it on) sees 0 rows and is silently dropped from the result.
        Misfire policy: however late a schedule is claimed, it fires
        ONCE and reschedules from ``now`` (not from its original
        ``next_fire_at``) — no catch-up storm after downtime. On the
        unscoped (root) hosted store this returns due rows across
        EVERY tenant, each carrying its own ``tenant_id`` — the
        worker's claim loop, mirroring ``hosted/lease.py``'s
        ``claim_due_runs``. A scoped store limits the scan to its own
        tenant."""
        ...
    async def mark_schedule_run(self, name: str, run_id: str) -> None:
        """Record the run a claimed schedule just started — informational
        only (``GET /api/workflows/{name}``'s ``schedule.last_run_id``),
        never epoch-fenced (this is not a run-keyed write)."""
        ...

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


# ---------------------------------------------------------------------------
# PR 3.5: TenantDirectory / ClaimableStore — the hosted-only surface `api/`
# needs beyond `WorkflowStore`. Before this PR, `api/{auth,app,workflows,
# webhooks_tenant}.py` reached past the store entirely — `await
# request.app.state.base_store._pool()` — and ran raw SQL / handed the
# asyncpg pool to `hosted.tenants.verify_token`. That made `api/` a second,
# untyped consumer of Postgres internals alongside `hosted/store.py` itself,
# defeating the whole point of a store Protocol: a backend swap (or a
# reviewer asking "what does the API actually touch in Postgres?") had to
# read raw SQL scattered across four files instead of one contract.
#
# These two Protocols name exactly that surface. `hosted/store.py`'s
# `PostgresWorkflowStore` implements both (alongside `WorkflowStore`) so
# `app.state.base_store` satisfies all three at once; `app.state.
# tenant_directory` is set to the SAME object — a separate attribute only
# because `TenantDirectory` is meaningfully unscoped-tenant (it looks
# tenants UP, `ClaimableStore`/`WorkflowStore` operate WITHIN one). The
# single-tenant SQLite backend (`d3bs web`) implements neither — `d3bs web`
# never sets `app.state.tenant_directory` and every route that needs one is
# `_serve_mode`-gated first (see `api/auth.py`, `api/webhooks_tenant.py`).
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VerifiedPrincipal:
    """A verified tenant API key — ``hosted.tenants.VerifiedKey`` renamed
    or by any other name; kept as its own type here (rather than importing
    ``hosted.tenants``) so this module stays "zero I/O, zero driver
    imports" per its own docstring."""

    tenant_id: str
    tenant_name: str
    key_id: str


@dataclass(frozen=True)
class TenantLookup:
    """Just enough to answer "does this webhook token belong to a live
    tenant?" (``api/webhooks_tenant.py``'s first check) without handing
    the caller a row or a pool."""

    tenant_id: str
    status: str


@dataclass(frozen=True)
class WebhookBinding:
    """One ``webhook_bindings`` projection row: which workflow a
    ``(tenant, provider)`` event fans out to, and the event-type filter
    (``[]`` = unfiltered, every event of that provider matches)."""

    workflow_name: str
    events: list[str] = field(default_factory=list)


@runtime_checkable
class TenantDirectory(Protocol):
    """Tenant lookups the API needs OUTSIDE any one tenant's scope —
    authenticating a bearer token and resolving a webhook URL's token,
    neither of which has a tenant to scope a ``WorkflowStore.scoped()``
    view to yet (that is exactly what these calls resolve)."""

    async def verify_token(self, token: str) -> VerifiedPrincipal | None:
        """Full tenant-API-key verification: parse → lookup → constant-
        time hash compare → tenant must be active, key not revoked.
        ``None`` on ANY failure (unknown key, revoked, wrong secret,
        suspended tenant) — the caller doesn't get to tell which."""
        ...

    async def get_tenant_by_webhook_token(self, token: str) -> TenantLookup | None:
        """Resolve a webhook ingress URL's ``{tenant_token}`` segment.
        ``None`` for an unknown token — the caller 404s, identically to a
        suspended tenant (constant-shape; see ``api/webhooks_tenant.py``)."""
        ...

    async def webhook_token_for_tenant(self, tenant_id: str) -> str | None:
        """The tenant's own webhook endpoint token (for building the
        ``webhook_url`` field on ``GET /api/workflows/{name}``)."""
        ...


@runtime_checkable
class ClaimableStore(Protocol):
    """Hosted-only operations ``api/`` performs WITHIN one tenant's scope,
    beyond plain ``WorkflowStore`` CRUD: run leasing/resume control and the
    webhook-bindings projection. Named for the run-claiming machinery
    (``request_resume``/``run_is_leased``) that anchors the surface, even
    though the webhook-binding methods below aren't claim-related — they
    are the other half of "what api/ used to reach `_pool()` for"."""

    async def run_is_leased(self, run_id: str) -> bool:
        """Whether a worker currently holds this run's lease — the API's
        "live" indicator (``GET /api/runs``, distinct from the run's own
        ``status``: a crashed worker leaves a run 'running' with no live
        driver, and the UI must not offer a Resume button for one that
        actually still is)."""
        ...

    async def request_resume(self, run_id: str, *, force: bool) -> bool:
        """Nudge a parked/orphaned run back onto the claim-due path
        (``POST /api/runs/{id}/resume``). ``force`` skips the "is it
        actually stuck" checks. Returns whether the run was found."""
        ...

    async def sync_webhook_binding(
        self, tenant_id: str, *, provider: str, workflow_name: str, events: list[str]
    ) -> None:
        """Upsert ``(tenant_id, provider, workflow_name) -> events`` AND
        drop any stale binding for the same ``(tenant_id, workflow_name)``
        under a DIFFERENT provider (a doc's trigger provider changed) — one
        call, matching ``PUT /api/workflows/{name}``'s previous two raw
        statements exactly."""
        ...

    async def delete_webhook_binding(self, tenant_id: str, workflow_name: str) -> None:
        """Drop every binding for ``(tenant_id, workflow_name)`` —
        called when a stored doc's trigger moves off ``webhook`` entirely,
        or the document itself is deleted."""
        ...

    async def list_webhook_bindings(
        self, tenant_id: str, provider: str
    ) -> list[WebhookBinding]:
        """Every binding a verified ``(tenant_id, provider)`` webhook
        delivery must fan out to (``api/webhooks_tenant.py``'s step 5)."""
        ...
