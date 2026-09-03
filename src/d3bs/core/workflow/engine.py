"""The workflow engine: ready-set graph execution with durable checkpoints.

Semantics (see the Phase 1 plan and docs/platform-roadmap.md §3-4):

- **OR-join with coalescing** — a node runs whenever an incoming edge
  fires; a fire targeting a node that is already queued-or-running is
  dropped (``node.skip reason=coalesced``). Sequential re-entry (cycles)
  is unaffected.
- **Fan-out** — with ``edge_mode="all"`` every true edge fires and the
  branches run concurrently under a semaphore; ``"first"`` gives switch
  semantics (first true edge in doc order wins).
- **Failed/escalated nodes still get their edges evaluated** — that is
  what makes ``validate --failed--> implement`` a real feedback edge. An
  unrouted terminal-status node, once nothing else is runnable and no
  timers are open, ends the run with that status; an unrouted ``ok`` node
  in the same position fails the run loudly (``stalled``).
- **Timers park the run** — no in-process sleeping. The timer's
  ``started`` row keeps its ``wake_at``; when no runnable work remains but
  open timers exist the run parks and ``execute()`` returns. ``resume()``
  (or the WakeScheduler) completes due timers and continues.
- **Limits are hard** — max_node_executions / max_duration /
  max_llm_calls (agent-backed attempts only); breach terminates the run
  ``escalated`` with reason ``limit_breached:<which>``.
- **Workspace never survives park or crash** — the live ``Sandbox``
  handle exists only in run-local memory; the engine's ``finally``
  destroys any live workspace at park or terminal.
- **Cancel is cooperative and durable** (PR 2.3) — a ``cancel_requested``
  store flag, polled at the top of ``_schedule`` (refuse to schedule),
  after every node completion in ``_drive``, and at the top of
  ``resume()`` (a parked-then-cancelled run must not resume). A parked
  run with no driver is cancelled immediately, in the same statement
  that sets the flag; a running run's own driver notices at its next
  checkpoint, cancels in-flight node tasks, fails any journal row left
  ``pending`` with reason ``cancelled``, tears down the workspace, and
  writes terminal status ``cancelled``.

Vendor cleanliness: agent nodes execute through the injected
``StageRunner`` callable (``core.pipeline`` type). This module must not
import ``claude_agent_sdk`` — see ``tests/unit/test_workflow_import_clean.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Any

from ..config import DevflowConfig
from ..log import log_event
from ..pipeline import StageResult, StageRunner, StageSpec
from ..sandbox import Sandbox
from .actions import (
    ActionContext,
    ActionError,
    ActionEscalation,
    ActionRegistry,
    Idempotency,
    ProviderRouter,
)
from .conditions import ConditionError, evaluate_condition
from .refs import WorkflowRefError, resolve_structure
from .schema import (
    TERMINAL_SENTINELS,
    NodeSpec,
    WorkflowDoc,
    parse_duration,
)
from .store_protocol import ExecRow, NodeKind, RunRow, WorkflowStore

_log = logging.getLogger(__name__)

# M1: wall-clock backstop for one condition evaluation, run in a worker
# thread by `_fire_edges`/`_eval_condition` — a backstop for whatever the
# sandbox's own binop/range guards (conditions.py) don't anticipate, not
# the primary defense (cancelling the awaiting task does not stop a
# wedged OS thread; the guards are what keep it from wedging).
_CONDITION_TIMEOUT_SECONDS = 2.0


def _freeze_for_condition(value: Any) -> Any:
    """Recursively wrap ``value`` in read-only containers for condition
    evaluation ONLY (M1). ``ImmutableSandboxedEnvironment`` already blocks
    known-mutable method calls (``dict.update`` etc.) from inside the
    template; this is defense in depth in case that allowlist ever has a
    gap. Deliberately NOT applied to ``_RunState.ctx()`` itself — that
    context also feeds ``resolve_structure`` (node ``inputs:``/``with:``),
    which type-checks via ``isinstance(x, dict)``, so a bare
    ``MappingProxyType``/``tuple`` there would silently break every
    ``$trigger``/``$nodes``/``$run`` reference in node parameters.
    """
    if isinstance(value, dict):
        return MappingProxyType({k: _freeze_for_condition(v) for k, v in value.items()})
    if isinstance(value, list):
        return tuple(_freeze_for_condition(v) for v in value)
    return value


class WorkflowEngineError(RuntimeError):
    """Engine-level failure (bad run id, terminal run, invalid stored doc)."""


class SecretResolutionError(Exception):
    """A ``${secret:KEY}``/``${VAR}`` reference inside a node's ``with:``
    could not be resolved at action-bind time (H5) — unknown kind for
    this runtime, no resolver configured, or the key/var is unset. The
    node ends ``failed`` with this as its error; never journaled,
    logged, or otherwise persisted with the reference's raw text beyond
    that error string (which never contains a resolved VALUE — only
    the reference itself)."""


#: Bind-time reference token: matches whichever of ``SECRET_REF`` /
#: ``config._ENV_PATTERN`` the leaf uses, in one pass so a leaf mixing
#: literal text with (embedded) refs resolves like ``$trigger``
#: embedding does (``refs._EMBED_RE``). Named groups so the resolver
#: below can tell which kind matched without re-testing each pattern;
#: kept in sync with ``SECRET_REF``/``_ENV_PATTERN`` by a test
#: (``test_workflow_engine.py``) asserting every string either regex
#: matches is also matched here.
_BIND_REF_RE = re.compile(
    r"\$\{secret:(?P<skey>[A-Za-z0-9_.\-]+)\}"
    r"|\$\{(?P<ename>[A-Za-z_][A-Za-z0-9_]*)(?::-(?P<edefault>[^}]*))?\}"
)


#: PR 2.3: status_reason written when the ENGINE (not the API/CLI
#: handling the cancel request directly) is the one performing the
#: terminal transition — i.e. it noticed `cancel_requested` at one of
#: its own cooperative checkpoints rather than the request landing on
#: an already-parked run with no driver. See `WorkflowStore.request_cancel`
#: for the immediate-parked case's own reason text (caller-supplied).
_CANCEL_REASON_DRIVER = "cancelled:driver"


class RunBusyError(WorkflowEngineError):
    """A second concurrent ``execute``/``resume`` of the same run was
    rejected by this engine instance (H10): an in-memory per-engine set
    of active run ids is the guard — sufficient for web mode, where the
    SQLite backend is single-writer and one process owns the engine."""


class Clock:
    """Injectable time source — tests swap in a fake."""

    def now(self) -> datetime:
        return datetime.now(UTC)

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


# (agent_name, resolved_params) -> AgentSpec-like object accepted by the
# injected StageRunner. Typed as Any to keep this module free of any
# import path that leads to the SDK.
AgentResolver = Callable[[str, dict[str, Any]], Any]

#: (kind, key) -> value. kind is "secret" (``${secret:KEY}``) or "env"
#: (``${VAR}``); the runtime wiring (``workflow_runtime.py`` for
#: web/CLI, ``tenant_runtime.py`` for hosted) decides which kind(s) it
#: answers and how (credential-store lookup vs. ``os.environ``),
#: raising ``SecretResolutionError`` for an unknown kind or a
#: key/var it cannot resolve. ``None`` (the default) means this
#: runtime has no resolver configured at all — any reference then
#: fails the node with a clear error instead of a confusing one from
#: deeper in the action.
SecretResolver = Callable[[str, str], Awaitable[str]]


async def _resolve_bind_refs(value: Any, resolver: SecretResolver | None) -> Any:
    """Recursively resolve ``${secret:KEY}``/``${VAR}`` leaves of a
    node's ``with:`` structure against ``resolver`` — BEFORE
    ``refs.resolve_structure`` runs (H5).

    Deliberately ordered before ``resolve_structure``, not after, for
    two reasons: (1) ``refs._resolve_ref`` treats ANY string starting
    with ``$`` as an attempted ``$trigger``/``$nodes``/``$run`` path
    and raises on a near-miss — ``${...}`` would be rejected as a typo
    before this module ever got a chance to resolve it; (2) resolving
    only the document's OWN authored text (never the output of
    ``resolve_structure``) means a value that flows in from
    ``$trigger`` — i.e. attacker-controlled webhook payload data —
    can never be mistaken for a secret/env reference and trigger a
    resolve; only literal ``${...}`` text the workflow's author wrote
    can. Supports the same "whole-leaf or embedded" shape ``$trigger``
    embedding does, matching what the old whole-document substitution
    effectively allowed (a ref could sit next to literal text, e.g.
    ``"Bearer ${secret:TOKEN}"``).
    """
    if isinstance(value, str):
        return await _resolve_bind_refs_leaf(value, resolver)
    if isinstance(value, dict):
        return {k: await _resolve_bind_refs(v, resolver) for k, v in value.items()}
    if isinstance(value, list):
        return [await _resolve_bind_refs(v, resolver) for v in value]
    return value


async def _resolve_bind_refs_leaf(text: str, resolver: SecretResolver | None) -> str:
    matches = list(_BIND_REF_RE.finditer(text))
    if not matches:
        return text
    if resolver is None:
        raise SecretResolutionError(
            "workflow references a secret/environment value but this "
            "runtime has no secret resolver configured"
        )
    parts: list[str] = []
    last = 0
    for m in matches:
        parts.append(text[last : m.start()])
        if m.group("skey") is not None:
            value = await resolver("secret", m.group("skey"))
        else:
            name = m.group("ename")
            default = m.group("edefault")
            try:
                value = await resolver("env", name)
            except SecretResolutionError:
                if default is None:
                    raise
                value = default
        parts.append(value)
        last = m.end()
    parts.append(text[last:])
    return "".join(parts)


class _IssueTracker:
    """M13: a mutable out-parameter ``_execute_action`` flips to True the
    instant an action's side effect is ISSUED (its journal ``pending``
    row is durably written, right before the registry call). A plain
    return value can't carry this past a cancellation — the coroutine
    that would return it is the one being aborted — so ``_execute_once``
    passes one in and reads it back after the fact, cancelled or not."""

    __slots__ = ("value",)

    def __init__(self) -> None:
        self.value = False


@dataclass
class RunHandle:
    run_id: str
    status: str  # done | failed | escalated | parked | cancelled
    reason: str | None = None
    wake_at: datetime | None = None


@dataclass
class _RunState:
    """Everything mutable about one execute()/resume() drive."""

    run: RunRow
    doc: WorkflowDoc
    trigger: dict[str, Any]
    channels: dict[str, dict[str, Any]]
    edge_fires: dict[str, int]
    exec_count: int
    llm_calls: int
    resumed: bool = False
    shared_state: dict[str, Any] = field(default_factory=dict)
    active: set[str] = field(default_factory=set)  # queued-or-running node ids
    tasks: set[asyncio.Task[None]] = field(default_factory=set)
    open_timers: int = 0
    terminal: tuple[str, str | None] | None = None  # (status, reason)
    # last unrouted failed/escalated node: (node_id, status, error)
    unrouted_failure: tuple[str, str, str | None] | None = None
    stalled_node: str | None = None
    # H7: set the instant an external CancelledError reaches _drive, so
    # _schedule refuses any further work even from node tasks that are
    # still unwinding when cancellation is being handled.
    cancelled: bool = False
    # PR 2.3: cached result of the last `cancel_requested` store poll —
    # `_schedule` reads this (cheap, in-memory) rather than hitting the
    # store on every one of a fan-out's back-to-back calls; refreshed at
    # each cooperative checkpoint (`_refresh_cancel_flag`).
    cancel_requested: bool = False

    def set_terminal(self, status: str, reason: str | None) -> None:
        """First terminal wins — later signals never overwrite it."""
        if self.terminal is None:
            self.terminal = (status, reason)

    @property
    def deadline(self) -> datetime:
        return self.run.created_at + timedelta(
            seconds=parse_duration(self.doc.limits.max_duration)
        )

    def ctx(self) -> dict[str, Any]:
        return {
            "trigger": self.trigger,
            "nodes": self.channels,
            "run": {
                "id": self.run.run_id,
                "workflow": self.doc.workflow,
                "started_at": self.run.created_at.isoformat(),
            },
        }


def _node_kind(node: NodeSpec) -> NodeKind:
    if node.type == "agent":
        return "agent" if node.agent else "runner"
    return node.type  # action | timer


async def start_run(
    store: WorkflowStore,
    doc: WorkflowDoc,
    trigger: dict[str, Any],
    *,
    created_at: datetime | None = None,
) -> str:
    """Validate required inputs and create the run row.

    Module-level so a hosted API process can create runs (synchronously,
    preserving the run_id-in-202 contract) without assembling a full
    engine — execution happens wherever the run is later claimed.
    """
    missing = [k for k in doc.trigger.required_inputs() if k not in trigger]
    if missing:
        raise WorkflowEngineError(
            f"missing required trigger inputs: {missing} "
            f"(workflow {doc.workflow!r})"
        )
    payload = {**doc.trigger.defaults(), **trigger}
    run_id = uuid.uuid4().hex
    await store.create_run(
        run_id=run_id,
        workflow_name=doc.workflow,
        doc_json=doc.model_dump_json(by_alias=True),
        trigger=payload,
        created_at=created_at,
    )
    return run_id


class WorkflowEngine:
    def __init__(
        self,
        *,
        store: WorkflowStore,
        registry: ActionRegistry,
        stage_runner: StageRunner,
        agent_resolver: AgentResolver,
        sandbox_factory: Callable[[], Sandbox],
        providers: dict[str, Any] | None = None,
        config: DevflowConfig | None = None,
        clock: Clock | None = None,
        max_concurrency: int = 4,
        secret_resolver: SecretResolver | None = None,
    ) -> None:
        self._store = store
        self._registry = registry
        self._stage_runner = stage_runner
        self._agent_resolver = agent_resolver
        self._sandbox_factory = sandbox_factory
        self._providers = providers or {}
        self._config = config or DevflowConfig()
        self._clock = clock or Clock()
        self._router = ProviderRouter(self._providers, self._config)
        self._semaphore = asyncio.Semaphore(max_concurrency)
        # H5: injectable (kind, key) -> value resolver for ${secret:KEY}/
        # ${VAR} references inside a node's `with:` — called per action
        # leaf in `_execute_action`, never at doc load/parse time. None
        # is a valid runtime (no such runtime feature configured); a
        # document that references one anyway fails that node loudly
        # (SecretResolutionError) rather than silently.
        self._secret_resolver = secret_resolver
        # H10: run ids currently inside execute()/resume() on THIS engine
        # instance — guards against a second concurrent drive of the same
        # run in one process (e.g. a UI resume racing the wake scheduler).
        self._active_runs: set[str] = set()

    # ------------------------------------------------------------------
    #  Public API
    # ------------------------------------------------------------------

    async def start_run(self, doc: WorkflowDoc, trigger: dict[str, Any]) -> str:
        return await start_run(self._store, doc, trigger, created_at=self._clock.now())

    async def execute(self, run_id: str) -> RunHandle:
        """Drive a fresh run until terminal or parked."""
        self._claim_active(run_id)
        try:
            rs = await self._load(run_id)
            log_event(
                _log, logging.INFO, "workflow.start",
                run_id=run_id, workflow=rs.doc.workflow,
            )
            assert rs.doc.start is not None
            self._schedule(rs, rs.doc.start)
            return await self._drive(rs)
        finally:
            self._release_active(run_id)

    async def resume(self, run_id: str, *, force: bool = False) -> RunHandle:
        """Resume a running/parked run from its durable state."""
        self._claim_active(run_id)
        try:
            rs = await self._load(run_id)
            rs.resumed = True
            if rs.run.status not in ("running", "parked"):
                raise WorkflowEngineError(
                    f"run {run_id} is terminal ({rs.run.status}); nothing to resume"
                )
            # PR 2.3: a parked-then-cancelled run must not resume — a
            # cancel request can land on a 'parked' row and race a
            # worker's claim (which flips it to 'running' via a bare
            # UPDATE, bypassing this method) before the request's own
            # atomic parked->cancelled transition applies. Checking here,
            # before any real work, catches that race unconditionally.
            if await self._refresh_cancel_flag(rs):
                return await self._finalize(rs, "cancelled", _CANCEL_REASON_DRIVER)
            if self._clock.now() > rs.deadline:
                return await self._finalize(
                    rs, "escalated", "limit_breached:max_duration"
                )
            await self._store.set_run_status(run_id, "running")
            log_event(_log, logging.INFO, "run.resumed", run_id=run_id, force=force)

            frontier = await self._store.frontier(run_id)
            scheduled_any = False
            # Nodes _resume_frontier_row completed IN-LINE this call (a
            # due timer, or an action adopted `done` from its journal) —
            # their edges were already fired live, correctly, just now.
            # Replay must not re-examine them: it reads `channels()`
            # AFTER this loop, so a live-fired node is indistinguishable
            # from one that crashed unfired in a PREVIOUS process unless
            # excluded explicitly — reprocessing it would double the
            # edge_fires count for its outgoing edges (the target itself
            # stays safe via the `active` coalescing guard, but the
            # max_fires counter would still inflate).
            fired_live: set[str] = set()
            for row in frontier:
                scheduled_any |= await self._resume_frontier_row(
                    rs, row, force=force, fired_live=fired_live
                )
            if not scheduled_any and rs.open_timers == 0 and rs.terminal is None:
                counts = await self._store.counts(run_id)
                if counts["node_executions"] == 0:
                    # Crash window zero: the driver died between creating
                    # the run and starting its first node (seen via the
                    # hosted reaper; `d3bs web` can hit it too). Begin from
                    # the top — nothing has happened, so this is exactly
                    # `execute`.
                    assert rs.doc.start is not None
                    self._schedule(rs, rs.doc.start)
            # H8: always replay, regardless of whether the frontier loop
            # scheduled anything or timers are still open elsewhere in the
            # graph — a completed node's successors may never have been
            # scheduled (crash between complete_execution and
            # begin_execution). The seq guard inside
            # _replay_unfired_edges is what prevents duplicate fires into
            # a target that already ran, including one still in this
            # frontier; it is a no-op when nothing has executed yet.
            if rs.terminal is None:
                await self._replay_unfired_edges(rs, skip_nodes=fired_live)
            return await self._drive(rs)
        finally:
            self._release_active(run_id)

    def _claim_active(self, run_id: str) -> None:
        if run_id in self._active_runs:
            raise RunBusyError(
                f"run {run_id} is already being driven by this process"
            )
        self._active_runs.add(run_id)

    def _release_active(self, run_id: str) -> None:
        self._active_runs.discard(run_id)

    # ------------------------------------------------------------------
    #  Loading
    # ------------------------------------------------------------------

    async def _load(self, run_id: str) -> _RunState:
        run = await self._store.get_run(run_id)
        if run is None:
            raise WorkflowEngineError(f"unknown run {run_id!r}")
        try:
            doc = WorkflowDoc.model_validate(json.loads(run.doc_json))
        except Exception as e:
            await self._store.set_run_status(
                run_id, "failed", reason=f"doc invalid on resume: {e}"
            )
            raise WorkflowEngineError(
                f"run {run_id}: stored document no longer validates: {e}"
            ) from e
        channels: dict[str, dict[str, Any]] = {
            n.id: {"status": "pending", "outputs": {}, "error": None} for n in doc.nodes
        }
        stored = await self._store.channels(run_id)
        for node_id, row in stored.items():
            channels[node_id] = {
                "status": row.status,
                "outputs": row.outputs,
                "error": row.error,
            }
        counts = await self._store.counts(run_id)
        rs = _RunState(
            run=run,
            doc=doc,
            trigger=run.trigger,
            channels=channels,
            edge_fires=dict(run.edge_fires),
            exec_count=counts["node_executions"],
            llm_calls=counts["llm_calls"],
        )
        return rs

    # ------------------------------------------------------------------
    #  Drive loop
    # ------------------------------------------------------------------

    async def _drive(self, rs: _RunState) -> RunHandle:
        try:
            while rs.tasks and rs.terminal is None:
                done, _ = await asyncio.wait(
                    rs.tasks, return_when=asyncio.FIRST_COMPLETED
                )
                rs.tasks -= done
                for t in done:
                    exc = t.exception()
                    if exc is not None and not isinstance(exc, asyncio.CancelledError):
                        # _run_node catches everything it expects; this is a
                        # genuine engine bug — fail the run loudly.
                        rs.set_terminal("failed", f"engine error: {exc!r}")
            # PR 2.3: cooperative cancel checkpoint. Deliberately placed
            # HERE — once the loop has genuinely drained `rs.tasks` (or a
            # natural terminal already stands) — and NOT inside the loop
            # body between processing one batch and awaiting the next:
            # a node's own completion synchronously schedules its
            # successor (`_complete_node` -> `_fire_edges` -> `_schedule`,
            # all before that node's task is even reported "done" by
            # `asyncio.wait`), so a successor can already be sitting in
            # `rs.tasks`, created but never yet awaited by `asyncio.wait`,
            # the instant this loop's body finishes a batch. Any AWAIT
            # inserted right there — this store poll included — gives
            # that not-yet-awaited successor a window to run all the way
            # to ITS OWN completion (setting `rs.terminal` on its own,
            # nothing to do with cancellation) without `asyncio.wait`
            # ever having watched it; the loop would then see
            # `rs.terminal is not None` and exit with that successor
            # still (genuinely) mid-flight in `rs.tasks`, and
            # `_finalize`'s `_cancel_tasks` would cut it off before its
            # own `complete_execution` write ever lands — silently
            # losing a node's completed-but-unpersisted result. Polling
            # only once the loop has ACTUALLY stopped scheduling new
            # work (`rs.tasks` empty) — or short-circuiting immediately
            # when a terminal already stands — means this await can
            # never race a task `asyncio.wait` hasn't adopted yet.
            if rs.terminal is None and await self._refresh_cancel_flag(rs):
                rs.set_terminal("cancelled", _CANCEL_REASON_DRIVER)
            if rs.terminal is not None:
                status, reason = rs.terminal
                return await self._finalize(rs, status, reason)
            if rs.open_timers > 0:
                return await self._park(rs)
            if rs.unrouted_failure is not None:
                node_id, status, error = rs.unrouted_failure
                return await self._finalize(
                    rs, status, f"node {node_id} {status}: {error or 'no error'}"
                )
            if rs.stalled_node is not None:
                return await self._finalize(
                    rs, "failed", f"stalled: no edge fired from {rs.stalled_node}"
                )
            return await self._finalize(rs, "failed", "stalled: nothing to run")
        except asyncio.CancelledError:
            # H7: this driver itself was cancelled (hosted lease loss,
            # `d3bs web` shutdown) while awaiting node tasks. Refuse any
            # further scheduling immediately, then reap every in-flight
            # task before unwinding — otherwise a node that finishes
            # after the "cancelled" driver was reaped would still fire
            # its edges and spawn successors with no parent watching,
            # silently continuing the whole graph (non-idempotent actions
            # would then run twice: once under the dead driver's orphaned
            # task, once under whatever re-claims the run).
            rs.cancelled = True
            await self._cancel_tasks(rs)
            # PR 2.3: distinguish a genuine cancel REQUEST from an
            # unrelated external cancellation (hosted lease loss, `d3bs
            # web` shutdown) — both reach this handler as a bare
            # CancelledError, but only the former should write a
            # terminal status; the latter must leave the run 'running'
            # so it stays resumable elsewhere (H7's original contract,
            # unchanged when no cancel was ever requested).
            if await self._refresh_cancel_flag(rs):
                return await self._finalize(rs, "cancelled", _CANCEL_REASON_DRIVER)
            raise
        finally:
            await self._teardown_workspace(rs)

    async def _cancel_tasks(self, rs: _RunState) -> None:
        """Cancel every in-flight node task and wait for them to unwind.
        Shared by ``_finalize`` (normal terminal transitions) and
        ``_drive``'s external-cancellation path (H7)."""
        for t in rs.tasks:
            t.cancel()
        if rs.tasks:
            await asyncio.gather(*rs.tasks, return_exceptions=True)
            rs.tasks.clear()

    async def _refresh_cancel_flag(self, rs: _RunState) -> bool:
        """PR 2.3: re-read the durable ``cancel_requested`` flag and
        cache it on ``rs`` — the single point every cooperative
        checkpoint (top of ``resume``, ``_drive``'s loop, its
        ``CancelledError`` handler) goes through, so ``_schedule``
        (called many times back-to-back with no ``await`` in between —
        see ``_fire_edges``) never has to hit the store itself."""
        rs.cancel_requested = await self._store.cancel_requested(rs.run.run_id)
        return rs.cancel_requested

    async def _fail_pending_journal_on_cancel(self, rs: _RunState) -> None:
        """PR 2.3: an action journal row a cancelled task left `pending`
        (or one crashed-pending from before this driver started) is
        marked `failed` — a cancelled run never resumes to consult it
        via the ordinary post-crash idempotency check (``resume()``
        refuses outright), so leaving it `pending` forever would
        misrepresent an action whose outcome is being deliberately
        abandoned, not merely unknown. PR 2.4 owns the separate
        retry/timeout journal-on-failure paths; this only ever touches
        rows still `started` in the frontier at the moment of THIS
        cancellation, which is exactly the set `_cancel_tasks` (already
        awaited by the caller) just cut off mid-action."""
        for row in await self._store.frontier(rs.run.run_id):
            if row.node_kind != "action":
                continue
            idem_key = f"{row.node_id}:{row.seq}"
            journal = await self._store.journal_get(rs.run.run_id, idem_key)
            if journal is not None and journal.status == "pending":
                await self._store.journal_complete(
                    run_id=rs.run.run_id, idem_key=idem_key,
                    status="failed", result={"error": "cancelled"},
                )

    async def _finalize(self, rs: _RunState, status: str, reason: str | None) -> RunHandle:
        await self._cancel_tasks(rs)
        if status == "cancelled":
            await self._fail_pending_journal_on_cancel(rs)
        await self._teardown_workspace(rs)
        await self._store.set_edge_fires(rs.run.run_id, rs.edge_fires)
        await self._store.set_run_status(rs.run.run_id, status, reason=reason)  # type: ignore[arg-type]
        log_event(
            _log, logging.INFO, "workflow.complete",
            run_id=rs.run.run_id, status=status, reason=reason or "",
        )
        return RunHandle(run_id=rs.run.run_id, status=status, reason=reason)

    async def _park(self, rs: _RunState) -> RunHandle:
        await self._teardown_workspace(rs)
        await self._store.set_edge_fires(rs.run.run_id, rs.edge_fires)
        wake = await self._store.refresh_run_wake(rs.run.run_id)
        await self._store.set_run_status(rs.run.run_id, "parked")
        log_event(
            _log, logging.INFO, "run.parked",
            run_id=rs.run.run_id, wake_at=wake.isoformat() if wake else "",
        )
        return RunHandle(run_id=rs.run.run_id, status="parked", wake_at=wake)

    async def _teardown_workspace(self, rs: _RunState) -> None:
        sandbox = rs.shared_state.pop("workspace_handle", None)
        if sandbox is not None:
            _log.warning(
                "destroying live workspace of run %s (workspaces do not "
                "survive park or terminal)", rs.run.run_id,
            )
            with contextlib.suppress(Exception):
                await sandbox.destroy()

    # ------------------------------------------------------------------
    #  Scheduling
    # ------------------------------------------------------------------

    def _schedule(self, rs: _RunState, node_id: str, *, seq: int | None = None,
                  start_attempt: int = 1) -> bool:
        """Queue a node for execution. Returns False if coalesced/terminal.

        M11: the exec/LLM budget slot is reserved HERE, synchronously,
        before the task is created — not later inside ``_run_node`` once
        the task actually starts running. Fan-out schedules every sibling
        back to back with no ``await`` in between (see ``_fire_edges``),
        so a reservation that landed in ``_run_node`` let every sibling
        read the same stale counter and all pass the check; committing it
        here makes each subsequent sibling in the same synchronous pass
        see the prior ones' reservations.
        """
        # PR 2.3: `rs.cancel_requested` is a per-round CACHE (see
        # `_refresh_cancel_flag`), not a fresh store read — cheap enough
        # to check on every one of a fan-out's back-to-back calls, same
        # as `rs.terminal`/`rs.cancelled` just below.
        if rs.terminal is not None or rs.cancelled or rs.cancel_requested:
            return False
        if node_id in rs.active:
            log_event(
                _log, logging.INFO, "node.skip",
                run_id=rs.run.run_id, node=node_id, reason="coalesced",
            )
            return False
        node = rs.doc.node(node_id)
        new_execution = seq is None
        breach = self._limit_breach(rs, node, new_execution=new_execution)
        if breach is not None:
            log_event(
                _log, logging.WARNING, "run.limit_breached",
                run_id=rs.run.run_id, node=node_id, limit=breach,
            )
            rs.set_terminal("escalated", f"limit_breached:{breach}")
            return False
        if new_execution:
            # A resumed frontier row reuses its seq and is already
            # counted in the store-derived counters loaded at `_load`
            # time — only a genuinely new execution reserves a fresh slot.
            rs.exec_count += 1
            if node.type == "agent" and node.agent:
                rs.llm_calls += 1
        rs.active.add(node_id)
        task = asyncio.create_task(
            self._run_node(rs, node, seq=seq, start_attempt=start_attempt),
            name=f"wf-{rs.run.run_id[:8]}-{node_id}",
        )
        rs.tasks.add(task)
        return True

    def _limit_breach(
        self, rs: _RunState, node: NodeSpec, *, new_execution: bool = True
    ) -> str | None:
        # A resumed frontier row reuses its seq: it is already counted.
        if rs.exec_count + (1 if new_execution else 0) > rs.doc.limits.max_node_executions:
            return "max_node_executions"
        if self._clock.now() > rs.deadline:
            return "max_duration"
        if node.type == "agent" and node.agent and (
            rs.llm_calls + 1 > rs.doc.limits.max_llm_calls
        ):
            return "max_llm_calls"
        return None

    # ------------------------------------------------------------------
    #  Node execution
    # ------------------------------------------------------------------

    async def _run_node(
        self, rs: _RunState, node: NodeSpec, *, seq: int | None, start_attempt: int
    ) -> None:
        run_id = rs.run.run_id
        kind = _node_kind(node)
        try:
            async with self._semaphore:
                if seq is None:
                    # M11: the exec/LLM slot was already reserved in
                    # _schedule, atomically, before this task existed.
                    wake_at = (
                        self._clock.now() + timedelta(seconds=parse_duration(node.duration))
                        if node.type == "timer" and node.duration
                        else None
                    )
                    seq = await self._store.begin_execution(
                        run_id=run_id, node_id=node.id, node_kind=kind,
                        attempt=start_attempt, wake_at=wake_at,
                    )
                log_event(
                    _log, logging.INFO, "node.start",
                    run_id=run_id, node=node.id, kind=kind, seq=seq,
                )
                if node.type == "timer":
                    # The row stays `started` with its wake_at; the branch
                    # goes dormant and the run parks when nothing else runs.
                    rs.open_timers += 1
                    rs.active.discard(node.id)
                    return

                status, outputs, error, usage = await self._execute_with_retry(
                    rs, node, seq=seq, start_attempt=start_attempt
                )
                # M10: fire edges (in-memory only — updates rs.channels
                # and rs.edge_fires, schedules successor tasks) BEFORE the
                # durable write, so the resulting edge_fires map can be
                # persisted in the SAME store call as the completion —
                # one durable checkpoint per node instead of leaving
                # max_fires counters to reset to zero on a crash between
                # this write and the next park/finalize.
                await self._complete_node(rs, node, seq, status, outputs, error)
                await self._store.complete_execution(
                    run_id, seq,
                    status=status,  # type: ignore[arg-type]
                    outputs=outputs, error=error, token_usage=usage,
                    edge_fires=dict(rs.edge_fires),
                )
        except asyncio.CancelledError:
            raise
        finally:
            rs.active.discard(node.id)

    def _action_class(self, action: str | None) -> Idempotency:
        """M13: the action's declared class, defaulting to the strictest
        (``NEVER_RERUN``) for an action name the registry doesn't know —
        an unregistered/misspelled action is going to fail regardless,
        but it must never be treated as safe to retry or replay."""
        if action is not None and action in self._registry:
            return self._registry.get(action).idempotency
        return Idempotency.NEVER_RERUN

    async def _execute_with_retry(
        self, rs: _RunState, node: NodeSpec, *, seq: int, start_attempt: int
    ) -> tuple[str, dict[str, Any], str | None, dict[str, Any] | None]:
        attempt = start_attempt
        while True:
            if attempt > start_attempt:
                # M11: the first attempt's slot was already reserved by
                # _schedule; only genuine retries consume an additional
                # one here — llm cap counts attempts, so a retrying node
                # still pays per invocation, just not twice for attempt 1.
                #
                # M2: a retry is another execution of the same node, so it
                # also counts against max_node_executions — otherwise
                # `retry.max=10, backoff_seconds=0` could hot-loop well
                # past the run's own execution budget within this ONE
                # _execute_with_retry call (max_node_executions is now
                # capped at load time too, but that only bounds how high
                # the budget can be set, not whether retries pay into it).
                rs.exec_count += 1
                if rs.exec_count > rs.doc.limits.max_node_executions:
                    rs.set_terminal("escalated", "limit_breached:max_node_executions")
                    log_event(
                        _log, logging.WARNING, "run.limit_breached",
                        run_id=rs.run.run_id, node=node.id, limit="max_node_executions",
                    )
                    return "failed", {}, "node execution budget exhausted", None
                await self._store.update_execution_attempt(rs.run.run_id, seq, attempt)
                if node.type == "agent" and node.agent:
                    rs.llm_calls += 1
                    if rs.llm_calls > rs.doc.limits.max_llm_calls:
                        rs.set_terminal("escalated", "limit_breached:max_llm_calls")
                        log_event(
                            _log, logging.WARNING, "run.limit_breached",
                            run_id=rs.run.run_id, node=node.id, limit="max_llm_calls",
                        )
                        return "failed", {}, "llm call budget exhausted", None

            status, outputs, error, usage, retryable = await self._execute_once(rs, node, seq)

            # M13: `retryable` is False for an action node whose call was
            # already ISSUED (the journal `pending` row was written) and
            # whose class is not RETRY_SAFE — a REPLAY_SAFE/NEVER_RERUN
            # action never gets a blind in-execution retry, no matter how
            # much of `node.retry.max` is left. It may still get a FRESH
            # attempt later via crash-resume (`_resume_frontier_row`),
            # which is a different, store-mediated path that a
            # REPLAY_SAFE action's external key protects.
            if status == "ok" or not retryable or attempt > node.retry.max:
                return status, outputs, error, usage
            log_event(
                _log, logging.INFO, "node.retry",
                run_id=rs.run.run_id, node=node.id, attempt=attempt, error=error or "",
            )
            if node.retry.backoff_seconds > 0:
                await self._clock.sleep(node.retry.backoff_seconds)
            attempt += 1

    async def _execute_once(
        self, rs: _RunState, node: NodeSpec, seq: int
    ) -> tuple[str, dict[str, Any], str | None, dict[str, Any] | None, bool]:
        """Runs one attempt. Returns ``(status, outputs, error, usage,
        retryable)`` — ``retryable`` is always True for agent nodes
        (unaffected by action idempotency classes) and for an action
        whose failure happened before its side effect was issued; once
        issued, only a RETRY_SAFE action stays retryable (M13)."""
        if node.type == "agent":
            body = self._execute_agent(rs, node)
            try:
                if node.timeout_seconds is not None:
                    status, outputs, error, usage = await asyncio.wait_for(
                        body, timeout=node.timeout_seconds
                    )
                else:
                    status, outputs, error, usage = await body
            except TimeoutError:
                return (
                    "failed", {},
                    f"node {node.id!r} exceeded timeout_seconds={node.timeout_seconds}",
                    None, True,
                )
            return status, outputs, error, usage, True

        issued = _IssueTracker()
        body = self._execute_action(rs, node, seq, issued=issued)
        try:
            if node.timeout_seconds is not None:
                status, outputs, error, usage = await asyncio.wait_for(
                    body, timeout=node.timeout_seconds
                )
            else:
                status, outputs, error, usage = await body
        except TimeoutError:
            # M13: `TimeoutError` here means `wait_for`'s OWN deadline
            # fired — an external cancel of this same await (a drive
            # cancel reaching in from outside) surfaces as
            # `CancelledError` instead and is left alone (H7's contract:
            # journal stays `pending`, crash-resume decides). So this
            # branch is unambiguously "this node's own timeout_seconds
            # elapsed", and it is the one place that both knows that AND
            # still has `idem_key` in scope (the cancelled `_execute_action`
            # frame is already gone) — the natural place to mark the
            # journal, not `_execute_action` itself.
            #
            # A timeout AFTER the action's side effect was issued means
            # we genuinely don't know whether it landed. For anything
            # but RETRY_SAFE, silently re-running (via node.retry, or
            # later via crash-resume treating this like a fresh
            # `pending` row) risks a duplicate side effect, so escalate
            # instead and let a human look — and mark the journal
            # `failed` so it doesn't sit `pending` forever once this
            # node itself has already resolved to `escalated` (crash-
            # resume will never revisit a `complete_execution`-terminal
            # row, so nothing else would ever clean this up).
            # RETRY_SAFE has nothing to duplicate and nothing to mark —
            # `journal_begin`'s `INSERT OR REPLACE` overwrites the stale
            # `pending` row on the very next retry attempt (same
            # `idem_key`, same `seq`) — falls through to the ordinary
            # timeout `failed` below, retryable as today.
            cls = self._action_class(node.action)
            if issued.value and cls is not Idempotency.RETRY_SAFE:
                await self._store.journal_complete(
                    run_id=rs.run.run_id, idem_key=f"{node.id}:{seq}", status="failed"
                )
                return (
                    "escalated", {},
                    "timeout:unknown_side_effect_state "
                    f"(node {node.id!r} action {node.action!r} timed out "
                    f"after being issued; class={cls.value})",
                    None, False,
                )
            return (
                "failed", {},
                f"node {node.id!r} exceeded timeout_seconds={node.timeout_seconds}",
                None, True,
            )
        if status == "ok":
            return status, outputs, error, usage, True
        cls = self._action_class(node.action)
        retryable = (not issued.value) or cls is Idempotency.RETRY_SAFE
        return status, outputs, error, usage, retryable

    async def _execute_agent(
        self, rs: _RunState, node: NodeSpec
    ) -> tuple[str, dict[str, Any], str | None, dict[str, Any] | None]:
        workspace = rs.shared_state.get("workspace_handle")
        if node.needs_workspace and workspace is None:
            if rs.resumed:
                return (
                    "escalated", {},
                    "workspace lost across restart (workspaces do not survive "
                    "park or crash); start a fresh run", None,
                )
            return "failed", {}, "no live workspace: run workspace.setup first", None
        try:
            params = resolve_structure(node.inputs, rs.ctx())
        except WorkflowRefError as e:
            return "failed", {}, f"input resolution failed: {e}", None
        try:
            # The resolver may be sync (file/builtin chain) or async
            # (store-backed lookup). Resolution happens before any
            # journaled side effect, so a failure maps to node
            # `failed` exactly like the sync path.
            maybe_spec = self._agent_resolver(node.agent, params) if node.agent else None
            spec = await maybe_spec if inspect.isawaitable(maybe_spec) else maybe_spec
        except Exception as e:
            return "failed", {}, f"agent spec load failed: {e}", None
        if node.model is not None and spec is not None:
            # per-node override: drivers read spec.model or the config default
            spec = spec.model_copy(update={"model": node.model})
        stage = StageSpec(
            id=node.id, agent=node.agent, runner=node.runner, outputs=list(node.outputs)
        )
        try:
            result: StageResult = await self._stage_runner(stage, spec, params, workspace)
        except Exception as e:
            return "failed", {}, f"runner raised: {e}", None
        status = result.status if result.status in ("ok", "failed", "escalated") else "failed"
        return status, result.outputs, result.error, result.token_usage

    async def _execute_action(
        self, rs: _RunState, node: NodeSpec, seq: int, *, issued: _IssueTracker
    ) -> tuple[str, dict[str, Any], str | None, dict[str, Any] | None]:
        assert node.action is not None
        # H5: resolve ${secret:KEY}/${VAR} against the injected resolver
        # FIRST, on the node's own authored `with:` text — before
        # `resolve_structure` runs $trigger/$nodes/$run refs. See
        # `_resolve_bind_refs`'s docstring for why this order (not
        # after, despite reading closer to a substitution pipeline):
        # it keeps `resolve_structure` from treating `${...}` as a
        # malformed `$`-ref, and it keeps a resolve from ever being
        # triggered by attacker-controlled data that FLOWS THROUGH a
        # $trigger/$nodes ref rather than being literal document text.
        try:
            with_ = await _resolve_bind_refs(node.with_, self._secret_resolver)
        except SecretResolutionError as e:
            return "failed", {}, f"secret resolution failed: {e}", None
        try:
            args = resolve_structure(with_, rs.ctx())
        except WorkflowRefError as e:
            return "failed", {}, f"input resolution failed: {e}", None
        idem_key = f"{node.id}:{seq}"
        ctx = ActionContext(
            run_id=rs.run.run_id,
            node_id=node.id,
            config=self._config,
            providers=self._providers,
            router=self._router,
            workspace=rs.shared_state.get("workspace_handle"),
            sandbox_factory=self._sandbox_factory,
            state=rs.shared_state,
            log=_log,
        )
        await self._store.journal_begin(
            run_id=rs.run.run_id, idem_key=idem_key, exec_seq=seq, action=node.action
        )
        # M13: the side effect is ISSUED from this point on — flip the
        # out-parameter BEFORE the (possibly cancelled) call, since a
        # CancelledError aborts this coroutine without ever reaching a
        # `return` that could carry the flag back to the caller.
        issued.value = True
        try:
            # H7: a CancelledError here is deliberately NOT caught —
            # it's a BaseException, so none of the clauses below touch
            # it, and it propagates through `_execute_once` and
            # `_run_node`'s own `except asyncio.CancelledError: raise`
            # untouched. That is correct for an EXTERNAL cancellation
            # (a drive cancel, H7/PR 2.3's path, or this node losing a
            # coalesced race): the journal row stays `pending`,
            # matching a mid-action crash (kill9) exactly, and
            # crash-resume's idempotency check (`_resume_frontier_row`)
            # decides re-run vs escalate from that `pending` row — the
            # same decision this function's caller would otherwise have
            # to guess at with no more information than crash-resume
            # already has. M13's specifically-timeout journal marking
            # (a `CancelledError` KNOWN to originate from THIS node's
            # own `timeout_seconds`, not an ambient external cancel)
            # happens one level up, in `_execute_once`, which is the
            # only place that can tell the two apart (it owns the
            # `asyncio.wait_for` call whose OWN deadline firing is
            # `TimeoutError`, never `CancelledError`, at that level —
            # an external cancel of the same await surfaces as
            # `CancelledError` instead and is left alone here too).
            result = await self._registry.execute(node.action, ctx, args)
        except ActionEscalation as e:
            await self._store.journal_complete(
                run_id=rs.run.run_id, idem_key=idem_key, status="failed"
            )
            return "escalated", {}, str(e), None
        except ActionError as e:
            await self._store.journal_complete(
                run_id=rs.run.run_id, idem_key=idem_key, status="failed"
            )
            return "failed", {}, str(e), None
        except Exception as e:
            await self._store.journal_complete(
                run_id=rs.run.run_id, idem_key=idem_key, status="failed"
            )
            return "failed", {}, f"action raised: {e}", None
        await self._store.journal_complete(
            run_id=rs.run.run_id, idem_key=idem_key, status="done", result=result
        )
        return "ok", result, None, None

    # ------------------------------------------------------------------
    #  Completion + edge firing
    # ------------------------------------------------------------------

    async def _complete_node(
        self,
        rs: _RunState,
        node: NodeSpec,
        seq: int,
        status: str,
        outputs: dict[str, Any],
        error: str | None,
    ) -> None:
        rs.channels[node.id] = {"status": status, "outputs": outputs, "error": error}
        log_event(
            _log, logging.INFO, "node.complete",
            run_id=rs.run.run_id, node=node.id, seq=seq, status=status,
        )
        if rs.terminal is not None:
            return  # a terminal signal already stands; no further routing
        fired = await self._fire_edges(rs, node)
        if not fired:
            if status in ("failed", "escalated"):
                rs.unrouted_failure = (node.id, status, error)
            else:
                rs.stalled_node = node.id

    async def _eval_condition(self, rs: _RunState, expr: str) -> bool:
        """M1: run the (potentially slow/CPU-bound) condition sandbox in a
        worker thread under a wall-clock timeout, over read-only views of
        the run context. A timeout raises exactly like a sandbox refusal —
        :class:`ConditionError` — so the caller never has to special-case
        it; neither ever evaluates as a silent ``False``.
        """
        ctx = rs.ctx()
        frozen = {k: _freeze_for_condition(v) for k, v in ctx.items()}
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(
                    evaluate_condition,
                    expr,
                    trigger=frozen["trigger"],
                    nodes=frozen["nodes"],
                    run=frozen["run"],
                ),
                timeout=_CONDITION_TIMEOUT_SECONDS,
            )
        except TimeoutError as e:
            raise ConditionError(
                f"condition {expr!r} exceeded {_CONDITION_TIMEOUT_SECONDS}s"
            ) from e

    async def _fire_edges(
        self, rs: _RunState, node: NodeSpec, *, skip_targets: set[str] | None = None
    ) -> bool:
        """Evaluate outgoing edges in doc order; returns True if any fired.

        Two passes, deliberately: pass 1 walks edges in doc order exactly
        as before this had a worker-thread hop (same max_fires/condition
        checks, same early stop on a terminal-sentinel winner or
        ``edge_mode="first"``) but does not call ``_schedule`` yet — it
        only records which edges won. Pass 2 applies every in-memory
        effect (edge_fires bookkeeping, the terminal set+return,
        ``_schedule``) back-to-back with NO ``await`` in between.

        Why the split: ``_schedule`` calls ``asyncio.create_task``, and
        once a successor task exists it can start running the moment
        this coroutine next yields. Before this split, that yield could
        happen mid-pass, at a LATER sibling edge's condition await (M1's
        worker-thread hop) — so a fast successor could race ahead,
        complete, and fire back into THIS node while THIS node's own
        ``_fire_edges`` call (and therefore its task) had not returned
        yet. That finds the node still ``active`` (its task genuinely
        hasn't finished) and the coalescing guard drops the fire as if
        it were a concurrent duplicate — silently ending a cycle early
        instead of escalating on its execution cap (caught as a rare CI
        flake on ``test_cycle_hits_max_node_executions_cap``: ``escalated``
        expected, ``failed: stalled: nothing to run`` observed). Deferring
        every ``_schedule`` call until every condition for this
        completion is already resolved closes that window: no successor
        task can exist, let alone run, until this node's edge-firing
        decision for THIS completion is fully settled — restoring the
        atomicity ``_fire_edges`` had before any edge could await.
        """
        winners: list[tuple[str, str]] = []  # (edge_fires key, target)
        for idx, edge in rs.doc.edges_from(node.id):
            if skip_targets and edge.to in skip_targets:
                continue
            key = f"{edge.from_}->{edge.to}[{idx}]"
            if edge.max_fires is not None and rs.edge_fires.get(key, 0) >= edge.max_fires:
                continue
            if edge.if_ is not None:
                try:
                    if not await self._eval_condition(rs, edge.if_):
                        continue
                except ConditionError as e:
                    # M1: a condition error is a hard failure of edge
                    # evaluation, not a silent `False` — it never routes
                    # anywhere, it terminates the run loudly instead.
                    rs.set_terminal("failed", f"condition_error:{key}: {e}")
                    return True
            winners.append((key, edge.to))
            if edge.to in TERMINAL_SENTINELS or node.edge_mode == "first":
                break

        fired_any = False
        for key, target in winners:
            rs.edge_fires[key] = rs.edge_fires.get(key, 0) + 1
            fired_any = True
            if target in TERMINAL_SENTINELS:
                rs.set_terminal(target, None)
                return True
            self._schedule(rs, target)
        return fired_any

    # ------------------------------------------------------------------
    #  Resume machinery
    # ------------------------------------------------------------------

    async def _resume_frontier_row(
        self, rs: _RunState, row: ExecRow, *, force: bool, fired_live: set[str]
    ) -> bool:
        """Handle one in-flight row. Returns True if work was scheduled.

        ``fired_live`` collects the node ids this call completes AND
        fires in-line (timer-due, action-adopted-done) — the caller
        excludes them from ``_replay_unfired_edges`` (H8), which would
        otherwise double-count their outgoing edges' ``edge_fires``.
        """
        node = rs.doc.node(row.node_id)
        if row.node_kind == "timer":
            due = row.wake_at is not None and (
                force or row.wake_at <= self._clock.now()
            )
            if not due:
                rs.open_timers += 1
                return False
            fired_at = {"fired_at": self._clock.now().isoformat()}
            await self._complete_node(rs, node, row.seq, "ok", fired_at, None)
            fired_live.add(row.node_id)
            await self._store.complete_execution(
                rs.run.run_id, row.seq, status="ok", outputs=fired_at,
                edge_fires=dict(rs.edge_fires),
            )
            return True
        if row.node_kind == "action":
            journal = await self._store.journal_get(
                rs.run.run_id, f"{row.node_id}:{row.seq}"
            )
            if journal is not None and journal.status == "done":
                # The action completed before the crash: adopt its result.
                result = journal.result or {}
                await self._complete_node(rs, node, row.seq, "ok", result, None)
                fired_live.add(row.node_id)
                await self._store.complete_execution(
                    rs.run.run_id, row.seq, status="ok", outputs=result,
                    edge_fires=dict(rs.edge_fires),
                )
                return True
            if journal is not None and journal.status == "pending":
                # M13: a `pending` row at crash-resume means the action
                # was issued but we never learned whether it landed —
                # exactly the state `RETRY_SAFE`/`REPLAY_SAFE` classes
                # promise to survive: a fresh invocation either has
                # nothing to duplicate (RETRY_SAFE) or notices the prior
                # attempt via its own external key (REPLAY_SAFE). Only
                # `NEVER_RERUN` — no key, or an irreversible effect —
                # escalates for a human to check instead of replaying.
                cls = self._action_class(node.action)
                if cls is Idempotency.NEVER_RERUN:
                    rs.set_terminal(
                        "escalated",
                        f"non-idempotent action {node.action!r} (class={cls.value}) "
                        f"in unknown state after crash (node {node.id}); "
                        "verify manually",
                    )
                    return False
            # no journal row (crashed pre-invoke), failed journal, or
            # RETRY_SAFE/REPLAY_SAFE pending: safe to re-execute, reusing
            # the seq — REPLAY_SAFE actions notice the earlier attempt
            # via their own external key.
        return self._schedule(rs, row.node_id, seq=row.seq, start_attempt=row.attempt)

    async def _replay_unfired_edges(
        self, rs: _RunState, *, skip_nodes: set[str] | None = None
    ) -> None:
        """Crash window: a node completed but its successors were never
        scheduled (crash between complete_execution and begin_execution).

        For each node's latest completed row, re-evaluate its edges,
        skipping any target that already has an execution row AFTER the
        source row — that fire clearly happened. A `first`-mode node whose
        firing demonstrably happened (any non-sentinel target ran after
        it) is skipped wholesale, since only one of its edges may fire.

        ``skip_nodes`` excludes nodes this SAME ``resume()`` call already
        fired in-line (see ``_resume_frontier_row``'s ``fired_live``) —
        reprocessing them here would double their outgoing edges'
        ``edge_fires`` count even though the coalescing guard keeps the
        actual re-execution from happening twice.
        """
        skip = skip_nodes or set()
        stored = await self._store.channels(rs.run.run_id)
        all_rows = await self._store.list_executions(rs.run.run_id)
        latest_seq_per_node: dict[str, int] = {}
        for row in all_rows:
            latest_seq_per_node[row.node_id] = max(
                latest_seq_per_node.get(row.node_id, 0), row.seq
            )
        for node_id, row in stored.items():
            if node_id in skip:
                continue
            node = rs.doc.node(node_id)
            ran_after = {
                edge.to
                for _idx, edge in rs.doc.edges_from(node_id)
                if edge.to not in TERMINAL_SENTINELS
                and latest_seq_per_node.get(edge.to, 0) > row.seq
            }
            if node.edge_mode == "first" and ran_after:
                continue  # its single fire already happened
            await self._fire_edges(rs, node, skip_targets=ran_after)
            if rs.terminal is not None:
                return
