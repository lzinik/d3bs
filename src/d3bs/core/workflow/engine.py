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
``StageRunner`` callable (``core.workflow.stage`` type — shared with the
frozen legacy pipeline, but this module must not import ``core.pipeline``
itself). This module must not import ``claude_agent_sdk`` — see
``tests/unit/test_workflow_import_clean.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import MappingProxyType
from typing import Any

from .. import telemetry
from ..config import DevflowConfig
from ..log import log_event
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
from .refs import WorkflowRefError, resolve_structure, resolve_value
from .schema import (
    TERMINAL_SENTINELS,
    NodeSpec,
    WorkflowDoc,
    parse_duration,
)
from .stage import StageResult, StageRunner, StageSpec
from .store_protocol import (
    ACQUIRE_FROM_FRESH,
    ACQUIRE_FROM_RESUME,
    EdgeFire,
    ExecRow,
    NodeKind,
    RunRow,
    RunStatus,
    WorkflowStore,
)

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
#: ``config._ENV_PATTERN`` / ``schema.SECRETS_BLOCK_REF`` the leaf uses,
#: in one pass so a leaf mixing literal text with (embedded) refs
#: resolves like ``$trigger`` embedding does (``refs._EMBED_RE``). Named
#: groups so the resolver below can tell which kind matched without
#: re-testing each pattern; kept in sync with
#: ``SECRET_REF``/``_ENV_PATTERN``/``SECRETS_BLOCK_REF`` by a test
#: (``test_workflow_engine.py``) asserting every string either regex
#: matches is also matched here. ``sname`` (PR 3.3 / decision #4): a
#: ``$secrets.NAME`` reference — resolved via the doc's ``secrets:``
#: block (NAME -> kind/key) through this SAME resolver, never a new one.
_BIND_REF_RE = re.compile(
    r"\$\{secret:(?P<skey>[A-Za-z0-9_.\-]+)\}"
    r"|\$secrets\.(?P<sname>[A-Za-z_][A-Za-z0-9_]*)\b"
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
    """Raised when ``store.acquire_run``'s CAS fails: the run's status
    was not one of the caller's allowed starting statuses, or (H10) a
    second acquirer already won the exact same race — both callers read
    the same owner_epoch and only one's conditional UPDATE could match.
    This is the store-level replacement for the old in-process
    "one active run per engine instance" set: it also fences a genuine
    cross-process race (two hosted workers, or a scheduler tick racing
    an API resume through two different engine instances), which the
    in-process set never could. It does NOT prevent a second acquirer
    from succeeding once the FIRST is already well into its drive — see
    ``StaleOwnerError`` for how that case is handled instead."""


class StaleOwnerError(WorkflowEngineError):
    """Raised by a store write whose ``epoch`` no longer matches the
    run's CURRENT ``owner_epoch`` — some later ``acquire_run`` call has
    already moved it on. The engine treats this as "I have been
    fenced": cancel every in-flight node task, tear down the workspace,
    write NOTHING further (the new owner will reach its own terminal
    write), and propagate. Every run-keyed write the engine makes
    carries the epoch it acquired, so this is the enforcement point for
    the "at most one epoch's writes land" invariant (ARCHITECTURE.md
    §4) — ownership is rejected at the store, not merely unlikely to
    race."""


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


async def _resolve_bind_refs(
    value: Any,
    resolver: SecretResolver | None,
    secrets_decl: dict[str, Any] | None = None,
) -> Any:
    """Recursively resolve ``${secret:KEY}``/``${VAR}``/``$secrets.NAME``
    leaves of a node's ``with:`` structure against ``resolver`` — BEFORE
    ``refs.resolve_structure`` runs (H5).

    Deliberately ordered before ``resolve_structure``, not after, for
    two reasons: (1) ``refs._resolve_ref`` treats ANY string starting
    with ``$`` as an attempted ``$trigger``/``$nodes``/``$run`` path
    and raises on a near-miss — ``${...}``/``$secrets.NAME`` would be
    rejected as a typo before this module ever got a chance to resolve
    it; (2) resolving only the document's OWN authored text (never the
    output of ``resolve_structure``) means a value that flows in from
    ``$trigger`` — i.e. attacker-controlled webhook payload data —
    can never be mistaken for a secret/env reference and trigger a
    resolve; only literal ``${...}``/``$secrets.NAME`` text the
    workflow's author wrote can. Supports the same "whole-leaf or
    embedded" shape ``$trigger`` embedding does, matching what the old
    whole-document substitution effectively allowed (a ref could sit
    next to literal text, e.g. ``"Bearer ${secret:TOKEN}"``).

    ``secrets_decl`` (PR 3.3 / decision #4): the doc's ``secrets:`` block
    (``WorkflowDoc.secrets``, NAME -> a ``schema.SecretDecl``-shaped
    object with ``.secret``/``.env``) — how a ``$secrets.NAME`` leaf maps
    to the ``(kind, key)`` pair passed to ``resolver``. ``None``/missing
    NAME both fail the node the same way an unresolvable ``${secret:}``
    does; schema validation already rejects an undeclared NAME at load
    time, so reaching this branch at all means either a hand-built doc
    (bypassing schema) or (defensively) a doc snapshot older than its
    own ``secrets:`` block.
    """
    if isinstance(value, str):
        return await _resolve_bind_refs_leaf(value, resolver, secrets_decl)
    if isinstance(value, dict):
        return {
            k: await _resolve_bind_refs(v, resolver, secrets_decl) for k, v in value.items()
        }
    if isinstance(value, list):
        return [await _resolve_bind_refs(v, resolver, secrets_decl) for v in value]
    return value


async def _resolve_bind_refs_leaf(
    text: str,
    resolver: SecretResolver | None,
    secrets_decl: dict[str, Any] | None = None,
) -> str:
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
        elif m.group("sname") is not None:
            sname = m.group("sname")
            decl = (secrets_decl or {}).get(sname)
            if decl is None:
                raise SecretResolutionError(
                    f"$secrets.{sname} is not declared in this document's "
                    "secrets: block"
                )
            if decl.secret is not None:
                value = await resolver("secret", decl.secret)
            else:
                value = await resolver("env", decl.env)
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
    #: The owner_epoch this drive holds — set at `_load()` from the row
    #: just read, then advanced by `_acquire()`'s CAS before any write
    #: happens. Every run-keyed store write this drive makes carries
    #: this value; a store write raises StaleOwnerError the instant it
    #: no longer matches the run's current epoch (a later acquirer won).
    epoch: int
    resumed: bool = False
    shared_state: dict[str, Any] = field(default_factory=dict)
    active: set[str] = field(default_factory=set)  # queued-or-running node ids
    tasks: set[asyncio.Task[None]] = field(default_factory=set)
    # fix/phase2-fanout-sibling-exactly-once: task -> node id for every
    # task currently in `tasks`, so `_finalize` can tell which sibling a
    # still-in-flight task belongs to without threading node ids through
    # every caller. Populated in `_schedule` at task creation, popped in
    # `_run_node`'s `finally` the instant that task is done — so a stale
    # entry can never survive to be misread by a LATER execution of the
    # same node id (e.g. a cycle re-entering it).
    node_by_task: dict[asyncio.Task[None], str] = field(default_factory=dict)
    # node id -> exec seq, present for as long as that node's action has
    # been issued at least once THIS execution and that execution's own
    # row is not yet durably complete — set the instant `journal_begin`
    # succeeds in `_execute_action`, cleared once `_run_node`'s own
    # `complete_execution` write for THIS seq lands (or, for a sibling
    # `_settle_siblings` times out on, by `_escalate_cancelled_sibling`).
    # NOT cleared by `_execute_action`'s own `journal_complete` — a
    # sibling with a done journal but no execution row yet is still
    # "issued" (fix/phase2-engine-replay-settle-regressions: the earlier
    # instant-of-journal-complete pop left exactly that window
    # misclassified as not-issued). `_finalize`/`_settle_siblings` reads
    # this to tell an issued sibling (must not be cancelled outright —
    # see M13/H7) from one that has not yet done anything.
    issued_actions: dict[str, int] = field(default_factory=dict)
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
    #: Fires recorded by the most recent `_fire_edges` call, not yet
    #: persisted — the caller (whoever completed the source execution)
    #: drains this into the SAME store write that completes it (or, for
    #: replay, into a standalone `record_edge_fires` call) and resets it
    #: to `[]`. Scratch space, not run-wide state.
    pending_fires: list[EdgeFire] = field(default_factory=list)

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
    return node.type  # action | timer | human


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
        mode: str = "unknown",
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
        #: Phase 4 telemetry (plan §5/§3.9): the `mode` attribute on the
        #: `d3bs.run` span/`d3bs_runs_total` metric — "web" | "serve" |
        #: whatever the caller names its delivery mode. Purely a label;
        #: never read by engine logic. workflow_runtime.py passes "web"
        #: (``d3bs web`` / CLI) and tenant_runtime.py passes "serve"
        #: (``d3bs serve`` + ``d3bs worker``); "unknown" is only the
        #: default for tests and ad-hoc constructions.
        self._mode = mode
        # H5: injectable (kind, key) -> value resolver for ${secret:KEY}/
        # ${VAR} references inside a node's `with:` — called per action
        # leaf in `_execute_action`, never at doc load/parse time. None
        # is a valid runtime (no such runtime feature configured); a
        # document that references one anyway fails that node loudly
        # (SecretResolutionError) rather than silently.
        self._secret_resolver = secret_resolver

    # ------------------------------------------------------------------
    #  Public API
    # ------------------------------------------------------------------

    async def start_run(self, doc: WorkflowDoc, trigger: dict[str, Any]) -> str:
        return await start_run(self._store, doc, trigger, created_at=self._clock.now())

    async def execute(
        self, run_id: str, *, on_acquired: Callable[[int], None] | None = None
    ) -> RunHandle:
        """Drive a fresh run until terminal or parked.

        ``on_acquired`` (optional), if given, is called synchronously
        with the acquired epoch the instant the CAS succeeds — before
        any node runs. Hosted's worker uses this to seed the heartbeat's
        per-run epoch map (see ``hosted/worker.py``) without having to
        wait for the whole drive to finish first.
        """
        rs = await self._load(run_id)
        await self._acquire(rs, allowed_statuses=ACQUIRE_FROM_FRESH)
        if on_acquired is not None:
            on_acquired(rs.epoch)
        log_event(
            _log, logging.INFO, "workflow.start",
            run_id=run_id, workflow=rs.doc.workflow,
        )
        assert rs.doc.start is not None
        self._schedule(rs, rs.doc.start)
        with telemetry.span(
            "d3bs.run", run_id=run_id, workflow=rs.doc.workflow,
            tenant_id=rs.run.tenant_id, mode=self._mode,
        ) as run_span:
            handle = await self._drive(rs)
            run_span.set_attribute("status", handle.status)
            telemetry.counter("d3bs_runs_total").add(
                1, mode=self._mode, status=handle.status
            )
            return handle

    async def resume(
        self,
        run_id: str,
        *,
        force: bool = False,
        on_acquired: Callable[[int], None] | None = None,
    ) -> RunHandle:
        """Resume a running/parked run from its durable state.

        ``on_acquired``: see ``execute()``'s docstring — same contract.
        """
        rs = await self._load(run_id)
        rs.resumed = True
        if rs.run.status not in ("running", "parked"):
            raise WorkflowEngineError(
                f"run {run_id} is terminal ({rs.run.status}); nothing to resume"
            )
        # Owner-epoch acquire (H10, by construction): a CAS from the
        # epoch just read, to epoch+1, status='running'. A concurrent
        # acquirer racing the SAME read loses here (RunBusyError); one
        # that arrives AFTER this succeeds too (status/epoch it reads
        # reflect nothing having changed yet) — that is deliberate, not
        # a gap: see StaleOwnerError, which is what actually fences the
        # loser once it tries to write with its now-stale epoch.
        #
        # PR 2.3 interaction: this CAS's `allowed_statuses` does not
        # include 'cancelled', so a parked run that `request_cancel`
        # already atomically transitioned straight to 'cancelled'
        # cannot be silently overwritten back to 'running' here (the
        # bug this ordering used to guard against with a pre-acquire
        # cancel check) — the CAS itself now refuses to match, safely,
        # by construction. The narrow remaining edge case (the
        # transition landing in the tiny window between the status
        # check above and this CAS) surfaces as RunBusyError rather
        # than a graceful cancelled RunHandle; the run itself is still
        # correctly left 'cancelled' either way — no corruption, only a
        # less friendly error on that one racing caller.
        await self._acquire(rs, allowed_statuses=ACQUIRE_FROM_RESUME)
        if on_acquired is not None:
            on_acquired(rs.epoch)
        # Now that this drive genuinely owns the run (epoch acquired),
        # check the durable cancel flag before doing any real work —
        # covers the ordinary case (cancel requested while 'running',
        # or requested and then this same row got parked and resumed
        # again without a driver ever having noticed the flag).
        if await self._refresh_cancel_flag(rs):
            return await self._finalize(rs, "cancelled", _CANCEL_REASON_DRIVER)
        if self._clock.now() > rs.deadline:
            return await self._finalize(
                rs, "escalated", "limit_breached:max_duration"
            )
        log_event(_log, logging.INFO, "run.resumed", run_id=run_id, force=force)

        # fix/phase2-engine-replay-settle-regressions: H8's residual crash
        # window — a fire row committed durably, but a crash landed before
        # the target's OWN begin_execution did (`_fire_edges` calls
        # `_schedule` synchronously, before the source node's own
        # `complete_execution` persists the fire row that makes it
        # durable) — so the target was never scheduled AND, once durable,
        # never will be: `_replay_unfired_edges`'s per-node loop below
        # only reconsiders a node's UNFIRED edges (an edge with a fire row
        # already reads as "handled", not "handled and its consequence
        # verified"). `stranded_fire_targets` finds these directly and
        # structurally (fire row exists, no execution row of the target's
        # own ever followed it) so they can simply be (re-)scheduled — not
        # re-fired, the edge_fires row already exists.
        #
        # Deliberately FIRST, before the frontier loop or the per-node
        # replay loop create any tasks of their own: every fire either of
        # those goes on to make is followed immediately (same synchronous
        # block, no intervening await) by its own `_schedule` call, so it
        # can never show up here — only a fire row already sitting in the
        # store from a PREVIOUS process's crash ever qualifies, and that
        # answer cannot change no matter when in this call it is asked.
        # Asking first (rather than after those loops, which was tried and
        # reverted) keeps this purely-additive await from perturbing the
        # relative scheduling order between OTHER, unrelated branches
        # racing each other to a terminal sentinel — see
        # `test_resume_replays_edges_when_sibling_in_flight`, which
        # depends on exactly that ordering and went flaky when this same
        # check ran after the per-node loop instead.
        stranded_any = False
        for target in await self._store.stranded_fire_targets(run_id):
            stranded_any |= self._schedule(rs, target)

        frontier = await self._store.frontier(run_id)
        scheduled_any = stranded_any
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
        # begin_execution). `_replay_unfired_edges` is now structural
        # (a store row lookup per node, not a heuristic) and a no-op
        # once nothing more is unfired.
        if rs.terminal is None:
            await self._replay_unfired_edges(rs, skip_nodes=fired_live)
        with telemetry.span(
            "d3bs.run", run_id=run_id, workflow=rs.doc.workflow,
            tenant_id=rs.run.tenant_id, mode=self._mode,
        ) as run_span:
            handle = await self._drive(rs)
            run_span.set_attribute("status", handle.status)
            telemetry.counter("d3bs_runs_total").add(
                1, mode=self._mode, status=handle.status
            )
            return handle

    async def _acquire(
        self, rs: _RunState, *, allowed_statuses: tuple[RunStatus, ...]
    ) -> None:
        """CAS `rs.run`'s owner_epoch forward by one, iff its status is
        still one of `allowed_statuses` and nobody else has already
        acquired it since `rs` was loaded. Updates `rs.epoch` and
        `rs.run.status` in place on success; raises RunBusyError
        otherwise (see the class docstrings on RunBusyError /
        StaleOwnerError for the two-mechanism split)."""
        new_epoch = await self._store.acquire_run(
            rs.run.run_id,
            expected_epoch=rs.epoch,
            allowed_statuses=allowed_statuses,
        )
        if new_epoch is None:
            raise RunBusyError(
                f"run {rs.run.run_id} could not be acquired: its status or "
                "owner_epoch changed since it was read (another driver won)"
            )
        rs.epoch = new_epoch
        rs.run.owner_epoch = new_epoch
        rs.run.status = "running"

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
            # Pre-acquire (this run may never even get a _RunState/epoch
            # of its own) — fence against the epoch just read. If
            # something else raced an acquire in between, this raises
            # StaleOwnerError (itself a WorkflowEngineError) instead;
            # either way the caller correctly learns this run is not
            # this process's to drive.
            await self._store.set_run_status(
                run_id, "failed", reason=f"doc invalid on resume: {e}",
                epoch=run.owner_epoch,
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
        # Phase 2.1: the max_fires cache is derived from edge_fires ROWS
        # (COUNT(*) GROUP BY, aggregated to the same "from->to[idx]" key
        # shape this dict has always used) — `run.edge_fires` (the
        # legacy JSON column) is no longer read; see RunRow.edge_fires.
        edge_fire_counts = await self._store.edge_fire_counts(run_id)
        rs = _RunState(
            run=run,
            doc=doc,
            trigger=run.trigger,
            channels=channels,
            edge_fires=edge_fire_counts,
            exec_count=counts["node_executions"],
            llm_calls=counts["llm_calls"],
            epoch=run.owner_epoch,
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
                    if isinstance(exc, StaleOwnerError):
                        # A later acquirer has already bumped owner_epoch
                        # past what this drive holds — propagate to the
                        # outer `except StaleOwnerError` below, which
                        # cancels every other in-flight task and returns
                        # WITHOUT attempting any further write (the new
                        # owner reaches its own terminal write).
                        raise exc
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
        except StaleOwnerError:
            # H7/H10, by construction: same shape as external
            # cancellation above, but the reason is a later acquirer
            # having taken this run — cancel every in-flight task
            # (their own writes would ALSO raise StaleOwnerError; no
            # need to let them try), write nothing further (the new
            # owner drives to a terminal status on its own epoch), and
            # propagate. Callers already handle WorkflowEngineError
            # generically (StaleOwnerError is one) — the scheduler logs
            # `scheduler.skip` and moves on, a hosted worker's broad
            # `except Exception` logs and releases its (already-stale)
            # lease.
            rs.cancelled = True
            await self._cancel_tasks(rs)
            raise
        finally:
            await self._teardown_workspace(rs)

    async def _cancel_tasks(
        self, rs: _RunState, tasks: set[asyncio.Task[None]] | None = None
    ) -> None:
        """Cancel the given in-flight node tasks (default: every task
        still in ``rs.tasks``) and wait for them to unwind. Shared by
        ``_drive``'s external-cancellation path (H7, always the full
        set — the driver itself is going away, nothing to wait for),
        ``_finalize``'s explicit-cancel-request path (PR 2.3, also the
        full set — a human/API asked to stop now), and
        ``_settle_siblings``'s not-yet-issued bucket (fix/phase2-fanout-
        sibling-exactly-once, always an explicit subset — the issued
        siblings are handled separately, never cancelled outright)."""
        victims = set(rs.tasks if tasks is None else tasks)
        for t in victims:
            t.cancel()
        if victims:
            await asyncio.gather(*victims, return_exceptions=True)
            rs.tasks -= victims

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
                    epoch=rs.epoch,
                )

    async def _finalize(self, rs: _RunState, status: str, reason: str | None) -> RunHandle:
        if status == "cancelled":
            # PR 2.3's explicit-cancel-request contract: a human/API
            # asked to stop NOW. Cancel every in-flight task
            # unconditionally (including one mid-issue — the accepted
            # tradeoff there is documented on `request_cancel`/H7) and
            # fail any journal row a cancelled action left `pending`.
            # Unchanged by this fix — it only touches the OTHER branch
            # below, where nobody asked for a cancel at all.
            await self._cancel_tasks(rs)
            await self._fail_pending_journal_on_cancel(rs)
        else:
            # fix/phase2-fanout-sibling-exactly-once: the run reached a
            # natural terminal (a sentinel edge fired, a limit breached,
            # an unrouted failure/stall) while fan-out siblings may
            # still be in flight. Settle them instead of blindly
            # cancelling — see `_settle_siblings`.
            status, reason = await self._settle_siblings(rs, status, reason)
        await self._teardown_workspace(rs)
        # Phase 2.1: no `set_edge_fires` call — fires are rows, already
        # durable as of each node's own `complete_execution`/
        # `record_edge_fires` write; there is nothing left to sync here.
        # Fenced: a stale epoch raises StaleOwnerError, which propagates
        # to `_drive`'s handler instead of writing a terminal status a
        # later owner may already have written.
        await self._store.set_run_status(
            rs.run.run_id, status, reason=reason, epoch=rs.epoch  # type: ignore[arg-type]
        )
        log_event(
            _log, logging.INFO, "workflow.complete",
            run_id=rs.run.run_id, status=status, reason=reason or "",
        )
        return RunHandle(run_id=rs.run.run_id, status=status, reason=reason)

    async def _settle_siblings(
        self, rs: _RunState, status: str, reason: str | None
    ) -> tuple[str, str | None]:
        """fix/phase2-fanout-sibling-exactly-once: called only from the
        NON-cancel-request branch of ``_finalize`` — the caller already
        decided the run's terminal outcome (a sentinel edge fired, a
        limit breach, a condition error...) while sibling node tasks
        from the same fan-out (``edge_mode: "all"``) may still be
        in-flight, because ``_drive``'s wait loop exits the instant
        ``rs.terminal`` is set, not once every task has finished.

        A sibling that has not yet ISSUED its action's side effect (no
        entry in ``rs.issued_actions``) is safe to cancel outright:
        nothing happened yet. One that HAS issued must not be cut off
        before ITS OWN execution row is durably completed — that window
        (side effect issued, journal maybe even done, but this node's
        own ``complete_execution`` not yet landed) is exactly the gap
        between a ``kill9`` and a resumable ``pending``/``started`` row,
        except this run is about to go terminal and will never be
        resumed to notice it (``resume()`` refuses any non-running/
        parked run). So it is given the chance to finish on its own —
        its own ``_run_node`` path then writes the journal/execution
        rows exactly as it would have outside this whole situation
        (``_complete_node`` already no-ops its edge routing once
        ``rs.terminal`` is set), and ONLY THEN does ``rs.issued_actions``
        drop its entry (see ``_run_node``'s post-``complete_execution``
        pop) — a sibling that finished its journal but not yet that
        write is still, correctly, "issued". Only past a bound (that
        node's own ``timeout_seconds``, else the config default) do we
        give up and treat it like M13's timeout-after-issue: journal
        ``failed``, execution ``escalated`` — and the RUN's own terminal
        status is overridden to ``escalated`` too, since a real side
        effect's outcome is now genuinely unknown.
        """
        if not rs.tasks:
            return status, reason
        not_issued = {
            t for t in rs.tasks if rs.node_by_task.get(t) not in rs.issued_actions
        }
        issued = rs.tasks - not_issued
        await self._cancel_tasks(rs, not_issued)
        if not issued:
            return status, reason
        expired = await asyncio.gather(
            *(self._await_issued_sibling(rs, t) for t in issued)
        )
        rs.tasks -= issued  # every issued task is now resolved, one way or another
        escalated_nodes = sorted(node_id for node_id in expired if node_id is not None)
        if not escalated_nodes:
            return status, reason
        for node_id in escalated_nodes:
            await self._escalate_cancelled_sibling(rs, node_id)
        return (
            "escalated",
            "cancelled_after_issue:unknown_side_effect_state "
            f"({','.join(escalated_nodes)})",
        )

    async def _await_issued_sibling(
        self, rs: _RunState, task: asyncio.Task[None]
    ) -> str | None:
        """Wait for one already-ISSUED sibling task to reach its own
        durable write, bounded by ``_node_wait_bound``. Returns the
        node id if the bound expired — ``asyncio.wait_for`` cancels the
        task itself in that case and waits for it to actually unwind,
        so by the time this returns the task is fully done either way
        and the caller only has to decide what to persist. Returns
        ``None`` if the task resolved naturally within the bound (its
        own code path already wrote everything there is to write)."""
        node_id = rs.node_by_task.get(task)
        bound = self._node_wait_bound(rs, node_id)
        try:
            await asyncio.wait_for(task, timeout=bound)
        except TimeoutError:
            return node_id
        except StaleOwnerError:
            # Phase 2.1: this sibling's own write (begin_execution /
            # journal_begin / complete_execution) was fenced — some
            # LATER acquirer already holds this run. This driver has
            # been fenced too (same rs.epoch everywhere), so it must
            # write nothing further, including no escalation for this
            # node. Propagate unhandled: `_settle_siblings`'s `gather`
            # re-raises it to `_finalize` to `_drive`'s own
            # `except StaleOwnerError` handler, which cancels whatever
            # is left of `rs.tasks` and returns without a terminal
            # write — exactly "stop, the new owner finishes this run".
            raise
        except asyncio.CancelledError:
            # Not expected on this path (nothing else cancels `task`
            # here), but if it happens anyway there is exactly as much
            # uncertainty about the issued side effect as a timeout —
            # handle it the same way rather than letting it propagate
            # and skip the escalation bookkeeping below.
            return node_id
        except Exception:  # noqa: BLE001
            # `_run_node`/`_execute_with_retry` catch everything they
            # expect; a genuine engine bug here would already have
            # surfaced through `_drive`'s own `task.exception()` check
            # before a natural terminal was ever set. Nothing further
            # to do with it in this bounded-wait helper.
            pass
        return None

    def _node_wait_bound(self, rs: _RunState, node_id: str | None) -> float:
        """Spec: 'bounded by each node's timeout_seconds, default from
        config'. Falls back to ``LLMConfig.default_timeout_seconds`` —
        the only process-wide timeout default that exists today, and
        already the documented fallback (ARCHITECTURE.md §4) whenever a
        node omits its own ``timeout_seconds``."""
        if node_id is not None:
            node = rs.doc.node(node_id)
            if node.timeout_seconds is not None:
                return node.timeout_seconds
        return self._config.llm.default_timeout_seconds

    async def _escalate_cancelled_sibling(self, rs: _RunState, node_id: str) -> None:
        """M13-style timeout-after-issue, applied to a sibling whose
        bounded wait (``_await_issued_sibling``) expired: the journal
        row it left `pending` is marked `failed` (outcome unknown, not
        silently re-runnable later), and its execution row — still
        `started`, since its own `_run_node` never reached
        `complete_execution` — is closed out `escalated` so it does not
        sit `started` forever.

        Phase 2.1: both writes carry ``epoch=rs.epoch`` like every
        other run-keyed write in this module, and neither is wrapped in
        a swallow-errors guard — a ``StaleOwnerError`` here means a
        LATER acquirer already holds this run, and must propagate
        uncaught (same as `_await_issued_sibling`'s) so `_finalize`
        writes no terminal status of its own and `_drive`'s
        ``except StaleOwnerError`` handles the rest."""
        seq = rs.issued_actions.pop(node_id, None)
        error = (
            "cancelled_after_issue:unknown_side_effect_state "
            f"(node {node_id!r}'s action was issued but the run reached "
            "a terminal outcome from a sibling before its durable write "
            "landed within the bounded wait)"
        )
        rs.channels[node_id] = {"status": "escalated", "outputs": {}, "error": error}
        if seq is None:
            return
        idem_key = f"{node_id}:{seq}"
        await self._store.journal_complete(
            run_id=rs.run.run_id, idem_key=idem_key, status="failed",
            result={"error": "cancelled_after_issue:unknown_side_effect_state"},
            epoch=rs.epoch,
        )
        await self._store.complete_execution(
            rs.run.run_id, seq, status="escalated", outputs={}, error=error,
            epoch=rs.epoch,
        )

    async def _park(self, rs: _RunState) -> RunHandle:
        await self._teardown_workspace(rs)
        wake = await self._store.refresh_run_wake(rs.run.run_id, epoch=rs.epoch)
        await self._store.set_run_status(rs.run.run_id, "parked", epoch=rs.epoch)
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
            self._run_node_traced(rs, node, seq=seq, start_attempt=start_attempt),
            name=f"wf-{rs.run.run_id[:8]}-{node_id}",
        )
        rs.tasks.add(task)
        rs.node_by_task[task] = node_id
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

    async def _run_node_traced(
        self, rs: _RunState, node: NodeSpec, *, seq: int | None, start_attempt: int
    ) -> None:
        """Telemetry-only wrapper around `_run_node` (plan §5/§3.9):
        opens the `d3bs.node` span for the task's whole lifetime — the
        task-creation boundary in `_schedule`, not `_run_node` itself,
        so `_run_node`'s own carefully-ordered cancellation/epoch-
        fencing logic stays completely untouched. `rs.channels[node.id]`
        is populated by `_complete_node` (called from inside
        `_run_node`, before it returns) on every non-timer path, so it
        reliably reflects this execution's own outcome by the time this
        wrapper's `finally` reads it — an exception/cancellation instead
        propagates through the `with` block unmodified, and a real OTel
        span records that automatically."""
        kind = _node_kind(node)
        t0 = time.monotonic()
        with telemetry.span(
            "d3bs.node", run_id=rs.run.run_id, node=node.id,
            kind=kind, attempt=start_attempt,
        ) as node_span:
            try:
                await self._run_node(rs, node, seq=seq, start_attempt=start_attempt)
            finally:
                status = rs.channels.get(node.id, {}).get("status")
                if status is not None:
                    node_span.set_attribute("status", status)
                    telemetry.counter("d3bs_node_executions_total").add(
                        1, kind=kind, status=status
                    )
                telemetry.histogram("d3bs_node_duration_seconds").record(
                    time.monotonic() - t0
                )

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
                    wake_at = None
                    if node.type == "timer" and node.duration:
                        wake_at = self._clock.now() + timedelta(
                            seconds=parse_duration(node.duration)
                        )
                    elif node.type == "human" and node.timeout:
                        wake_at = self._clock.now() + timedelta(
                            seconds=parse_duration(node.timeout)
                        )
                    seq = await self._store.begin_execution(
                        run_id=run_id, node_id=node.id, node_kind=kind,
                        attempt=start_attempt, wake_at=wake_at, epoch=rs.epoch,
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
                if node.type == "human":
                    # PR 5.1: same durable-park shape as a timer — "a
                    # timer whose completion comes from a person" — the
                    # `started` row IS the mailbox: its outputs_json holds
                    # {prompt, choices} until a decision lands via
                    # `submit_node_input` (engine.resume then completes
                    # it, see `_resume_frontier_row`) or its own optional
                    # `timeout:` elapses. Render the prompt now, the same
                    # ref resolution an action's `with:` args use — a
                    # resolution failure fails the node loudly instead of
                    # parking a gate nobody could ever satisfy.
                    try:
                        prompt = (
                            resolve_value(node.prompt, rs.ctx())
                            if node.prompt is not None
                            else None
                        )
                    except WorkflowRefError as e:
                        resolution_error = f"input resolution failed: {e}"
                        await self._complete_node(
                            rs, node, seq, "failed", {}, resolution_error
                        )
                        fires, rs.pending_fires = rs.pending_fires, []
                        await self._store.complete_execution(
                            run_id, seq, status="failed", outputs={},
                            error=resolution_error, fires=fires, epoch=rs.epoch,
                        )
                        return
                    await self._store.set_execution_outputs(
                        run_id, seq, {"prompt": prompt, "choices": list(node.choices)},
                        epoch=rs.epoch,
                    )
                    rs.open_timers += 1
                    rs.active.discard(node.id)
                    return

                status, outputs, error, usage = await self._execute_with_retry(
                    rs, node, seq=seq, start_attempt=start_attempt
                )
                # M10/2.2: fire edges (in-memory only — updates
                # rs.channels and rs.edge_fires, schedules successor
                # tasks, and stages any newly-fired edges in
                # rs.pending_fires) BEFORE the durable write, so the
                # resulting fire rows can be persisted in the SAME store
                # call as the completion — one durable checkpoint per
                # node ("node completed + its fires" is one write), not
                # two, and fenced by this drive's epoch.
                await self._complete_node(rs, node, seq, status, outputs, error)
                fires, rs.pending_fires = rs.pending_fires, []
                await self._store.complete_execution(
                    run_id, seq,
                    status=status,  # type: ignore[arg-type]
                    outputs=outputs, error=error, token_usage=usage,
                    fires=fires, epoch=rs.epoch,
                )
                # fix/phase2-engine-replay-settle-regressions: this
                # execution's own durable write just landed — clear the
                # issued-actions marker HERE, not the instant the action's
                # journal row went done/failed inside `_execute_action`.
                # `_settle_siblings` reads this dict to tell an issued
                # sibling (must be given a bounded wait, never cancelled
                # outright) from one that never did anything; popping it
                # early left a window — side effect issued, journal done,
                # but THIS write not yet landed — where a sibling that had
                # already durably finished its work was misclassified
                # not-issued and cut off. A no-op if this node never
                # issued an action (timer/agent nodes, or an action that
                # never got as far as `journal_begin`).
                rs.issued_actions.pop(node.id, None)
        except asyncio.CancelledError:
            raise
        finally:
            rs.active.discard(node.id)
            current = asyncio.current_task()
            if current is not None:
                rs.node_by_task.pop(current, None)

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
                await self._store.update_execution_attempt(
                    rs.run.run_id, seq, attempt, epoch=rs.epoch
                )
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
                    run_id=rs.run.run_id, idem_key=f"{node.id}:{seq}", status="failed",
                    epoch=rs.epoch,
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
        except Exception as e:  # noqa: BLE001 - any load failure maps to a failed node, not a crash
            return "failed", {}, f"agent spec load failed: {e}", None
        if node.model is not None and spec is not None:
            # per-node override: drivers read spec.model or the config default
            spec = spec.model_copy(update={"model": node.model})
        stage = StageSpec(
            id=node.id, agent=node.agent, runner=node.runner, outputs=list(node.outputs)
        )
        try:
            result: StageResult = await self._stage_runner(stage, spec, params, workspace)
        except Exception as e:  # noqa: BLE001 - any driver/runner failure maps to a failed node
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
            with_ = await _resolve_bind_refs(node.with_, self._secret_resolver, rs.doc.secrets)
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
            run_id=rs.run.run_id, idem_key=idem_key, exec_seq=seq, action=node.action,
            epoch=rs.epoch,
        )
        # M13: the side effect is ISSUED from this point on — flip the
        # out-parameter BEFORE the (possibly cancelled) call, since a
        # CancelledError aborts this coroutine without ever reaching a
        # `return` that could carry the flag back to the caller.
        issued.value = True
        # fix/phase2-fanout-sibling-exactly-once (+ 2nd-window fix found
        # by PR #65's kill9 property tests): mirror the same fact on
        # `rs`, keyed by node id, so `_finalize` can see it for a task it
        # never runs code inside of — the `_IssueTracker` out-parameter
        # only reaches the caller of THIS coroutine (`_execute_once`),
        # which a cancellation never returns to. NOT cleared here on the
        # journal-done/failed paths below (that was the bug: a sibling
        # that had fully issued its side effect AND journaled it, but
        # whose own `_run_node` had not yet reached ITS `complete_
        # execution` write, was wrongly classified "not issued" and cut
        # off outright). The entry lives until `_run_node` durably
        # completes this execution (cleared right after that write) or,
        # for a sibling `_settle_siblings` gives up on, until `_escalate_
        # cancelled_sibling` reads and clears it explicitly.
        rs.issued_actions[node.id] = seq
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
                run_id=rs.run.run_id, idem_key=idem_key, status="failed", epoch=rs.epoch
            )
            # `rs.issued_actions[node.id]` stays set here on purpose — see
            # its assignment above. `_run_node` clears it once this
            # execution's own `complete_execution` durably lands.
            return "escalated", {}, str(e), None
        except ActionError as e:
            await self._store.journal_complete(
                run_id=rs.run.run_id, idem_key=idem_key, status="failed", epoch=rs.epoch
            )
            return "failed", {}, str(e), None
        except Exception as e:  # noqa: BLE001 - any action failure maps to a failed node
            await self._store.journal_complete(
                run_id=rs.run.run_id, idem_key=idem_key, status="failed", epoch=rs.epoch
            )
            return "failed", {}, f"action raised: {e}", None
        await self._store.journal_complete(
            run_id=rs.run.run_id, idem_key=idem_key, status="done", result=result,
            epoch=rs.epoch,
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
        fired = await self._fire_edges(rs, node, seq)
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
        self, rs: _RunState, node: NodeSpec,
        seq: int,  # noqa: ARG002 - kept for the fire-record contract; see docstring
        *,
        replay_skip_idx: set[int] | None = None,
    ) -> bool:
        """Evaluate outgoing edges in doc order; returns True if any fired.

        ``seq`` is the source execution's own seq — every edge that
        fires here is staged into ``rs.pending_fires`` as an
        ``EdgeFire(edge_index, to_node_id)``; the caller persists them
        (keyed by ``seq``) in the same store call that records the
        completion (fresh fires) or via a standalone
        ``record_edge_fires`` (replay, where the source execution was
        already completed in a previous call/process).

        ``replay_skip_idx`` (H8/2.2, replay only): edge indices that
        already have a fire ROW for this ``seq`` — a structural "this
        one already happened", not a heuristic. Skipped outright: no
        re-evaluation, no re-fire, no double count.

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
        skip_idx = replay_skip_idx or set()
        winners: list[tuple[int, str, str]] = []  # (edge_index, edge_fires key, target)
        for idx, edge in rs.doc.edges_from(node.id):
            if idx in skip_idx:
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
            winners.append((idx, key, edge.to))
            if edge.to in TERMINAL_SENTINELS or node.edge_mode == "first":
                break

        fired_any = False
        for idx, key, target in winners:
            rs.edge_fires[key] = rs.edge_fires.get(key, 0) + 1
            rs.pending_fires.append(EdgeFire(edge_index=idx, to_node_id=target))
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
            fires, rs.pending_fires = rs.pending_fires, []
            await self._store.complete_execution(
                rs.run.run_id, row.seq, status="ok", outputs=fired_at,
                fires=fires, epoch=rs.epoch,
            )
            return True
        if row.node_kind == "human":
            # PR 5.1: `submit_node_input` (API/CLI) merges a decision
            # into this row's outputs OUTSIDE the engine, unfenced, any
            # time the run is parked — resume() is what notices and
            # completes it. A decision always wins over a due timeout
            # (it may have landed after the timeout already elapsed but
            # before anything resumed the run). `force=True` NEVER
            # fabricates a decision — that is a timer-only affordance;
            # only a genuinely due `timeout:` completes an undecided
            # gate on its own.
            outputs = dict(row.outputs)
            if outputs.get("decision") is not None:
                await self._complete_node(rs, node, row.seq, "ok", outputs, None)
                fired_live.add(row.node_id)
                fires, rs.pending_fires = rs.pending_fires, []
                await self._store.complete_execution(
                    rs.run.run_id, row.seq, status="ok", outputs=outputs,
                    fires=fires, epoch=rs.epoch,
                )
                return True
            due = row.wake_at is not None and row.wake_at <= self._clock.now()
            if not due:
                rs.open_timers += 1
                return False
            outputs = {**outputs, "decision": "timeout", "timed_out": True}
            await self._complete_node(rs, node, row.seq, "ok", outputs, None)
            fired_live.add(row.node_id)
            fires, rs.pending_fires = rs.pending_fires, []
            await self._store.complete_execution(
                rs.run.run_id, row.seq, status="ok", outputs=outputs,
                fires=fires, epoch=rs.epoch,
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
                fires, rs.pending_fires = rs.pending_fires, []
                await self._store.complete_execution(
                    rs.run.run_id, row.seq, status="ok", outputs=result,
                    fires=fires, epoch=rs.epoch,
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

        2.2: structural, not a heuristic — for each node's latest
        completed row, ``fired_edge_indices`` says EXACTLY which of its
        own outgoing edges already have a fire row for that seq (a
        direct row lookup, not "did something that looks like this
        edge's target run after it"). Edges without one are unfired by
        definition and get (re-)evaluated; a `first`-mode node with ANY
        fire row already recorded is skipped wholesale, since only one
        of its edges may ever fire.

        ``skip_nodes`` excludes nodes this SAME ``resume()`` call already
        fired in-line (see ``_resume_frontier_row``'s ``fired_live``) —
        reprocessing them here would double their outgoing edges'
        ``edge_fires`` count even though the coalescing guard keeps the
        actual re-execution from happening twice.

        This loop only reconsiders a node's UNFIRED edges —
        ``fired_edge_indices`` says an edge already has a fire row and
        the loop skips it outright (a ``first``-mode node with ANY fire
        row is skipped wholesale). That is correct for deciding whether
        to fire AGAIN, but it means this loop alone can never recover the
        window where the fire genuinely happened (the row is durably
        there) and only its SCHEDULING consequence — the successor's own
        ``begin_execution`` — was lost to a crash between the two writes.
        ``resume()`` covers that separately, structurally, via
        ``stranded_fire_targets`` — see its own call site's docstring for
        why that runs BEFORE this method rather than after it.
        """
        skip = skip_nodes or set()
        stored = await self._store.channels(rs.run.run_id)
        for node_id, row in stored.items():
            if node_id in skip:
                continue
            node = rs.doc.node(node_id)
            already = await self._store.fired_edge_indices(rs.run.run_id, row.seq)
            if node.edge_mode == "first" and already:
                continue  # its single fire already happened
            await self._fire_edges(rs, node, row.seq, replay_skip_idx=already)
            fires, rs.pending_fires = rs.pending_fires, []
            if fires:
                # Standalone insert (2.2): this execution row is already
                # complete from a previous call/process — nothing to
                # bundle these fires with, unlike a fresh completion.
                await self._store.record_edge_fires(
                    rs.run.run_id, row.seq, fires, epoch=rs.epoch
                )
            if rs.terminal is not None:
                return
