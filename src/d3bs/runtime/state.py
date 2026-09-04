"""The export-mode checkpoint protocol — `.d3bs-run.json`.

Legacy mode (no loaded graph): the runtime is a *state notary*, not an
engine — the harness's model follows the runbook and records node
results here; `checkpoint_read` gives it the same ``$nodes.*`` view the
real engine derives from its SQLite store (``nodes.<id> = {"status",
"outputs", "error"}``; a node absent from ``nodes`` is status
``pending``). State survives a killed harness session — re-running
`checkpoint_init` with the same workflow resumes. Budget semantics here
are v0, instructed-not-enforced: when limits were given at init and the
execution budget is exhausted, ``record_node`` still records but returns
a loud ``budget_exceeded`` warning instructing the model to stop and
escalate — a hard sidecar error inside a foreign harness is the worse
failure mode. This mode is UNCHANGED by graph awareness below — every
behavior in this docstring stays byte-identical when no ``GraphGuide``
is supplied.

Graph mode (``RunStateFile(path, guide=GraphGuide(doc))`` — wired by
``d3bs-runtime --workflow <path>``, see ``__init__.py``): the sidecar
additionally enforces the workflow graph (``runtime/graph.py``):
``init`` validates the workflow name and required trigger inputs and
seeds ``limits`` from the doc; ``record_node`` refuses a record for a
node that is not currently eligible (naming the eligible set instead),
computes what fires next from the node's own outputs, auto-detects a
terminal sentinel and sets the run status, and turns the execution
budget from a warning into a HARD stop — once exhausted, the only
accepted record is one with ``run_status: "escalated"``. See
``GraphGuide`` for the routing semantics themselves; this module only
decides what to persist and when to refuse.

Atomicity: serialize → write ``<file>.tmp-<pid>`` → ``os.replace``
(atomic on POSIX), all read-modify-write under one ``anyio.Lock``.
Single harness session per pack directory is the documented assumption;
there is no cross-process lock in v0.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anyio

from ..core.workflow.schema import TERMINAL_SENTINELS, parse_duration
from .graph import GraphError, GraphGuide

_SCHEMA_VERSION = 0
_HISTORY_CAP = 500

_NODE_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")  # mirrors schema.py's _ID_RE
_NODE_STATUSES = frozenset({"ok", "failed", "escalated"})
_RUN_STATUSES = frozenset({"done", "failed", "escalated"})

# Mirrors builtin_actions._RUN_ID_RE — the run id this file hands back via
# current_run_id() ends up unquoted-adjacent in git_commit_all's shell
# string (C1); a state file a foreign harness's model can edit must never
# be able to smuggle something that regex wouldn't already accept.
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


class StateError(RuntimeError):
    """A checkpoint operation was invalid (bad status, wrong workflow, ...)."""


def _now() -> str:
    return datetime.now(UTC).isoformat()


class RunStateFile:
    """Atomic JSON-file backend for the checkpoint tools.

    ``guide``, when given, switches on graph awareness (see the module
    docstring) — ``None`` (the default) is the original, passive-notary
    behavior, unchanged.
    """

    def __init__(self, path: str | Path = ".d3bs-run.json", *, guide: GraphGuide | None = None) -> None:
        self._path = Path(path).expanduser().resolve()
        self._lock = anyio.Lock()
        self._guide = guide

    @property
    def path(self) -> Path:
        return self._path

    @property
    def guide(self) -> GraphGuide | None:
        return self._guide

    # ------------------------------------------------------------------

    def _load(self) -> dict[str, Any] | None:
        if not self._path.exists():
            return None
        data: dict[str, Any] = json.loads(self._path.read_text(encoding="utf-8"))
        run_id = data.get("run_id")
        if run_id is not None and not _RUN_ID_RE.match(str(run_id)):
            # The harness's model can edit this file; a run_id that fails
            # this shape check must never reach git_commit_all (C1).
            raise StateError(
                f"state file {self._path} has an invalid run_id {run_id!r}; "
                f"expected to match {_RUN_ID_RE.pattern}"
            )
        return data

    def _write(self, state: dict[str, Any]) -> None:
        state["updated_at"] = _now()
        tmp = self._path.with_name(f"{self._path.name}.tmp-{os.getpid()}")
        tmp.write_text(json.dumps(state, indent=1), encoding="utf-8")
        os.replace(tmp, self._path)

    def current_run_id(self) -> str | None:
        """Best-effort synchronous read (used for the D3bs-Run-Id trailer).

        "Best-effort" covers a missing/unreadable/corrupt file only — an
        invalid run_id is a hard StateError, not silently swallowed, so a
        tampered state file can never hand git_commit_all a value that
        skipped validation.
        """
        try:
            state = self._load()
        except (OSError, json.JSONDecodeError):
            return None
        return state.get("run_id") if state else None

    # ------------------------------------------------------------------
    #  Budget (graph mode only — legacy mode keeps its soft warning,
    #  computed inline in `record_node` below exactly as before)
    # ------------------------------------------------------------------

    def _budget_breach(self, state: dict[str, Any]) -> str | None:
        """``"max_node_executions"`` | ``"max_duration"`` | ``None`` —
        graph mode's hard-stop gate, checked against the state as loaded
        (i.e. BEFORE the call under consideration is counted): once
        either cap was already reached by a PRIOR call, this call is
        the one that must refuse (unless it escalates)."""
        limits = state.get("limits") or {}
        max_exec = limits.get("max_node_executions")
        if max_exec is not None:
            used = int((state.get("counts") or {}).get("node_executions", 0))
            if used >= int(max_exec):
                return "max_node_executions"
        max_duration = limits.get("max_duration")
        if max_duration:
            try:
                cap_seconds = parse_duration(str(max_duration))
            except ValueError:
                return None
            created = state.get("created_at")
            if not created:
                return None
            try:
                created_dt = datetime.fromisoformat(created)
            except ValueError:
                return None
            elapsed = (datetime.now(UTC) - created_dt).total_seconds()
            if elapsed >= cap_seconds:
                return "max_duration"
        return None

    # ------------------------------------------------------------------

    async def init(
        self,
        workflow: str,
        *,
        inputs: dict[str, Any] | None = None,
        limits: dict[str, Any] | None = None,
        fresh: bool = False,
    ) -> dict[str, Any]:
        guide = self._guide
        if guide is not None and workflow != guide.doc.workflow:
            raise StateError(
                f"workflow {workflow!r} does not match the loaded graph "
                f"{guide.doc.workflow!r} (--workflow points at a different pack)"
            )
        payload_inputs = dict(inputs or {})
        if guide is not None:
            missing = [
                k for k in guide.doc.trigger.required_inputs() if k not in payload_inputs
            ]
            if missing:
                raise StateError(
                    f"missing required trigger inputs: {missing} "
                    f"(workflow {workflow!r})"
                )
        async with self._lock:
            existing = self._load()
            if existing is not None and not fresh:
                if existing.get("workflow") != workflow:
                    raise StateError(
                        f"state file {self._path} belongs to workflow "
                        f"{existing.get('workflow')!r}; pass fresh=true or use a "
                        "different --state-file"
                    )
                if existing.get("status") == "running":
                    if guide is not None:
                        existing = dict(existing)
                        existing["eligible"] = guide.eligible(existing)
                    return existing  # crash-resume: continue where we left off
                # terminal state present: archive it and start over
                fresh = True
            if existing is not None and fresh:
                backup = self._path.with_name(
                    f"{self._path.name}.bak-{int(time.time())}"
                )
                os.replace(self._path, backup)
            state: dict[str, Any] = {
                "version": _SCHEMA_VERSION,
                "workflow": workflow,
                "run_id": "exp-" + secrets.token_hex(4),
                "created_at": _now(),
                "updated_at": _now(),
                "status": "running",
                "trigger": payload_inputs,
                "limits": dict(limits or {}),
                "counts": {"node_executions": 0},
                "nodes": {},
                "history": [],
            }
            if guide is not None:
                doc_limits = guide.doc.limits
                state["limits"] = {
                    "max_node_executions": doc_limits.max_node_executions,
                    "max_duration": doc_limits.max_duration,
                    "max_llm_calls": doc_limits.max_llm_calls,
                    **(limits or {}),  # explicit args override the doc's defaults
                }
                state["fires"] = {}
                state["doc_sha256"] = _sha256_hex(guide.doc.model_dump_json(by_alias=True))
            self._write(state)
            result = dict(state)
            if guide is not None:
                result["eligible"] = guide.eligible(state)
            return result

    async def record_node(
        self,
        node_id: str,
        status: str,
        *,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        run_status: str | None = None,
    ) -> dict[str, Any]:
        if status not in _NODE_STATUSES:
            raise StateError(
                f"invalid node status {status!r}; expected one of "
                f"{sorted(_NODE_STATUSES)}"
            )
        if not _NODE_ID_RE.match(node_id):
            raise StateError(f"invalid node_id {node_id!r}")
        if run_status is not None and run_status not in _RUN_STATUSES:
            raise StateError(
                f"invalid run_status {run_status!r}; expected one of "
                f"{sorted(_RUN_STATUSES)}"
            )
        guide = self._guide
        async with self._lock:
            state = self._load()
            if state is None:
                raise StateError("no run state: call checkpoint_init first")

            if guide is not None:
                try:
                    node_spec = guide.doc.node(node_id)
                except KeyError:
                    raise StateError(
                        f"node {node_id!r} is not in workflow "
                        f"{state.get('workflow')!r}"
                    ) from None
                breach = self._budget_breach(state)
                eligible_now = guide.eligible(state)
                if breach is not None:
                    if run_status != "escalated":
                        raise StateError(
                            f"execution budget exhausted ({breach}). Call "
                            f"checkpoint_node again with node_id={node_id!r}, "
                            'status="escalated", run_status="escalated" — '
                            "that is the ONLY record now accepted. Then stop "
                            "and report to the user (eligible nodes ignored "
                            f"while the budget is exhausted: {eligible_now})"
                        )
                    # else: an explicit escalation bypasses the eligibility
                    # gate AND the human-node outputs check below outright
                    # — the model must always be able to force-stop.
                else:
                    if node_id not in eligible_now:
                        if eligible_now:
                            raise StateError(
                                f"node {node_id!r} is not eligible for "
                                "checkpoint_node right now — do not retry "
                                "it. Call checkpoint_node again with "
                                f"node_id={eligible_now[0]!r} (one of the "
                                "currently eligible node id(s): "
                                f"{eligible_now}). If unsure which one to "
                                "use or why, call checkpoint_next first — "
                                "it reports this same eligible list without "
                                "recording anything."
                            )
                        raise StateError(
                            f"node {node_id!r} is not eligible for "
                            "checkpoint_node right now, and no node is "
                            "currently eligible — the run has most likely "
                            "already reached a terminal status. Call "
                            "checkpoint_next (or checkpoint_read) to "
                            "confirm; if the run is done/failed/escalated, "
                            "STOP calling checkpoint_node and report the "
                            "result to the user instead."
                        )
                    # PR 5.1 (`type: human`, merged): the routing edges
                    # read $nodes.<id>.outputs.decision — an omitted or
                    # invalid decision would silently fall through every
                    # edge condition as `undefined`/`None`, stalling the
                    # run with no eligible node and no explanation. Catch
                    # it here instead, with the same "name the exact fix"
                    # shape as the eligibility refusals above. `"timeout"`
                    # is accepted iff the node itself declares a
                    # `timeout:` — mirrors `_human_node`'s runbook
                    # rendering (export/runbook.py) and the engine's own
                    # RESERVED_CHOICE fabrication on an unattended timeout.
                    if node_spec.type == "human":
                        allowed = set(node_spec.choices)
                        if node_spec.timeout is not None:
                            allowed.add("timeout")
                        decision = (outputs or {}).get("decision")
                        if decision not in allowed:
                            raise StateError(
                                f"human node {node_id!r} requires "
                                f"outputs.decision to be one of {sorted(allowed)}"
                                f"; got {decision!r}. Ask the user for "
                                "their actual decision (per the runbook's "
                                "STOP-and-ask instruction), then call "
                                f"checkpoint_node again with node_id="
                                f"{node_id!r} and a valid outputs.decision "
                                "— do not guess or invent one."
                            )

            counts = state.setdefault("counts", {"node_executions": 0})
            counts["node_executions"] = int(counts.get("node_executions", 0)) + 1
            node = state.setdefault("nodes", {}).setdefault(
                node_id, {"executions": 0}
            )
            node.update(
                {
                    "status": status,
                    "outputs": dict(outputs or {}),
                    "error": error,
                    "executions": int(node.get("executions", 0)) + 1,
                    "last_at": _now(),
                }
            )
            if guide is not None:
                node["seq"] = counts["node_executions"]
            history = state.setdefault("history", [])
            history.append(
                {
                    "seq": counts["node_executions"],
                    "node_id": node_id,
                    "status": status,
                    "at": _now(),
                }
            )
            if len(history) > _HISTORY_CAP:
                del history[: len(history) - _HISTORY_CAP]

            next_ids: list[str] = []
            if guide is not None:
                try:
                    winners = guide.winners(node_id, state)
                except GraphError as e:
                    if run_status is None:
                        # Determining "what happens next" IS the point —
                        # the engine's equivalent (_fire_edges) ends the
                        # run `failed` on exactly this; an explicit
                        # run_status (e.g. a forced escalation) is still
                        # honored below without routing.
                        raise StateError(str(e)) from e
                    winners = []
                fires = state.setdefault("fires", {})
                for _, key, target in winners:
                    fires[key] = int(fires.get(key, 0)) + 1
                    next_ids.append(target)
                sentinel = next((t for t in next_ids if t in TERMINAL_SENTINELS), None)
                if run_status is None and sentinel is not None:
                    run_status = sentinel
                # Snapshot this commit's routing decision onto the node's
                # own record — `eligible()`/`terminal_reached()` replay
                # THIS list rather than re-evaluating conditions against
                # whatever the shared `fires` counters look like later
                # (see graph.py's module docstring for why that matters).
                node["next"] = next_ids

            if run_status is not None:
                state["status"] = run_status
            self._write(state)

            result: dict[str, Any] = {
                "recorded": True,
                "run_id": state["run_id"],
                "counts": dict(counts),
                "run_status": state["status"],
            }
            if guide is not None:
                result["next"] = next_ids
                result["eligible"] = guide.eligible(state)
                limits = state.get("limits") or {}
                result["budget"] = {
                    "used": counts["node_executions"],
                    "max": limits.get("max_node_executions"),
                }
            else:
                max_exec = (state.get("limits") or {}).get("max_node_executions")
                if max_exec is not None and counts["node_executions"] >= int(max_exec):
                    result["budget_exceeded"] = True
                    result["warning"] = (
                        f"execution budget exhausted "
                        f"({counts['node_executions']}/{max_exec}): stop now, mark "
                        "the run escalated via checkpoint_node's run_status, and "
                        "report to the user."
                    )
            return result

    async def read(self) -> dict[str, Any]:
        async with self._lock:
            state = self._load()
            if state is None:
                return {
                    "status": "no_run",
                    "note": "call checkpoint_init first",
                }
            return state

    async def frontier(self) -> dict[str, Any]:
        """``checkpoint_next``'s backing query: the current routing view
        without recording anything — ``{status, eligible, last_node,
        budget}``. Works in legacy mode too (``eligible`` is then always
        empty — there is no graph to derive it from)."""
        guide = self._guide
        async with self._lock:
            state = self._load()
            if state is None:
                return {
                    "status": "no_run",
                    "eligible": guide.entry_nodes() if guide is not None else [],
                    "last_node": None,
                    "budget": None,
                }
            history = state.get("history") or []
            last_node = history[-1]["node_id"] if history else None
            eligible = guide.eligible(state) if guide is not None else []
            limits = state.get("limits") or {}
            return {
                "status": state.get("status"),
                "eligible": eligible,
                "last_node": last_node,
                "budget": {
                    "used": int((state.get("counts") or {}).get("node_executions", 0)),
                    "max": limits.get("max_node_executions"),
                },
            }


def _sha256_hex(text: str) -> str:
    import hashlib

    return hashlib.sha256(text.encode("utf-8")).hexdigest()
