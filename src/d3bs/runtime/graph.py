"""``GraphGuide`` — deterministic graph navigation for the export sidecar.

In legacy mode (no ``--workflow``) the sidecar is a passive state
notary: it records whatever the harness's model tells it to, in
whatever order. With a loaded :class:`~d3bs.core.workflow.schema.WorkflowDoc`
(``--workflow``), it additionally enforces the graph — mirroring
``engine.py``'s routing semantics as closely as a stateless, one-node-at-
a-time protocol can:

- **Entry**: the doc's single ``start`` node (``WorkflowDoc.start`` —
  schema validation guarantees it is set and exists).
- **Edge evaluation**: doc order, ``evaluate_condition`` over the exact
  ``{trigger, nodes, run}`` shape ``engine._RunState.ctx()`` builds
  (``nodes`` total over every node id — a node absent from the record
  reads as ``{"status": "pending", "outputs": {}, "error": None}``,
  matching ``engine._load``'s channel pre-population).
- **``edge_mode``**: ``"all"`` collects every true edge in doc order;
  ``"first"`` (and hitting a terminal sentinel) stops at the first.
- **``max_fires``**: an edge whose fire count has reached its cap is
  skipped, exactly like ``engine._fire_edges``' pass 1.
- **Terminal sentinels**: ``done``/``failed``/``escalated`` end the run.

Two kinds of query live here, and the distinction matters:

- :meth:`winners` / :meth:`next_after` are LIVE previews: "if node_id's
  latest record fired its edges right now, against the run's CURRENT
  fire counters, what would win". ``state.py`` calls this exactly once
  per ``checkpoint_node`` commit — before it increments any counter —
  to decide what that node's recording actually routes to, and persists
  the answer onto that node's record (``nodes.<id>.next``).
- :meth:`eligible` / :meth:`terminal_reached` are PURE replays of what
  was already persisted: they read each recorded node's SNAPSHOTTED
  ``next`` (computed exactly once, at that node's own commit time) and
  ``seq`` (the run-wide node-execution counter at that moment), and
  never re-invoke edge conditions or consult live fire counters. This
  is deliberate, not an oversight: `max_fires` is a shared, mutable
  counter, and a source's edges can look different after a LATER,
  unrelated recording increments a counter that source's own condition
  depends on. Re-deriving "eligible" from a live recompute would let a
  later event retroactively erase the very fire that just legitimately
  happened (the target this node's commit just routed to could vanish
  from `eligible()` moments later, without ever having been consumed) —
  replaying the frozen snapshot instead makes `eligible()` agree with
  the `next` the commit that produced it actually returned, always.

Consumption ("has this specific firing already been acted on"): a
target is eligible only while its own last recording (if any) is OLDER
— by ``seq`` — than the source's latest one. ``engine._schedule``
achieves the same "don't re-enter an already-scheduled node" guarantee
via an in-memory ``active`` set that lives only for one drive; this
sidecar's checkpoint protocol is strictly sequential and can be
crash-resumed, so it has no such in-memory state — the ``seq`` ordering
is the persisted equivalent. A source that genuinely re-executes (a
loop iteration) gets a fresh, higher ``seq`` and a fresh ``next``
snapshot, making its targets eligible again — "cycles are allowed; a
node already recorded may be eligible again via a loop-back edge" —
without ever re-listing a target that was already recorded off the same
firing.

This module is pure and side-effect-free: every method takes the
sidecar's state dict (``state.py``'s ``RunStateFile`` JSON, deserialized)
as a plain argument and returns a fresh value — it never writes
anything. ``RunStateFile`` owns all persistence and decides what of this
module's output to commit.

Vendor-neutral and engine-free by construction: this module imports only
``core.workflow.schema`` / ``core.workflow.conditions`` — never
``engine.py`` (the real engine has async scheduling, retries, and store
I/O this sidecar does not replicate; importing it here would be a sign
this module started depending on control flow it must instead re-derive
statelessly from the state file) and never ``claude_agent_sdk``
(enforced by ``tests/unit/test_runtime_graph.py``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..core.workflow.conditions import ConditionError, evaluate_condition
from ..core.workflow.schema import TERMINAL_SENTINELS, WorkflowDoc, load_workflow_doc


class GraphError(RuntimeError):
    """An edge condition failed to evaluate while computing graph routing."""


def _edge_key(from_id: str, to_id: str, idx: int) -> str:
    """Mirrors ``engine._fire_edges``' ``f"{edge.from_}->{edge.to}[{idx}]"``
    — same shape, so a state file's ``fires`` counters read the same way
    a human comparing them to the engine's own ``edge_fires`` would
    expect."""
    return f"{from_id}->{to_id}[{idx}]"


def load_graph_doc(path: str | Path) -> WorkflowDoc:
    """Load a pack's workflow document (JSON or YAML — JSON is a YAML
    subset, so one parser handles both) with d3bs's strict schema
    loader. Deliberately NOT ``load_workflow_yaml``: that expands
    ``${VAR}`` against the server environment, which is right for a
    user-authored engine doc but wrong here — a pack's ``workflow.json``
    must behave identically regardless of which machine happens to run
    ``d3bs-runtime``.
    """
    import yaml

    text = Path(path).read_text(encoding="utf-8")
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: workflow document must be a mapping")
    return load_workflow_doc(raw)


class GraphGuide:
    """Deterministic, side-effect-free graph navigation for one WorkflowDoc."""

    def __init__(self, doc: WorkflowDoc) -> None:
        self._doc = doc

    @property
    def doc(self) -> WorkflowDoc:
        return self._doc

    def entry_nodes(self) -> list[str]:
        """The workflow's entry point (``WorkflowDoc.start``), as a list
        for symmetry with ``eligible()``'s return shape."""
        assert self._doc.start is not None  # schema validation guarantees this
        return [self._doc.start]

    # ------------------------------------------------------------------
    #  Live previews (see the module docstring)
    # ------------------------------------------------------------------

    def _ctx(self, state: dict[str, Any]) -> dict[str, Any]:
        """Same shape as ``engine._RunState.ctx()``: ``{trigger, nodes,
        run}``."""
        nodes: dict[str, Any] = {
            n.id: {"status": "pending", "outputs": {}, "error": None}
            for n in self._doc.nodes
        }
        for node_id, rec in (state.get("nodes") or {}).items():
            if node_id in nodes:
                nodes[node_id] = {
                    "status": rec.get("status", "pending"),
                    "outputs": rec.get("outputs") or {},
                    "error": rec.get("error"),
                }
        run = {
            "id": state.get("run_id"),
            "workflow": state.get("workflow"),
            "started_at": state.get("created_at"),
        }
        return {"trigger": state.get("trigger") or {}, "nodes": nodes, "run": run}

    def winners(self, node_id: str, state: dict[str, Any]) -> list[tuple[int, str, str]]:
        """``(edge_index, edge_key, target)`` for ``node_id``'s fired
        edges, evaluated against its LATEST recorded outputs and the
        run's CURRENT fire counters — mirrors ``engine._fire_edges``'
        pass 1 exactly: doc order, ``max_fires`` (read-only here; the
        caller commits the increment), condition truthiness, and the
        ``edge_mode == "first"`` / terminal-sentinel early stop.

        Raises :class:`GraphError` (never a bare ``ConditionError``) if a
        condition fails to evaluate — the engine's equivalent
        (``_fire_edges``) ends the run ``failed`` on this; the caller
        here decides what that means for the checkpoint protocol.
        """
        node = self._doc.node(node_id)
        fires = state.get("fires") or {}
        ctx = self._ctx(state)
        result: list[tuple[int, str, str]] = []
        for idx, edge in self._doc.edges_from(node_id):
            key = _edge_key(edge.from_, edge.to, idx)
            if edge.max_fires is not None and int(fires.get(key, 0)) >= edge.max_fires:
                continue
            if edge.if_ is not None:
                try:
                    ok = evaluate_condition(
                        edge.if_,
                        trigger=ctx["trigger"], nodes=ctx["nodes"], run=ctx["run"],
                    )
                except ConditionError as e:
                    raise GraphError(f"{key}: {e}") from e
                if not ok:
                    continue
            result.append((idx, key, edge.to))
            if edge.to in TERMINAL_SENTINELS or node.edge_mode == "first":
                break
        return result

    def next_after(self, node_id: str, state: dict[str, Any]) -> list[str]:
        """Targets (terminal sentinels included) of ``node_id``'s fired
        edges, evaluated against its latest recorded outputs and the
        run's current fire counters."""
        return [target for _, _, target in self.winners(node_id, state)]

    # ------------------------------------------------------------------
    #  Snapshot replays (see the module docstring)
    # ------------------------------------------------------------------

    def terminal_reached(self, state: dict[str, Any]) -> str | None:
        """The terminal sentinel the most recently recorded node's
        SNAPSHOTTED ``next`` reached, if any — ``None`` if that recording
        did not route to ``done``/``failed``/``escalated`` (or nothing
        has been recorded yet). Reads ``nodes.<id>.next`` as persisted at
        that node's own commit time; never re-evaluates conditions."""
        history = state.get("history") or []
        if not history:
            return None
        last_node_id = history[-1].get("node_id")
        if not isinstance(last_node_id, str):
            return None
        rec = (state.get("nodes") or {}).get(last_node_id)
        if rec is None:
            return None
        next_ids = rec.get("next") or []
        if next_ids and next_ids[-1] in TERMINAL_SENTINELS:
            sentinel = next_ids[-1]
            return sentinel if isinstance(sentinel, str) else None
        return None

    def eligible(self, state: dict[str, Any]) -> list[str]:
        """Every node id currently eligible for the next
        ``checkpoint_node`` call: the entry node (until its first
        recording), plus every node that is the not-yet-consumed target
        of some already-recorded source's SNAPSHOTTED ``next`` (see the
        module docstring for why this replays a snapshot instead of
        re-evaluating conditions live).
        """
        nodes_state = state.get("nodes") or {}
        result: set[str] = set()
        for entry in self.entry_nodes():
            if entry not in nodes_state:
                result.add(entry)
        for source_rec in nodes_state.values():
            source_seq = source_rec.get("seq")
            for target in source_rec.get("next") or []:
                if not isinstance(target, str) or target in TERMINAL_SENTINELS:
                    continue
                target_rec = nodes_state.get(target)
                if target_rec is None:
                    result.add(target)
                    continue
                target_seq = target_rec.get("seq")
                if source_seq is None or target_seq is None or target_seq < source_seq:
                    result.add(target)
        return sorted(result)


__all__ = ["GraphError", "GraphGuide", "load_graph_doc"]
