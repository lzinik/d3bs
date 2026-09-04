"""The conversational canvas copilot: chat turns that edit a workflow
document through a small tool vocabulary.

SDK-free, driver-agnostic (mirrors ``runtime/server.py::build_server``:
every tool is an ``async def`` closing over the session). One HTTP
request = one **turn**: the model gets the current document + the
conversation transcript in its prompt, edits via the canvas tools
(each call deep-validated, catalog-checked with valid alternatives
named, applied to the caller-owned :class:`GraphSession`), and its
final prose is the reply. The session is owned by the endpoint, so
applied mutations survive a driver timeout/failure — a turn never
loses edits, and prose-only (explain) turns are ordinary successes.
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Callable
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

from .agent_loader import AgentSpec
from .builder import (
    _SCHEMA_CHEAT_SHEET,
    TRIGGER_PROVIDERS,
    BuilderContext,
    _actions_catalog_text,
    _agents_catalog_text,
    doc_to_yaml,
    needs_setup,
    validate_generated,
)
from .pipeline import StageResult, StageRunner, StageSpec
from .toolcore import SessionTool, payload_text, validate_tool_args
from .workflow.schema import (
    BACKOFF_SECONDS_CAP,
    CONDITION_MAX_LEN,
    MAX_DURATION_CAP_DAYS,
    MAX_FIRES_CAP,
    MAX_LLM_CALLS_CAP,
    MAX_NODE_EXECUTIONS_CAP,
    NODE_TIMEOUT_SECONDS_CAP,
    RETRY_MAX_CAP,
    TERMINAL_SENTINELS,
    parse_duration,
)

_log = logging.getLogger(__name__)

#: Assistant-message turn cap per chat turn (tool calls + the closing
#: prose all fit comfortably; exhaustion is normalized, not fatal).
MAX_TURN_ITERATIONS = 24
TURN_TIMEOUT_SECONDS = 240.0

_ID_PATTERN = r"^[a-z][a-z0-9_]{0,63}$"


# ---------------------------------------------------------------------------
#  Tool argument models (deep validation; shallow shapes advertised)
# ---------------------------------------------------------------------------


class AddNodeArgs(BaseModel):
    id: str = Field(..., pattern=_ID_PATTERN)
    kind: Literal["agent", "action", "timer", "human"]
    agent: str = ""
    model: str = ""
    action: str = ""
    duration: str = ""
    #: human kind only (PR 5.1).
    prompt: str = ""
    choices: list[str] = Field(default_factory=list)
    timeout: str = ""
    params: dict[str, str] = Field(default_factory=dict)


class UpdateNodeArgs(BaseModel):
    id: str
    agent: str | None = None
    model: str | None = None
    action: str | None = None
    duration: str | None = None
    #: human kind only (PR 5.1); empty string/list treated as "not
    #: provided" like every other field here — use `clear` to remove.
    prompt: str | None = None
    choices: list[str] | None = None
    timeout: str | None = None
    params: dict[str, str] | None = None
    retry_max: int | None = Field(default=None, ge=0, le=RETRY_MAX_CAP)
    retry_backoff_seconds: float | None = Field(default=None, ge=0, le=BACKOFF_SECONDS_CAP)
    # The tighter per-attempt cap for agent nodes (AGENT_TIMEOUT_SECONDS_CAP)
    # is type-dependent and this model doesn't know the node's kind yet —
    # it is enforced when the full document is validated (validate_graph /
    # _error_count_line), same as every other cross-field node rule here
    # (e.g. "model: requires agent:").
    timeout_seconds: float | None = Field(default=None, gt=0, le=NODE_TIMEOUT_SECONDS_CAP)
    edge_mode: Literal["all", "first"] | None = None
    outputs: list[str] | None = None
    #: field names to remove from the node spec entirely.
    clear: list[str] = Field(default_factory=list)


class RemoveNodeArgs(BaseModel):
    id: str


class RenameNodeArgs(BaseModel):
    id: str
    new_id: str = Field(..., pattern=_ID_PATTERN)


class ConnectEdgeArgs(BaseModel):
    from_: str = Field(..., alias="from")
    to: str
    if_: str = Field(default="", alias="if", max_length=CONDITION_MAX_LEN)
    max_fires: int | None = Field(default=None, ge=1, le=MAX_FIRES_CAP)

    model_config = {"populate_by_name": True}


class UpdateEdgeArgs(BaseModel):
    index: int = Field(..., ge=0)
    if_: str | None = Field(default=None, alias="if", max_length=CONDITION_MAX_LEN)
    max_fires: int | None = Field(default=None, ge=1, le=MAX_FIRES_CAP)
    clear: list[Literal["if", "max_fires"]] = Field(default_factory=list)

    model_config = {"populate_by_name": True}


class RemoveEdgeArgs(BaseModel):
    index: int = Field(..., ge=0)


class SetWorkflowMetaArgs(BaseModel):
    description: str | None = None
    limits: dict[str, float | int | str] | None = None
    trigger_type: Literal["manual", "webhook", "schedule"] | None = None
    trigger_provider: str | None = None
    trigger_events: list[str] | None = None
    trigger_inputs: dict[str, str] | None = None
    trigger_map: dict[str, str] | None = None
    #: schedule trigger only — a standard 5-field cron expression.
    trigger_cron: str | None = None
    #: schedule trigger only — an IANA zone name (default "UTC").
    trigger_timezone: str | None = None

    @model_validator(mode="after")
    def _check_limits_caps(self) -> SetWorkflowMetaArgs:
        """M2: `limits` merges into the document verbatim (`set_workflow_meta`
        below) — reject an out-of-range value here, with the same cap and
        the same wording `LimitsSpec` (workflow/schema.py) would use, so
        the model gets one consistent repair bounce regardless of whether
        the doc was caught here or at validate_graph time."""
        if not self.limits:
            return self
        for key, cap in (
            ("max_node_executions", MAX_NODE_EXECUTIONS_CAP),
            ("max_llm_calls", MAX_LLM_CALLS_CAP),
        ):
            if key not in self.limits:
                continue
            value = self.limits[key]
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"limits.{key}: must be a number")
            if not (0 <= value <= cap):
                raise ValueError(f"limits.{key}: must be between 0 and {cap}")
        if "max_duration" in self.limits:
            value = self.limits["max_duration"]
            if not isinstance(value, str):
                raise ValueError("limits.max_duration: must be a duration string like '2h'")
            try:
                seconds = parse_duration(value)
            except ValueError as e:
                raise ValueError(f"limits.max_duration: {e}") from e
            cap_seconds = MAX_DURATION_CAP_DAYS * 86400
            if seconds > cap_seconds:
                raise ValueError(
                    f"limits.max_duration: {value!r} exceeds the "
                    f"{MAX_DURATION_CAP_DAYS}d cap ({seconds:.0f}s > {cap_seconds}s)"
                )
        return self


class EmptyArgs(BaseModel):
    pass


# ---------------------------------------------------------------------------
#  The session
# ---------------------------------------------------------------------------


class GraphSession:
    """The caller-owned working document for one chat turn."""

    def __init__(
        self,
        doc: dict[str, Any],
        ctx: BuilderContext,
        on_mutation: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.doc: dict[str, Any] = copy.deepcopy(doc)
        self.ctx = ctx
        self.mutations: list[dict[str, str]] = []
        self._on_mutation = on_mutation

    # -- helpers -------------------------------------------------------

    @property
    def changed(self) -> bool:
        return bool(self.mutations)

    def _nodes(self) -> list[dict[str, Any]]:
        return [n for n in self.doc.setdefault("nodes", []) if isinstance(n, dict)]

    def _edges(self) -> list[dict[str, Any]]:
        return [e for e in self.doc.setdefault("edges", []) if isinstance(e, dict)]

    def _node(self, node_id: str) -> dict[str, Any] | None:
        for node in self._nodes():
            if node.get("id") == node_id:
                return node
        return None

    def _record(self, tool: str, summary: str) -> None:
        mutation = {"tool": tool, "summary": summary}
        self.mutations.append(mutation)
        if self._on_mutation is not None:
            # The observer payload additionally carries a snapshot of the
            # session doc AFTER this mutation (the stream's live-preview
            # frames); session.mutations — and thus the turn result —
            # stays {tool, summary} only.
            payload: dict[str, Any] = dict(mutation)
            payload["doc"] = copy.deepcopy(self.doc)
            try:
                self._on_mutation(payload)
            except Exception:  # an observer must never corrupt the turn
                _log.exception("on_mutation observer failed")

    def _error_count_line(self) -> str:
        errors, structured = validate_generated(self.doc, self.ctx)
        count = max(len(errors), len(structured))
        if count == 0:
            return "Document is currently valid."
        return (
            f"Document currently has {count} validation error"
            f"{'' if count == 1 else 's'} (call validate_graph for details)."
        )

    def _check_secret_refs(self, values: dict[str, str]) -> str | None:
        for v in values.values():
            if "${" in v:
                return (
                    f"Error: {v!r} — ${{VAR}}/${{secret:...}} references are not "
                    "allowed; connectors are configured separately."
                )
        return None

    # -- mutations -----------------------------------------------------

    def add_node(self, a: AddNodeArgs) -> str:
        if self._node(a.id) is not None:
            return f"Error: a node with id {a.id!r} already exists."
        if a.id in TERMINAL_SENTINELS:
            return f"Error: {a.id!r} is a terminal sentinel, not a node id."
        if secret := self._check_secret_refs(a.params):
            return secret
        spec: dict[str, Any] = {"id": a.id, "type": a.kind}
        if a.kind == "agent":
            if not a.agent:
                return "Error: agent nodes need `agent` — pick one from the catalog."
            if a.agent not in set(self.ctx.agent_names):
                return f"Error: unknown agent {a.agent!r}; available: {self.ctx.agent_names}"
            spec["agent"] = a.agent
            if a.model:
                spec["model"] = a.model
            if a.params:
                spec["inputs"] = dict(a.params)
        elif a.kind == "action":
            if not a.action:
                return "Error: action nodes need `action` — pick one from the catalog."
            if a.action not in set(self.ctx.action_names):
                return f"Error: unknown action {a.action!r}; available: {self.ctx.action_names}"
            spec["action"] = a.action
            if a.params:
                spec["with"] = dict(a.params)
        elif a.kind == "human":
            if a.prompt and (secret := self._check_secret_refs({"prompt": a.prompt})):
                return secret
            if a.prompt:
                spec["prompt"] = a.prompt
            if a.choices:
                spec["choices"] = list(a.choices)
            if a.timeout:
                spec["timeout"] = a.timeout
        else:
            if not a.duration:
                return "Error: timer nodes need `duration` (e.g. 15m)."
            spec["duration"] = a.duration
        self.doc.setdefault("nodes", []).append(spec)
        self._record("add_node", f"added {a.kind} node {a.id}")
        return f"Added {a.kind} node {a.id!r}. {self._error_count_line()}"

    def update_node(self, a: UpdateNodeArgs) -> str:
        node = self._node(a.id)
        if node is None:
            ids = [n.get("id") for n in self._nodes()]
            return f"Error: no node {a.id!r}; existing nodes: {ids}"
        # Shallow advertised schemas carry no optionality, so models
        # routinely send every field — treat empty string/dict as "not
        # provided" (use `clear` to remove a field explicitly).
        agent = a.agent or None
        model = a.model or None
        action = a.action or None
        duration = a.duration or None
        prompt = a.prompt or None
        choices = a.choices if a.choices else None
        timeout = a.timeout or None
        params = a.params if a.params else None
        if agent is not None and agent not in set(self.ctx.agent_names):
            return f"Error: unknown agent {agent!r}; available: {self.ctx.agent_names}"
        if action is not None and action not in set(self.ctx.action_names):
            return f"Error: unknown action {action!r}; available: {self.ctx.action_names}"
        if params is not None and (secret := self._check_secret_refs(params)):
            return secret
        if model is not None and (node.get("type") != "agent" or node.get("runner")):
            return "Error: `model` applies only to agent nodes that run a named agent."
        changed: list[str] = []
        if agent is not None and node.get("agent") != agent:
            node["agent"] = agent
            changed.append("agent")
        if model is not None and node.get("model") != model:
            node["model"] = model
            changed.append("model")
        if action is not None and node.get("action") != action:
            node["action"] = action
            changed.append("action")
        if duration is not None and node.get("duration") != duration:
            node["duration"] = duration
            changed.append("duration")
        if prompt is not None and (secret := self._check_secret_refs({"prompt": prompt})):
            return secret
        if prompt is not None and node.get("prompt") != prompt:
            node["prompt"] = prompt
            changed.append("prompt")
        if choices is not None and node.get("choices") != choices:
            node["choices"] = list(choices)
            changed.append("choices")
        if timeout is not None and node.get("timeout") != timeout:
            node["timeout"] = timeout
            changed.append("timeout")
        if params is not None:
            key = "inputs" if node.get("type") == "agent" else "with"
            if node.get(key) != params:
                node[key] = dict(params)
                changed.append(key)
        if a.retry_max is not None or a.retry_backoff_seconds is not None:
            retry = dict(node.get("retry") or {})
            if a.retry_max is not None:
                retry["max"] = a.retry_max
            if a.retry_backoff_seconds is not None:
                retry["backoff_seconds"] = a.retry_backoff_seconds
            node["retry"] = retry
            changed.append("retry")
        if a.timeout_seconds is not None:
            node["timeout_seconds"] = a.timeout_seconds
            changed.append("timeout_seconds")
        if a.edge_mode is not None:
            node["edge_mode"] = a.edge_mode
            changed.append("edge_mode")
        if a.outputs is not None:
            node["outputs"] = list(a.outputs)
            changed.append("outputs")
        for field_name in a.clear:
            if field_name in ("id", "type"):
                return f"Error: {field_name!r} cannot be cleared."
            if node.pop(field_name, None) is not None:
                changed.append(f"-{field_name}")
        if not changed:
            return (
                f"No change: {a.id!r} already matches (empty values are "
                "ignored — use `clear` to remove fields)."
            )
        self._record("update_node", f"updated {a.id} ({', '.join(changed)})")
        return f"Updated node {a.id!r} ({', '.join(changed)}). {self._error_count_line()}"

    def remove_node(self, a: RemoveNodeArgs) -> str:
        node = self._node(a.id)
        if node is None:
            ids = [n.get("id") for n in self._nodes()]
            return f"Error: no node {a.id!r}; existing nodes: {ids}"
        self.doc["nodes"] = [n for n in self._nodes() if n.get("id") != a.id]
        before = len(self._edges())
        self.doc["edges"] = [
            e for e in self._edges() if e.get("from") != a.id and e.get("to") != a.id
        ]
        dropped = before - len(self._edges())
        if self.doc.get("start") == a.id:
            self.doc.pop("start", None)
        self._record("remove_node", f"removed {a.id} (+{dropped} edges)")
        return (
            f"Removed node {a.id!r} and {dropped} touching edge"
            f"{'' if dropped == 1 else 's'}. {self._error_count_line()}"
        )

    def rename_node(self, a: RenameNodeArgs) -> str:
        node = self._node(a.id)
        if node is None:
            ids = [n.get("id") for n in self._nodes()]
            return f"Error: no node {a.id!r}; existing nodes: {ids}"
        if self._node(a.new_id) is not None:
            return f"Error: a node with id {a.new_id!r} already exists."
        node["id"] = a.new_id
        for edge in self._edges():
            if edge.get("from") == a.id:
                edge["from"] = a.new_id
            if edge.get("to") == a.id:
                edge["to"] = a.new_id
        if self.doc.get("start") == a.id:
            self.doc["start"] = a.new_id
        self._record("rename_node", f"renamed {a.id} -> {a.new_id}")
        return f"Renamed {a.id!r} to {a.new_id!r} (edges and start follow). {self._error_count_line()}"

    def connect_edge(self, a: ConnectEdgeArgs) -> str:
        ids = {str(n.get("id")) for n in self._nodes() if n.get("id")}
        if a.from_ not in ids:
            return f"Error: edge source {a.from_!r} is not a node; nodes: {sorted(ids)}"
        if a.to not in ids and a.to not in TERMINAL_SENTINELS:
            return (
                f"Error: edge target {a.to!r} is neither a node nor a terminal "
                f"sentinel ({sorted(TERMINAL_SENTINELS)}); nodes: {sorted(ids)}"
            )
        edge: dict[str, Any] = {"from": a.from_, "to": a.to}
        if a.if_:
            edge["if"] = a.if_
        if a.max_fires is not None:
            edge["max_fires"] = a.max_fires
        self.doc.setdefault("edges", []).append(edge)
        index = len(self._edges()) - 1
        self._record("connect_edge", f"connected {a.from_} -> {a.to}")
        return (
            f"Connected {a.from_!r} -> {a.to!r} (edge index {index}). "
            f"{self._error_count_line()}"
        )

    def update_edge(self, a: UpdateEdgeArgs) -> str:
        edges = self._edges()
        if a.index >= len(edges):
            return f"Error: edge index {a.index} out of range (0..{len(edges) - 1})."
        edge = edges[a.index]
        changed: list[str] = []
        if a.if_:
            edge["if"] = a.if_
            changed.append("if")
        if a.max_fires is not None:
            edge["max_fires"] = a.max_fires
            changed.append("max_fires")
        for field_name in a.clear:
            if edge.pop(field_name, None) is not None:
                changed.append(f"-{field_name}")
        if not changed:
            return "Nothing to change — pass `if`, `max_fires`, or `clear`."
        label = f"{edge.get('from')} -> {edge.get('to')}"
        self._record("update_edge", f"updated edge {a.index} ({label})")
        return f"Updated edge {a.index} ({label}). {self._error_count_line()}"

    def remove_edge(self, a: RemoveEdgeArgs) -> str:
        edges = self._edges()
        if a.index >= len(edges):
            return f"Error: edge index {a.index} out of range (0..{len(edges) - 1})."
        edge = edges.pop(a.index)
        self.doc["edges"] = edges
        label = f"{edge.get('from')} -> {edge.get('to')}"
        self._record("remove_edge", f"removed edge {label}")
        return f"Removed edge {a.index} ({label}). {self._error_count_line()}"

    def set_workflow_meta(self, a: SetWorkflowMetaArgs) -> str:
        changed: list[str] = []
        if a.description is not None:
            self.doc["description"] = a.description
            changed.append("description")
        if a.limits is not None:
            self.doc["limits"] = {**(self.doc.get("limits") or {}), **a.limits}
            changed.append("limits")
        trigger = dict(self.doc.get("trigger") or {})
        trigger_changed = False
        if a.trigger_type is not None:
            trigger["type"] = a.trigger_type
            trigger_changed = True
        if a.trigger_provider is not None:
            if a.trigger_provider not in TRIGGER_PROVIDERS:
                return (
                    f"Error: unknown trigger provider {a.trigger_provider!r}; "
                    f"available: {list(TRIGGER_PROVIDERS)}"
                )
            trigger["provider"] = a.trigger_provider
            trigger_changed = True
        if a.trigger_events is not None:
            trigger["events"] = list(a.trigger_events)
            trigger_changed = True
        if a.trigger_inputs is not None:
            if secret := self._check_secret_refs(a.trigger_inputs):
                return secret
            trigger["inputs"] = dict(a.trigger_inputs)
            trigger_changed = True
        if a.trigger_map is not None:
            trigger["map"] = dict(a.trigger_map)
            trigger_changed = True
        if a.trigger_cron is not None:
            trigger["cron"] = a.trigger_cron
            trigger_changed = True
        if a.trigger_timezone is not None:
            trigger["timezone"] = a.trigger_timezone
            trigger_changed = True
        if trigger_changed:
            self.doc["trigger"] = trigger
            changed.append("trigger")
        if not changed:
            return "Nothing to change — pass description, limits, or trigger fields."
        self._record("set_workflow_meta", f"set {', '.join(changed)}")
        return f"Set {', '.join(changed)}. {self._error_count_line()}"

    # -- reads ---------------------------------------------------------

    def get_graph(self) -> str:
        edge_lines = [
            f"  [{i}] {e.get('from')} -> {e.get('to')}"
            + (f" if {e.get('if')!r}" if e.get("if") else "")
            + (f" max_fires={e.get('max_fires')}" if e.get("max_fires") else "")
            for i, e in enumerate(self._edges())
        ]
        return (
            "Current document:\n```yaml\n"
            + doc_to_yaml(self.doc)
            + "```\nEdge indices:\n"
            + ("\n".join(edge_lines) or "  (none)")
        )

    def validate_graph(self) -> str:
        errors, structured = validate_generated(self.doc, self.ctx)
        if not errors and not structured:
            return "Document is valid."
        # Prefer the anchored entries: one line per real error (the flat
        # list collapses a whole pydantic report into its header line).
        lines: list[str] = []
        for entry in structured:
            anchor = (
                f" [node {entry['node_id']}]"
                if entry.get("node_id")
                else f" [edge {entry['edge_index']}]"
                if entry.get("edge_index") is not None
                else f" [{entry['field']}]"
                if entry.get("field")
                else ""
            )
            lines.append(f"{entry['msg']}{anchor}")
        for flat in errors:
            if not flat.startswith("invalid workflow document"):
                lines.append(flat)
        numbered = "\n".join(f"{i + 1}. {line}" for i, line in enumerate(lines[:10]))
        return f"{len(lines)} validation error(s):\n{numbered}"


# ---------------------------------------------------------------------------
#  Tools over a session
# ---------------------------------------------------------------------------


def _mutation_tool(
    name: str,
    description: str,
    schema: dict[str, Any],
    model: type[BaseModel],
    apply: Callable[[Any], str],
) -> SessionTool:
    async def execute(args: dict[str, Any]) -> str:
        result = validate_tool_args(model, args)
        if isinstance(result, dict):
            return payload_text(result)  # the standard bounce text
        try:
            return apply(result)
        except Exception as e:
            return f"Error: {e}"

    return SessionTool(name=name, description=description, schema=schema, execute=execute)


def build_graph_tools(session: GraphSession) -> list[SessionTool]:
    """The copilot's canvas vocabulary, closing over one session."""
    return [
        _mutation_tool(
            "add_node",
            "Add one node. agent nodes need `agent` (from the catalog; `params` "
            "become its template inputs; optional `model` overrides the agent's "
            "model); action nodes need `action` (+`params` as arguments); timer "
            "nodes need `duration` (30s/15m/2h/7d); human nodes are approval "
            "gates — `prompt` is the question shown to a person, `choices` the "
            "decisions offered (defaults to approve/reject), optional `timeout` "
            "auto-decides 'timeout' if nobody responds. Use human nodes before "
            "irreversible actions; route on $nodes.<id>.outputs.decision.",
            {
                "id": str,
                "kind": str,
                "agent": str,
                "model": str,
                "action": str,
                "duration": str,
                "prompt": str,
                "choices": list,
                "timeout": str,
                "params": dict,
            },
            AddNodeArgs,
            session.add_node,
        ),
        _mutation_tool(
            "update_node",
            "Update fields on one node (only the fields you pass change; "
            "`params` replaces inputs/with wholesale; `clear` removes fields "
            "like model/retry/timeout_seconds/edge_mode/outputs/prompt/"
            "choices/timeout).",
            {
                "id": str,
                "agent": str,
                "model": str,
                "action": str,
                "duration": str,
                "prompt": str,
                "choices": list,
                "timeout": str,
                "params": dict,
                "retry_max": int,
                "retry_backoff_seconds": float,
                "timeout_seconds": float,
                "edge_mode": str,
                "outputs": list,
                "clear": list,
            },
            UpdateNodeArgs,
            session.update_node,
        ),
        _mutation_tool(
            "remove_node",
            "Remove one node and every edge touching it.",
            {"id": str},
            RemoveNodeArgs,
            session.remove_node,
        ),
        _mutation_tool(
            "rename_node",
            "Rename a node; edges and the start pointer follow.",
            {"id": str, "new_id": str},
            RenameNodeArgs,
            session.rename_node,
        ),
        _mutation_tool(
            "connect_edge",
            "Add an edge. `to` may be a node id or done/failed/escalated. "
            "Blank `if` always fires; give loop-back edges `max_fires`.",
            {"from": str, "to": str, "if": str, "max_fires": int},
            ConnectEdgeArgs,
            session.connect_edge,
        ),
        _mutation_tool(
            "update_edge",
            "Update an edge by its index (see get_graph). `clear` removes "
            "`if` or `max_fires`.",
            {"index": int, "if": str, "max_fires": int, "clear": list},
            UpdateEdgeArgs,
            session.update_edge,
        ),
        _mutation_tool(
            "remove_edge",
            "Remove an edge by its index (see get_graph).",
            {"index": int},
            RemoveEdgeArgs,
            session.remove_edge,
        ),
        _mutation_tool(
            "set_workflow_meta",
            "Set document-level fields: description, limits "
            "(max_node_executions/max_duration/max_llm_calls), and the "
            "trigger (type manual|webhook|schedule; webhook needs "
            "provider/events/map; schedule needs cron, optionally "
            "timezone; inputs with '!required' marks a caller-supplied "
            "one — schedule triggers reject '!required', every input "
            "needs a default).",
            {
                "description": str,
                "limits": dict,
                "trigger_type": str,
                "trigger_provider": str,
                "trigger_events": list,
                "trigger_inputs": dict,
                "trigger_map": dict,
                "trigger_cron": str,
                "trigger_timezone": str,
            },
            SetWorkflowMetaArgs,
            session.set_workflow_meta,
        ),
        _mutation_tool(
            "get_graph",
            "Read the current document as YAML plus the edge index table.",
            {},
            EmptyArgs,
            lambda _a: session.get_graph(),
        ),
        _mutation_tool(
            "validate_graph",
            "Validate the current document; returns every error with valid "
            "alternatives where applicable.",
            {},
            EmptyArgs,
            lambda _a: session.validate_graph(),
        ),
    ]


# ---------------------------------------------------------------------------
#  The turn
# ---------------------------------------------------------------------------

RunnerFactory = Callable[[list[SessionTool]], StageRunner]


def _chat_prompt(ctx: BuilderContext, doc: dict[str, Any], messages: list[dict[str, str]]) -> str:
    transcript = "\n".join(
        f"{m.get('role', 'user')}: {m.get('content', '')}" for m in messages
    )
    return f"""You are the d3bs workflow copilot, embedded in the graph editor. The
user converses with you about the CURRENT workflow document below. You
can EDIT it with the canvas tools and/or ANSWER questions in prose.

{_SCHEMA_CHEAT_SHEET}

Available agents:
{_agents_catalog_text(ctx)}

Available actions:
{_actions_catalog_text(ctx)}

Rules:
- Prefer MINIMAL edits: change only what the request needs; never
  rebuild the graph for a small change.
- After your edits, call validate_graph once and fix what it reports.
- If the request would force a guess about the user's intent, ask in
  prose instead of guessing (make no edits in that case).
- Pure questions ("why…", "what does…") get a prose answer and NO tool
  calls.
- When you are done, reply with a short summary of what you changed —
  or the answer. Your final message is shown to the user verbatim.

Current document:
```yaml
{doc_to_yaml(doc)}```

Conversation:
{transcript}"""


async def chat_turn(
    runner_factory: RunnerFactory,
    ctx: BuilderContext,
    doc: dict[str, Any],
    messages: list[dict[str, str]],
    *,
    on_mutation: Callable[[dict[str, Any]], None] | None = None,
    usage_sink: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one copilot turn; never raises for model/driver failures —
    applied mutations always survive into the response. ``on_mutation``
    observes each recorded mutation as it happens (the streaming hook).

    ``usage_sink``, if given, is threaded to the driver as
    ``inputs["__usage_sink__"]`` (M5): a caller-owned dict the driver
    mirrors its running token/request totals into after every completed
    turn, so a caller that cancels this coroutine (e.g. a disconnected
    streaming client) can still read out partial usage for billing —
    see ``OpenAICompatDriver``'s module docstring. The SDK driver has no
    equivalent incremental signal to write into it (the vendor SDK only
    reports usage on its final ``ResultMessage``), so ``usage_sink``
    stays empty for that driver on a cancelled turn.
    """
    session = GraphSession(doc, ctx, on_mutation)
    tools = build_graph_tools(session)
    runner = runner_factory(tools)
    stage = StageSpec(id="builder_chat", agent="__copilot__", outputs=[])
    spec = AgentSpec(
        name="__copilot__",
        description="the d3bs canvas copilot",
        prompt=_chat_prompt(ctx, doc, messages),
        tools=[],  # canvas tools ride extra_tools, not the whitelist
        max_iterations=MAX_TURN_ITERATIONS,
        timeout_seconds=TURN_TIMEOUT_SECONDS,
    )
    call_inputs: dict[str, Any] = {}
    if usage_sink is not None:
        call_inputs["__usage_sink__"] = usage_sink
    result: StageResult = await runner(stage, spec, call_inputs, None)

    reply = str(result.outputs.get("assistant_text") or "").strip()
    errors, errors_structured = validate_generated(session.doc, ctx)
    out: dict[str, Any] = {
        "reply": reply,
        "doc": session.doc,
        "changed": session.changed,
        "mutations": session.mutations,
        "errors": errors,
        "errors_structured": errors_structured,
        "needs_setup": needs_setup(session.doc) if session.changed else [],
        "token_usage": result.token_usage,
    }
    if result.status != "ok":
        # Normalize the driver divergences (SDK max-turns/timeout ->
        # failed; generic max-turns -> ok): keep whatever was applied.
        error_text = result.error or "the model run did not complete"
        budget = "max" in error_text.lower() and "turn" in error_text.lower()
        out["error"] = error_text
        out["budget_exhausted"] = budget
        if not reply:
            out["reply"] = (
                "I ran out of turn budget before finishing — I've kept the "
                "edits applied so far."
                if budget
                else f"The model run failed ({error_text}); any edits already "
                "applied are kept."
            )
    return out
