"""Workflow document schema v0.

A workflow document is a graph: nodes (``agent`` / ``action`` / ``timer`` /
``human``), edges with optional native conditions, and a mandatory
``limits`` block.
Cycles are allowed and always bounded (``limits.max_node_executions`` plus
per-edge ``max_fires``). Edge targets may be the terminal sentinels
``done`` / ``failed`` / ``escalated``.

Documents are authored as YAML files or Python dicts (builtins live in
``d3bs.workflows.BUILTIN_WORKFLOWS``, mirroring ``BUILTIN_PIPELINES``).
Because ``with`` / ``from`` / ``if`` are Python keywords, the models use
field aliases — dict docs use the YAML-shaped keys.
"""

from __future__ import annotations

import functools
import logging
import os
import re
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from ..config import _ENV_PATTERN, ConfigError, _read_yaml_bounded, _walk_and_expand
from . import expr as _expr_mod
from .conditions import ConditionError, check_condition_at_load

if TYPE_CHECKING:
    from .actions import Idempotency

_log = logging.getLogger(__name__)

# Sentinel edge targets: reaching one terminates the run with that status.
TERMINAL_SENTINELS = frozenset({"done", "failed", "escalated"})

# Ids a node may not use: sentinels plus the condition/ref context roots.
RESERVED_IDS = TERMINAL_SENTINELS | {"trigger", "nodes", "run", "inputs", "secrets"}

_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_DURATION_RE = re.compile(r"^(\d+)(s|m|h|d)$")
_DURATION_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
#: `human` node `choices:` entries (PR 5.1). "timeout" is reserved — it is
#: the decision the engine itself fabricates when a node's own `timeout:`
#: elapses with nobody having decided (see `engine.py`'s human branch).
_CHOICE_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
RESERVED_CHOICE = "timeout"

# ----------------------------------------------------------------------
#  Numeric ceilings (Phase 1.5 / M2)
#
# `LimitsSpec`/`NodeRetry`/`NodeSpec`/`EdgeSpec` previously accepted any
# integer or float: `max_duration: 99999999999999d` raised `OverflowError`
# out of `timedelta` deep inside `engine._limit_breach`/`_RunState.deadline`
# (a run left stuck `running` under its lease); `retry.max`/`backoff` had no
# ceiling (`retry.max=10**9, backoff=0` hot-loops inside ONE
# `_execute_with_retry` call; `backoff=1e9` parks a worker slot for
# decades). These are generous-but-hard ceilings, not defaults — every
# value at or below one is legal, nothing above it is. The copilot
# (`builder_chat.py`) and the AI-builder compiler (`builder.py`) import
# these same constants so an out-of-range value is rejected/clamped with a
# matching message wherever it originates.
# ----------------------------------------------------------------------
MAX_DURATION_CAP_DAYS = 90
TIMER_DURATION_CAP_DAYS = 30
RETRY_MAX_CAP = 10
BACKOFF_SECONDS_CAP = 3600.0
NODE_TIMEOUT_SECONDS_CAP = 86_400.0
AGENT_TIMEOUT_SECONDS_CAP = 3_600.0
MAX_NODE_EXECUTIONS_CAP = 10_000
MAX_LLM_CALLS_CAP = 1_000
MAX_FIRES_CAP = 10_000
CONDITION_MAX_LEN = 1024

#: `$nodes.<id>.outputs.<key>` occurrences inside edge conditions (the
#: `$`-sugar form conditions are written in; see conditions.normalize).
_OUTPUT_KEY_REF_RE = re.compile(r"\$nodes\.([a-z][a-z0-9_]*)\.outputs\.([A-Za-z][A-Za-z0-9_]*)")

#: A dotted `$` token in a params value whose root the resolver does not
#: know — a typo (`$triger.x`) or a legacy-pipeline root (`$stages.x`).
#: Mirrors the near-miss arm of `refs._EMBED_RE`, including the `$$`
#: escape arm, which must be consumed first so `$$stages.x` stays a
#: literal. Requiring a dot keeps `$HOME` / `$5` / `${VAR}` out of scope.
_DOLLAR_TOKEN_RE = re.compile(r"\$\$|\$([A-Za-z_][A-Za-z0-9_]*)(?:\.[A-Za-z0-9_]+)+")
_KNOWN_REF_ROOTS = frozenset({"trigger", "nodes", "run"})

#: TriggerSpec.inputs value marking a run input the caller must supply.
REQUIRED_INPUT = "!required"

#: A hosted tenant-credential reference (``${secret:KEY}``) or a
#: server-environment reference (``${VAR}`` / ``${VAR:-default}``,
#: ``config._ENV_PATTERN``). Historically both were substituted
#: TEXTUALLY into the raw YAML before parsing (H5): the resolved value
#: ended up snapshotted in ``doc_json``, returned unredacted by
#: ``GET /api/runs/{id}``, and — because substitution covered agent
#: ``inputs:`` — became a Jinja parameter in the system prompt. Neither
#: form is substituted anymore: the document keeps the reference
#: literally, and the engine resolves it per action leaf at BIND time
#: (``WorkflowEngine._execute_action``, injectable ``secret_resolver``).
#: Consequently a reference may only appear inside a node's ``with:``
#: (action arguments) — see ``_check_reference_placement`` below — never
#: in ``inputs:``, ``description``, an edge ``if:``, or the trigger
#: ``map``, all of which the resolved value could reach before bind time
#: (a prompt parameter, a condition evaluation, or a trigger input).
SECRET_REF = re.compile(r"\$\{secret:([A-Za-z0-9_.\-]+)\}")

#: PR 3.3 / decision #4 (sigil collapse): the ``secrets:`` block's
#: reference form. Resolves through the SAME bind-time path as
#: ``${secret:KEY}``/``${VAR}`` (``engine._resolve_bind_refs``) — a NAME
#: declared in the doc's ``secrets:`` block, never the raw key/var
#: itself — so it gets the identical placement restriction: only inside
#: a node's ``with:``, never anywhere the resolved value could reach
#: before bind time.
SECRETS_BLOCK_REF = re.compile(r"\$secrets\.([A-Za-z_][A-Za-z0-9_]*)\b")
_SECRET_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class WorkflowValidationError(ConfigError):
    """A workflow document failed schema or graph validation.

    ``structured`` carries anchored entries for UI consumption:
    ``{loc, msg, type, node_id?, edge_index?, field?}`` — additive
    alongside the flat message (which stays the canonical str form).
    """

    def __init__(
        self, message: str, *, structured: list[dict[str, Any]] | None = None
    ) -> None:
        super().__init__(message)
        self.structured: list[dict[str, Any]] = structured or []


def _iter_param_strings(value: Any) -> Iterator[str]:
    """Every string leaf inside a params structure (``with:`` / ``inputs:``).

    Dict *keys* are never yielded — only values, matching
    ``refs.resolve_structure``'s rule.
    """
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _iter_param_strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _iter_param_strings(v)


def _iter_param_output_refs(value: Any) -> list[tuple[str, str]]:
    """``(node_id, key)`` for every ``$nodes.<id>.outputs.<key>`` reference
    inside a params structure (``with:`` / ``inputs:`` values) — whole-string
    refs and tokens embedded in longer strings alike, mirroring
    ``refs.resolve_value`` (the regex is the same one conditions use).
    """
    out: list[tuple[str, str]] = []
    for s in _iter_param_strings(value):
        out.extend(_OUTPUT_KEY_REF_RE.findall(s))
    return out


def parse_duration(text: str) -> float:
    """``"30s" | "5m" | "2h" | "14d"`` -> seconds. Raises ValueError."""
    m = _DURATION_RE.match(text)
    if not m:
        raise ValueError(
            f"invalid duration {text!r} (expected <int><s|m|h|d>, e.g. '5m')"
        )
    return float(int(m.group(1)) * _DURATION_UNITS[m.group(2)])


def _check_duration_cap(text: str, *, cap_days: int) -> float:
    """``parse_duration`` plus a hard ceiling (M2): a duration below the
    cap can never overflow the ``timedelta`` the engine builds from it.
    Callers wrap the raised ``ValueError`` with their own field context,
    matching ``parse_duration``'s own convention."""
    seconds = parse_duration(text)
    cap_seconds = cap_days * _DURATION_UNITS["d"]
    if seconds > cap_seconds:
        raise ValueError(
            f"{text!r} exceeds the {cap_days}d cap ({seconds:.0f}s > {cap_seconds}s)"
        )
    return seconds


class NodeRetry(BaseModel):
    """Per-node retry policy.

    ``max=2`` means 3 total attempts (the pipeline convention).
    ``backoff_seconds`` is a REAL sleep between attempts, via the engine's
    injectable clock — unlike the legacy pipeline's declared-but-dead
    ``backoff`` field.
    """

    model_config = ConfigDict(extra="forbid")

    max: int = Field(
        default=0, ge=0, le=RETRY_MAX_CAP,
        description=f"Extra attempts after the first, up to {RETRY_MAX_CAP}.",
    )
    backoff_seconds: float = Field(
        default=0.0, ge=0.0, le=BACKOFF_SECONDS_CAP,
        description=f"Real sleep between attempts, up to {BACKOFF_SECONDS_CAP:.0f}s.",
    )


NodeType = Literal["agent", "action", "timer", "human"]
EdgeMode = Literal["all", "first"]


class NodeSpec(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    id: str
    type: NodeType
    # agent nodes: exactly one of `agent` (LLM via the injected StageRunner)
    # or `runner` (non-LLM StageRunner, e.g. "builtin:validator") — the same
    # shape as StageSpec, so make_runner_dispatcher routes verbatim.
    agent: str | None = None
    runner: str | None = None
    # agent-with-`agent:` nodes only: override that agent's model for
    # this node (same configured provider/driver; None inherits).
    model: str | None = None
    inputs: dict[str, Any] = Field(default_factory=dict)
    # action nodes
    action: str | None = None
    with_: dict[str, Any] = Field(default_factory=dict, alias="with")
    # timer nodes: literal duration — validated at load, tunable via overlay.
    duration: str | None = None
    # human nodes (PR 5.1): text shown to the approver (may embed
    # $trigger/$nodes refs, resolved at node start like action args),
    # the decisions offered (defaulted to approve/reject below), and an
    # optional duration after which the engine fabricates decision:
    # "timeout" — same shape/cap as a timer's `duration:`.
    prompt: str | None = None
    choices: list[str] = Field(default_factory=list)
    timeout: str | None = None
    # informational, pipeline convention: missing declared outputs only warn.
    outputs: list[str] = Field(default_factory=list)
    retry: NodeRetry = Field(default_factory=NodeRetry)
    timeout_seconds: float | None = Field(
        default=None, gt=0, le=NODE_TIMEOUT_SECONDS_CAP,
        description=(
            f"Wall-clock cap per attempt, up to {NODE_TIMEOUT_SECONDS_CAP:.0f}s "
            f"({NODE_TIMEOUT_SECONDS_CAP / 3600:.0f}h); agent nodes are further "
            f"capped at {AGENT_TIMEOUT_SECONDS_CAP:.0f}s per attempt."
        ),
    )
    needs_workspace: bool = False
    # "all": every true edge fires (concurrent fan-out).
    # "first": switch semantics — first true edge in doc order wins.
    edge_mode: EdgeMode = "all"

    @model_validator(mode="after")
    def _check_type_fields(self) -> NodeSpec:
        if not _ID_RE.match(self.id):
            raise ValueError(f"node id {self.id!r} must match {_ID_RE.pattern}")
        if self.id in RESERVED_IDS:
            raise ValueError(f"node id {self.id!r} is reserved")
        #: prompt:/choices:/timeout: are human-only (checked below); every
        #: other kind rejects them here up front. NOTE: `model_fields_set`
        #: looks tempting for telling "omitted `choices:`" apart from
        #: "explicit `choices: []`" but must NOT be used here — the
        #: engine round-trips every doc through `model_dump_json()` ->
        #: `json.loads()` -> `model_validate()` (`doc_json` snapshot
        #: storage, re-parsed on every `_load()`), and a full dump
        #: serializes EVERY field, including `choices: []` on a plain
        #: action/agent/timer node — so `model_fields_set` would read
        #: "choices provided" for EVERY node after just one round-trip,
        #: false-positiving this check for docs that were valid moments
        #: earlier. Plain truthiness survives the round-trip because a
        #: valid human node's `choices` is never empty post-validation
        #: (defaulted below) — the one thing it can't catch is a
        #: FIRST-load `choices: []` explicitly authored on a human node,
        #: which silently takes the default instead of erroring; see the
        #: defaulting comment below for the same tradeoff spelled out.
        human_only_set = self.prompt is not None or self.choices or self.timeout is not None
        if self.type == "agent":
            if bool(self.agent) == bool(self.runner):
                raise ValueError(
                    f"agent node {self.id!r} needs exactly one of agent:/runner:"
                )
            if self.action or self.duration:
                raise ValueError(
                    f"agent node {self.id!r} may not set action:/duration:"
                )
            if human_only_set:
                raise ValueError(
                    f"agent node {self.id!r} may not set prompt:/choices:/timeout: "
                    "(human-only fields)"
                )
            if self.model and not self.agent:
                raise ValueError(
                    f"agent node {self.id!r}: model: requires agent: "
                    "(runner nodes have no model)"
                )
            if self.timeout_seconds is not None and self.timeout_seconds > AGENT_TIMEOUT_SECONDS_CAP:
                raise ValueError(
                    f"agent node {self.id!r}: timeout_seconds "
                    f"{self.timeout_seconds!r} exceeds the "
                    f"{AGENT_TIMEOUT_SECONDS_CAP:.0f}s per-attempt cap for agent nodes"
                )
        elif self.type == "action":
            if not self.action:
                raise ValueError(f"action node {self.id!r} needs action:")
            if self.agent or self.runner or self.duration or self.model:
                raise ValueError(
                    f"action node {self.id!r} may not set "
                    "agent:/runner:/duration:/model:"
                )
            if human_only_set:
                raise ValueError(
                    f"action node {self.id!r} may not set prompt:/choices:/timeout: "
                    "(human-only fields)"
                )
        elif self.type == "timer":
            if not self.duration:
                raise ValueError(f"timer node {self.id!r} needs duration:")
            try:
                _check_duration_cap(self.duration, cap_days=TIMER_DURATION_CAP_DAYS)
            except ValueError as e:
                raise ValueError(f"timer node {self.id!r}: {e}") from e
            if (
                self.agent
                or self.runner
                or self.action
                or self.model
                or self.inputs
                or self.with_
            ):
                raise ValueError(
                    f"timer node {self.id!r} may only set duration:"
                )
            if human_only_set:
                raise ValueError(
                    f"timer node {self.id!r} may not set prompt:/choices:/timeout: "
                    "(human-only fields)"
                )
        else:  # human
            if (
                self.agent
                or self.runner
                or self.action
                or self.duration
                or self.model
                or self.inputs
                or self.with_
            ):
                raise ValueError(
                    f"human node {self.id!r} may only set "
                    "prompt:/choices:/timeout: (+outputs:/edge_mode:)"
                )
            if self.timeout is not None:
                try:
                    _check_duration_cap(self.timeout, cap_days=TIMER_DURATION_CAP_DAYS)
                except ValueError as e:
                    raise ValueError(f"human node {self.id!r}: {e}") from e
            # Plain truthiness, not `model_fields_set` — see
            # `human_only_set`'s comment above for why: an omitted
            # `choices:` and an explicit `choices: []` both default here
            # (the tradeoff that keeps `doc_json` round-trips working).
            if not self.choices:
                object.__setattr__(self, "choices", ["approve", "reject"])
            else:
                seen: set[str] = set()
                for choice in self.choices:
                    if not _CHOICE_RE.match(choice):
                        raise ValueError(
                            f"human node {self.id!r}: choice {choice!r} must match "
                            f"{_CHOICE_RE.pattern}"
                        )
                    if choice == RESERVED_CHOICE:
                        raise ValueError(
                            f"human node {self.id!r}: choice {choice!r} is reserved "
                            "(the engine uses it for an unattended timeout)"
                        )
                    if choice in seen:
                        raise ValueError(
                            f"human node {self.id!r}: duplicate choice {choice!r}"
                        )
                    seen.add(choice)
                if not (1 <= len(self.choices) <= 8):
                    raise ValueError(
                        f"human node {self.id!r}: choices must have 1..8 entries"
                    )
        return self


class EdgeSpec(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    from_: str = Field(alias="from")
    to: str
    # Native expression over trigger/nodes/run ($-sugar allowed). None =
    # unconditional. Length-capped (M1): the condition sandbox already
    # bounds what an expression can DO at evaluation time; this bounds how
    # much of it there can be to parse/compile/re-parse each drive.
    if_: str | None = Field(
        default=None, alias="if", max_length=CONDITION_MAX_LEN,
        description=f"Native condition expression, up to {CONDITION_MAX_LEN} chars.",
    )
    # Durable per-run fire cap — the feedback-loop iteration bound.
    # An exhausted edge evaluates false.
    max_fires: int | None = Field(
        default=None, ge=1, le=MAX_FIRES_CAP,
        description=f"Per-run fire cap for this edge, up to {MAX_FIRES_CAP}.",
    )


class TriggerSpec(BaseModel):
    """Metadata block, not a node.

    ``manual`` (default): triggered by CLI/API with explicit inputs.
    ``webhook`` (Phase 5): bound to a provider's webhook deliveries —
    ``provider`` names the verifier (github/gitlab/jira), ``events``
    optionally filters provider event types, and ``map`` builds run
    inputs from the delivery payload (literals or ``$trigger.payload.<path>``
    refs — the canonical form since PR 3.3/decision #4; ``$payload.<path>``
    still resolves but warns at load time; see ``trigger_map``). Every
    ``"!required"`` input must be covered by ``map`` — statically
    checked, so a webhook can never hit the engine's missing-inputs
    error at delivery time. The RAW delivery payload is also always
    available as ``$trigger.payload`` from edge conditions and node
    params, not just from values explicitly listed in ``map``. A
    webhook-bound workflow remains manually triggerable.
    ``schedule`` (Phase 5, PR 5.2): fired on a cron schedule —
    ``cron`` (a standard 5-field expression, see ``core.workflow.cron``)
    is required and must parse; ``timezone`` (default ``"UTC"``) must
    name a real IANA zone. A schedule trigger has no delivery payload,
    so EVERY input must carry a default — ``"!required"`` is rejected
    (there is no caller to supply it) — and ``provider``/``events``/
    ``map`` are forbidden, same as ``manual``. A scheduled workflow
    remains manually triggerable too.

    ``inputs`` maps run-input names to default values; the sentinel
    value ``"!required"`` marks an input the caller must supply.
    """

    model_config = ConfigDict(extra="forbid")

    type: Literal["manual", "webhook", "schedule"] = "manual"
    provider: str | None = None
    events: list[str] = Field(default_factory=list)
    map: dict[str, Any] = Field(default_factory=dict)
    inputs: dict[str, Any] = Field(default_factory=dict)
    #: schedule trigger only — a standard 5-field cron expression.
    cron: str | None = None
    #: schedule trigger only — an IANA zone name the cron fields are
    #: interpreted in. Harmless (unused) default for manual/webhook.
    timezone: str = "UTC"

    @model_validator(mode="after")
    def _validate_webhook_binding(self) -> TriggerSpec:
        if self.timezone != "UTC" or self.type == "schedule":
            try:
                ZoneInfo(self.timezone)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ValueError(f"unknown timezone {self.timezone!r}: {exc}") from exc
        if self.type != "webhook" and (self.provider or self.events or self.map):
            raise ValueError(
                "provider/events/map are only valid with trigger type 'webhook'"
            )
        if self.type != "schedule":
            if self.cron is not None:
                raise ValueError("cron: is only valid with trigger type 'schedule'")
            if self.type == "manual":
                return self
        if self.type == "schedule":
            if not self.cron:
                raise ValueError("schedule trigger requires cron:")
            from .cron import CronError, parse_cron

            try:
                parse_cron(self.cron)
            except CronError as exc:
                raise ValueError(f"cron: {exc}") from exc
            required = self.required_inputs()
            if required:
                raise ValueError(
                    "schedule trigger inputs must all have defaults (no "
                    f"'!required' — there is no caller to supply one): {required}"
                )
            return self
        # webhook
        if not self.provider:
            raise ValueError("webhook trigger requires provider:")
        from .trigger_map import (
            TriggerMapError,
            is_legacy_payload_ref,
            is_payload_ref,
            validate_payload_ref,
        )

        legacy_map_refs: list[str] = []
        for name, value in self.map.items():
            if is_payload_ref(value):
                try:
                    validate_payload_ref(value)
                except TriggerMapError as exc:
                    raise ValueError(f"map.{name}: {exc}") from exc
                if is_legacy_payload_ref(value):
                    legacy_map_refs.append(f"{name}: {value}")
        if legacy_map_refs:
            # NOTE: TriggerSpec is validated standalone (no access to the
            # parent WorkflowDoc's `workflow:` name here) — the message
            # still names every offending map entry.
            _log.warning(
                "trigger.map uses the deprecated $payload.<path> form (%s); "
                "rewrite as $trigger.payload.<path> — the legacy form will "
                "be rejected in v0.3",
                "; ".join(legacy_map_refs),
            )
        uncovered = [k for k in self.required_inputs() if k not in self.map]
        if uncovered:
            raise ValueError(
                f"webhook trigger must map every required input; missing: "
                f"{uncovered}"
            )
        return self

    def required_inputs(self) -> list[str]:
        return [k for k, v in self.inputs.items() if v == REQUIRED_INPUT]

    def defaults(self) -> dict[str, Any]:
        return {k: v for k, v in self.inputs.items() if v != REQUIRED_INPUT}


class LimitsSpec(BaseModel):
    """Mandatory budget block — no defaults, by design.

    Every workflow must state its own bounds; the engine enforces them and
    terminates the run ``escalated`` (reason ``limit_breached:<which>``) on
    breach.
    """

    model_config = ConfigDict(extra="forbid")

    max_node_executions: int = Field(
        gt=0, le=MAX_NODE_EXECUTIONS_CAP,
        description=f"Total node executions (incl. retries), up to {MAX_NODE_EXECUTIONS_CAP}.",
    )
    max_duration: str = Field(
        description=f"Run wall-clock budget, up to {MAX_DURATION_CAP_DAYS}d.",
    )
    # Counted per agent-backed ATTEMPT (retries are real calls).
    # runner:-backed nodes are not LLM calls and don't count.
    max_llm_calls: int = Field(
        ge=0, le=MAX_LLM_CALLS_CAP,
        description=f"Agent-backed attempts, up to {MAX_LLM_CALLS_CAP}.",
    )

    @model_validator(mode="after")
    def _check_duration(self) -> LimitsSpec:
        try:
            _check_duration_cap(self.max_duration, cap_days=MAX_DURATION_CAP_DAYS)
        except ValueError as e:
            raise ValueError(f"limits.max_duration: {e}") from e
        return self


class SecretDecl(BaseModel):
    """One entry of the document's ``secrets:`` block (PR 3.3 / decision
    #4): a NAME (the map key) an action's ``with:`` references as
    ``$secrets.NAME``, declared as resolving to exactly one of a tenant
    credential (``secret: KEY``, the same KEY ``${secret:KEY}`` names) or
    a server environment variable (``env: VAR``, same as ``${VAR}``).
    Minimal by design — no default/fallback shape, unlike ``${VAR:-x}``;
    a workflow that needs a default keeps using ``${VAR:-x}`` directly.
    """

    model_config = ConfigDict(extra="forbid")

    secret: str | None = Field(default=None, min_length=1)
    env: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def _check_exactly_one(self) -> SecretDecl:
        if bool(self.secret) == bool(self.env):
            raise ValueError("secrets.<name> needs exactly one of secret: or env:")
        return self


class WorkflowDoc(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    workflow: str
    version: Literal[0] = 0
    description: str = ""
    trigger: TriggerSpec = Field(default_factory=TriggerSpec)
    # PR 3.3 / decision #4: NAME -> {secret: KEY} | {env: VAR}, referenced
    # from a node's `with:` as `$secrets.NAME`. Resolves at bind time
    # through the same path `${secret:KEY}`/`${VAR}` uses; see
    # `engine._resolve_bind_refs_leaf` and SECRETS_BLOCK_REF above.
    secrets: dict[str, SecretDecl] = Field(default_factory=dict)
    # Entry node; defaults to the first node in `nodes`.
    start: str | None = None
    nodes: list[NodeSpec] = Field(min_length=1)
    edges: list[EdgeSpec]
    limits: LimitsSpec

    # ------------------------------------------------------------------
    #  Graph validation
    # ------------------------------------------------------------------

    @model_validator(mode="after")
    def _validate_graph(self) -> WorkflowDoc:
        ids = [n.id for n in self.nodes]
        dupes = {i for i in ids if ids.count(i) > 1}
        if dupes:
            raise ValueError(f"duplicate node ids: {sorted(dupes)}")
        id_set = set(ids)

        start: str = self.start if self.start is not None else ids[0]
        if start not in id_set:
            raise ValueError(f"start node {start!r} does not exist")
        object.__setattr__(self, "start", start)

        has_terminal_edge = False
        for i, edge in enumerate(self.edges):
            if edge.from_ not in id_set:
                raise ValueError(
                    f"edge[{i}] from {edge.from_!r}: not a node id "
                    "(sentinels cannot be edge sources)"
                )
            if edge.to not in id_set and edge.to not in TERMINAL_SENTINELS:
                raise ValueError(
                    f"edge[{i}] to {edge.to!r}: not a node id or terminal sentinel"
                )
            if edge.to == edge.from_:
                # M17: a self-loop can never fire — `_run_node`'s finally
                # discards the node from `active` only after its edges
                # have already been evaluated, so the node is still
                # "active" at that point and the fire coalesces (dropped
                # silently, `node.skip reason=coalesced`). Reject at load
                # instead of shipping a dead edge.
                raise ValueError(
                    f"edge[{i}] ({edge.from_}->{edge.to}): self-loop edges are "
                    "never fireable (the source node is still active when its "
                    "own edges are evaluated, so the fire always coalesces)"
                )
            if edge.to in TERMINAL_SENTINELS:
                has_terminal_edge = True
            if edge.if_ is not None:
                try:
                    deprecation = check_condition_at_load(edge.if_)
                except ConditionError as e:
                    raise ValueError(f"edge[{i}] ({edge.from_}->{edge.to}): {e}") from e
                if deprecation:
                    _log.warning(
                        "workflow %r edge[%d] (%s->%s): %s",
                        self.workflow, i, edge.from_, edge.to, deprecation,
                    )
                # PR 3.3: the restricted grammar is null-safe by design
                # (a typo'd $nodes.<id> resolves to None, never raises —
                # see expr.py's module docstring for the tradeoff) — so a
                # typo that used to raise at RUNTIME via the Jinja
                # sandbox's StrictUndefined would otherwise silently
                # evaluate false forever. The whole node-id set is known
                # here, so catch it statically instead.
                try:
                    restricted_ast = _expr_mod.parse(edge.if_)
                except _expr_mod.ExprError:
                    restricted_ast = None
                if restricted_ast is not None:
                    for ref_path in _expr_mod.referenced_paths(restricted_ast):
                        parts = ref_path.split(".")
                        if parts[0] == "$nodes" and len(parts) > 1 and parts[1] not in id_set:
                            raise ValueError(
                                f"edge[{i}] ({edge.from_}->{edge.to}) if: references "
                                f"unknown node id {parts[1]!r} (declared node ids: "
                                f"{sorted(id_set)})"
                            )

        if not has_terminal_edge:
            # An un-terminable doc is a bug: limits are the backstop, not
            # the plan.
            raise ValueError(
                "no edge targets a terminal sentinel (done/failed/escalated)"
            )

        # Reachability from start over ALL edges (conditions ignored).
        adj: dict[str, list[str]] = {}
        for edge in self.edges:
            adj.setdefault(edge.from_, []).append(edge.to)
        seen: set[str] = set()
        frontier: list[str] = [start]
        while frontier:
            cur = frontier.pop()
            if cur in seen or cur in TERMINAL_SENTINELS:
                continue
            seen.add(cur)
            frontier.extend(adj.get(cur, []))
        unreachable = id_set - seen
        if unreachable:
            raise ValueError(f"unreachable nodes: {sorted(unreachable)}")

        # A workspace cannot be checkpointed: parking (timers) loses it.
        # Legal, but worth a loud warning at load time.
        has_timer = any(n.type == "timer" for n in self.nodes)
        touches_workspace = any(
            n.needs_workspace
            or (n.type == "action" and (n.action or "").startswith("workspace."))
            for n in self.nodes
        )
        if has_timer and touches_workspace:
            _log.warning(
                "workflow %r mixes timer nodes with workspace use: a parked "
                "run's workspace is destroyed and does not survive resume",
                self.workflow,
            )

        # Declared `outputs:` are informational — the engine stores and
        # resolves node outputs regardless — but editors scaffold from
        # them, so a `$nodes.<id>.outputs.<key>` reference to a key the
        # producing node does not declare gets a load-time warning (same
        # convention as the timer/workspace warning above, never an error).
        declared = {n.id: set(n.outputs) for n in self.nodes}
        undeclared: list[str] = []
        for i, edge in enumerate(self.edges):
            if edge.if_ is None:
                continue
            for node_id, key in _OUTPUT_KEY_REF_RE.findall(edge.if_):
                if node_id in declared and key not in declared[node_id]:
                    undeclared.append(f"edge[{i}] if: $nodes.{node_id}.outputs.{key}")
        for n in self.nodes:
            for label, params in (
                ("inputs", n.inputs), ("with", n.with_), ("prompt", n.prompt),
            ):
                for node_id, key in _iter_param_output_refs(params):
                    if node_id in declared and key not in declared[node_id]:
                        undeclared.append(
                            f"node {n.id!r} {label}: $nodes.{node_id}.outputs.{key}"
                        )
        if undeclared:
            _log.warning(
                "workflow %r references node outputs missing from the "
                "producing node's `outputs:` declaration (outputs still "
                "flow at runtime; declare the key(s) to keep editor "
                "scaffolding honest): %s",
                self.workflow,
                "; ".join(undeclared),
            )

        # A `$` token with an unknown root can never resolve, so unlike the
        # advisory warning above this is an error: the run would fail on
        # the offending node. Params only — `trigger.map` speaks a
        # different dialect (`$payload.*`/`$trigger.payload.*`, see
        # trigger_map.py) and edge conditions already fail at
        # check_condition_at_load above. `$secrets.*` is also a
        # bind-time-only dialect (never resolved via refs.py), so it is
        # only a legal root inside `with:` — see SECRETS_BLOCK_REF and
        # _check_reference_placement, which already rejects it anywhere
        # else on the RAW document before we ever get here.
        typos: list[str] = []
        for n in self.nodes:
            for label, params in (
                ("inputs", n.inputs), ("with", n.with_), ("prompt", n.prompt),
            ):
                allowed_roots = _KNOWN_REF_ROOTS | {"secrets"} if label == "with" else _KNOWN_REF_ROOTS
                for s in _iter_param_strings(params):
                    for root in _DOLLAR_TOKEN_RE.findall(s):
                        if root and root not in allowed_roots:
                            typos.append(f"node {n.id!r} {label}: ${root}")
        if typos:
            raise ValueError(
                "unknown `$` reference root(s) — expected $trigger, $nodes "
                f"or $run (escape a literal as `$$`): {'; '.join(typos)}"
            )

        # PR 3.3 / decision #4: secrets: block name validation + every
        # $secrets.NAME reference inside with: must name a declared one.
        bad_names = sorted(name for name in self.secrets if not _SECRET_NAME_RE.match(name))
        if bad_names:
            raise ValueError(
                "secrets: invalid name(s) (expected [A-Za-z_][A-Za-z0-9_]*): "
                f"{bad_names}"
            )
        undeclared_secrets: list[str] = []
        for n in self.nodes:
            for s in _iter_param_strings(n.with_):
                for name in SECRETS_BLOCK_REF.findall(s):
                    if name not in self.secrets:
                        undeclared_secrets.append(f"node {n.id!r} with: $secrets.{name}")
        if undeclared_secrets:
            raise ValueError(
                "$secrets.<name> reference(s) not declared in this document's "
                f"secrets: block: {'; '.join(undeclared_secrets)}"
            )
        # Deprecation: ${secret:KEY}/${VAR} keep resolving (same bind-time
        # path) but only warn-free when the doc also declares a secrets:
        # block using the same names — a doc with NO secrets: block at
        # all is assumed to be pre-PR-3.3 and just gets the warning.
        if not self.secrets:
            legacy_nodes: list[str] = []
            for n in self.nodes:
                for s in _iter_param_strings(n.with_):
                    if SECRET_REF.search(s) or _ENV_PATTERN.search(s):
                        legacy_nodes.append(n.id)
                        break
            if legacy_nodes:
                _log.warning(
                    "workflow %r uses ${secret:KEY}/${VAR} bind-time reference(s) "
                    "in node(s) %s with no secrets: block declared; declare one "
                    "and reference $secrets.NAME instead — the legacy form will "
                    "be rejected in v0.3",
                    self.workflow, sorted(set(legacy_nodes)),
                )
        return self

    def node(self, node_id: str) -> NodeSpec:
        for n in self.nodes:
            if n.id == node_id:
                return n
        raise KeyError(node_id)

    def edges_from(self, node_id: str) -> list[tuple[int, EdgeSpec]]:
        """Outgoing edges in doc order, with their doc index (edge identity)."""
        return [(i, e) for i, e in enumerate(self.edges) if e.from_ == node_id]


# ----------------------------------------------------------------------
#  Structured validation errors (anchored for the editor UI)
# ----------------------------------------------------------------------

#: Graph-validator messages -> anchors. These regexes live NEXT TO the
#: message strings they parse (raised in ``_validate_graph`` above) so
#: they evolve together; an unmatched message degrades to an entry with
#: all anchors None — never an error.
_EDGE_MSG_RE = re.compile(r"edge\[(\d+)\]")
_START_MSG_RE = re.compile(r"start node '([a-z][a-z0-9_]*)'")
_NAME_LIST_RE = re.compile(r"'([a-z][a-z0-9_]*)'")
#: `node '<id>' <field>:` occurrences in a per-node graph message, so
#: those errors anchor on the canvas instead of landing doc-level.
_NODE_FIELD_MSG_RE = re.compile(r"node '([a-z][a-z0-9_]*)' (inputs|with|prompt):")


def _expand_graph_message(
    msg: str, *, loc: tuple[Any, ...], typ: str
) -> list[dict[str, Any]]:
    """Anchor one model-level (graph) error message; list-shaped
    messages (duplicate/unreachable ids) expand to one entry per id."""

    def entry(**over: Any) -> dict[str, Any]:
        base: dict[str, Any] = {
            "loc": list(loc),
            "msg": msg,
            "type": typ,
            "node_id": None,
            "edge_index": None,
            "field": None,
        }
        base.update(over)
        return base

    m = _EDGE_MSG_RE.search(msg)
    if m:
        return [entry(edge_index=int(m.group(1)))]
    m = _START_MSG_RE.search(msg)
    if m:
        return [entry(field="start")]
    hits = _NODE_FIELD_MSG_RE.findall(msg)
    if hits:
        # One entry per distinct (node, field), first occurrence order.
        seen: list[tuple[str, str]] = []
        for node_id, field in hits:
            if (node_id, field) not in seen:
                seen.append((node_id, field))
        return [entry(node_id=n, field=f) for n, f in seen]
    for marker in ("duplicate node ids:", "unreachable nodes:"):
        if marker in msg:
            names = _NAME_LIST_RE.findall(msg.split(marker, 1)[1])
            if names:
                return [entry(node_id=n) for n in names]
    return [entry()]


def structured_errors(
    exc: ValidationError, raw: dict[str, Any]
) -> list[dict[str, Any]]:
    """Map a pydantic ``ValidationError`` over ``raw`` (the pre-
    validation dict) to anchored entries. Never raises."""
    nodes = raw.get("nodes") if isinstance(raw, dict) else None
    out: list[dict[str, Any]] = []
    for err in exc.errors(include_url=False):
        loc = tuple(err.get("loc", ()))
        msg = str(err.get("msg", ""))
        typ = str(err.get("type", ""))
        entry: dict[str, Any] = {
            "loc": list(loc),
            "msg": msg,
            "type": typ,
            "node_id": None,
            "edge_index": None,
            "field": None,
        }
        if len(loc) >= 2 and loc[0] == "nodes" and isinstance(loc[1], int):
            idx = loc[1]
            if isinstance(nodes, list) and idx < len(nodes) and isinstance(nodes[idx], dict):
                nid = nodes[idx].get("id")
                entry["node_id"] = nid if isinstance(nid, str) else None
            entry["field"] = ".".join(str(x) for x in loc[2:]) or None
            out.append(entry)
        elif len(loc) >= 2 and loc[0] == "edges" and isinstance(loc[1], int):
            entry["edge_index"] = loc[1]
            entry["field"] = ".".join(str(x) for x in loc[2:]) or None
            out.append(entry)
        elif loc and loc[0] in ("limits", "trigger"):
            entry["field"] = ".".join(str(x) for x in loc)
            out.append(entry)
        elif loc and loc[0] not in ("nodes", "edges"):
            # doc-level field errors (workflow, version, description, ...)
            entry["field"] = ".".join(str(x) for x in loc)
            out.append(entry)
        else:
            # model-level graph errors arrive with loc=() (or bare
            # ('nodes',)/('edges',)); parse the message.
            out.extend(_expand_graph_message(msg, loc=loc, typ=typ))
    return out


# ----------------------------------------------------------------------
#  Reference placement (H5): ${secret:KEY} / ${VAR} only inside `with:`
# ----------------------------------------------------------------------

REF_PLACEMENT_MSG = (
    "secret and environment references are only allowed in action "
    "arguments (with:)"
)


def _contains_ref(value: Any) -> bool:
    """True if any string leaf contains a ``${secret:...}``/``${VAR}``/
    ``$secrets.NAME`` token (PR 3.3: the ``secrets:`` block reference
    joins the same placement rule). Walks dicts/lists; a node's ``with:``
    subtree is never passed here — callers exclude it explicitly, since
    that is the one allowed location."""
    if isinstance(value, str):
        return bool(
            SECRET_REF.search(value)
            or _ENV_PATTERN.search(value)
            or SECRETS_BLOCK_REF.search(value)
        )
    if isinstance(value, dict):
        return any(_contains_ref(v) for v in value.values())
    if isinstance(value, list):
        return any(_contains_ref(v) for v in value)
    return False


def _check_reference_placement(raw: dict[str, Any]) -> list[dict[str, Any]]:
    """Anchored violations for ``${secret:KEY}``/``${VAR}`` found anywhere
    other than a node's ``with:``. Operates on the RAW (pre-validation)
    dict so it runs before pydantic/condition compilation ever sees the
    token, and so a malformed document still gets this — the more
    specific — error instead of a confusing downstream one."""
    violations: list[dict[str, Any]] = []

    def entry(*, loc: list[Any], node_id: str | None, edge_index: int | None, field: str) -> dict[str, Any]:
        return {
            "loc": loc,
            "msg": REF_PLACEMENT_MSG,
            "type": "value_error",
            "node_id": node_id,
            "edge_index": edge_index,
            "field": field,
        }

    if _contains_ref(raw.get("description")):
        violations.append(
            entry(loc=["description"], node_id=None, edge_index=None, field="description")
        )

    nodes = raw.get("nodes")
    if isinstance(nodes, list):
        for idx, node in enumerate(nodes):
            if not isinstance(node, dict):
                continue
            node_id = node.get("id") if isinstance(node.get("id"), str) else None
            if _contains_ref(node.get("inputs")):
                violations.append(
                    entry(
                        loc=["nodes", idx, "inputs"],
                        node_id=node_id,
                        edge_index=None,
                        field="inputs",
                    )
                )
            # PR 5.1: a human node's `prompt:` is shown to a person —
            # exactly the presentation-layer leak H5 already guards
            # `inputs:` against, so it gets the same treatment.
            if _contains_ref(node.get("prompt")):
                violations.append(
                    entry(
                        loc=["nodes", idx, "prompt"],
                        node_id=node_id,
                        edge_index=None,
                        field="prompt",
                    )
                )
            # `with:`/`from` are exempt — that IS the allowed location.

    edges = raw.get("edges")
    if isinstance(edges, list):
        for idx, edge in enumerate(edges):
            if isinstance(edge, dict) and _contains_ref(edge.get("if")):
                violations.append(
                    entry(loc=["edges", idx, "if"], node_id=None, edge_index=idx, field="if")
                )

    trigger = raw.get("trigger")
    if isinstance(trigger, dict):
        if _contains_ref(trigger.get("map")):
            violations.append(
                entry(
                    loc=["trigger", "map"], node_id=None, edge_index=None, field="trigger.map"
                )
            )
        if _contains_ref(trigger.get("inputs")):
            violations.append(
                entry(
                    loc=["trigger", "inputs"],
                    node_id=None,
                    edge_index=None,
                    field="trigger.inputs",
                )
            )

    return violations


@functools.lru_cache(maxsize=1)
def _builtin_action_classes() -> dict[str, Idempotency]:
    """{action name: Idempotency} for every builtin action, built once.

    Lazy + cached: importing ``.actions``/``.builtin_actions`` here (not
    at module level) avoids coupling schema loading to the action
    registry at import time — mirroring ``load_workflow``'s existing
    lazy import of ``d3bs.workflows`` "to avoid import cycles"."""
    from .actions import ActionRegistry
    from .builtin_actions import register_builtin_actions

    registry = ActionRegistry()
    register_builtin_actions(registry)
    return {name: registry.get(name).idempotency for name in registry.names()}


RETRY_ON_NEVER_RERUN_MSG = "retry.max>0 is not allowed on a never_rerun action"


def _check_retry_vs_idempotency(doc: WorkflowDoc) -> list[dict[str, Any]]:
    """M13 / decision #8: a node with ``retry.max > 0`` whose action is
    classed ``NEVER_RERUN`` asks the engine to blindly re-invoke a side
    effect it must never repeat (a posted comment, an escalation, a
    ticket transition). ``core/workflow/engine.py``'s
    ``_execute_with_retry`` already refuses this at runtime (M13) — this
    catches it at load time instead, with an anchored error naming the
    node, the action, and the class, matching ``_check_reference_placement``'s
    shape. A ``REPLAY_SAFE`` action keeps its ``retry.max``: the engine
    only honors it for a PRE-issue failure (argument/secret resolution),
    never once the action's journal ``pending`` row is written. Only
    known (registered) actions are checked — an unknown action name is
    a separate, existing validation concern."""
    from .actions import Idempotency

    classes = _builtin_action_classes()
    violations: list[dict[str, Any]] = []
    for idx, node in enumerate(doc.nodes):
        if node.type != "action" or node.action is None or node.retry.max <= 0:
            continue
        cls = classes.get(node.action)
        if cls is Idempotency.NEVER_RERUN:
            violations.append(
                {
                    "loc": ["nodes", idx, "retry", "max"],
                    "msg": (
                        f"node {node.id!r}: {RETRY_ON_NEVER_RERUN_MSG} "
                        f"(action {node.action!r})"
                    ),
                    "type": "value_error",
                    "node_id": node.id,
                    "edge_index": None,
                    "field": "retry.max",
                }
            )
    return violations


# ----------------------------------------------------------------------
#  Loaders
# ----------------------------------------------------------------------


def load_workflow_doc(raw: dict[str, Any]) -> WorkflowDoc:
    """Validate a dict-shaped document (builtin or already-parsed YAML)."""
    violations = _check_reference_placement(raw)
    if violations:
        locations = "; ".join(
            f"node {v['node_id']!r} {v['field']}" if v["node_id"] else v["field"]
            for v in violations
        )
        raise WorkflowValidationError(
            f"{REF_PLACEMENT_MSG}: {locations}", structured=violations
        )
    try:
        doc = WorkflowDoc.model_validate(raw)
    except ValidationError as e:
        raise WorkflowValidationError(
            f"invalid workflow document: {e}",
            structured=structured_errors(e, raw),
        ) from e
    retry_violations = _check_retry_vs_idempotency(doc)
    if retry_violations:
        locations = "; ".join(
            f"node {v['node_id']!r} {v['field']}" for v in retry_violations
        )
        raise WorkflowValidationError(
            f"{RETRY_ON_NEVER_RERUN_MSG}: {locations}", structured=retry_violations
        )
    return doc


def load_workflow_yaml_text(text: str) -> WorkflowDoc:
    """Parse a document from YAML text with NO env expansion — the
    hosted dispatch path (stored docs may not reference the server
    environment by policy; see docs/hosted.md)."""
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise WorkflowValidationError("workflow document must be a mapping")
    return load_workflow_doc(raw)


def load_workflow_yaml(path: Path, *, env: dict[str, str] | None = None) -> WorkflowDoc:
    """Load a user YAML document, with ``${VAR}`` env expansion."""
    effective_env = dict(os.environ) if env is None else env
    raw = yaml.safe_load(_read_yaml_bounded(path))
    if not isinstance(raw, dict):
        raise WorkflowValidationError(f"{path}: workflow YAML must be a mapping")
    return load_workflow_doc(_walk_and_expand(raw, effective_env))


def load_workflow(
    name: str,
    *,
    env: dict[str, str] | None = None,
    override_yaml: Path | None = None,
) -> WorkflowDoc:
    """Load a builtin workflow by name, with optional YAML overlay.

    Overlay semantics mirror ``load_pipeline``: top-level-key replacement
    (an override that sets ``nodes`` replaces the whole list); a missing
    override file is logged at INFO and ignored.
    """
    from ...workflows import BUILTIN_WORKFLOWS  # lazy: avoids import cycles

    if name not in BUILTIN_WORKFLOWS:
        raise WorkflowValidationError(
            f"unknown workflow {name!r}; available: {sorted(BUILTIN_WORKFLOWS)}"
        )
    base = dict(BUILTIN_WORKFLOWS[name])
    if override_yaml is not None:
        if override_yaml.exists():
            effective_env = dict(os.environ) if env is None else env
            raw = yaml.safe_load(_read_yaml_bounded(override_yaml)) or {}
            if not isinstance(raw, dict):
                raise WorkflowValidationError(
                    f"{override_yaml}: workflow overlay must be a mapping"
                )
            base = {**base, **_walk_and_expand(raw, effective_env)}
        else:
            _log.info("workflow overlay %s not found; using builtin", override_yaml)
    return load_workflow_doc(base)
