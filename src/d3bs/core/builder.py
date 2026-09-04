"""The AI builder: describe → plan → generate a workflow document.

SDK-free and driver-agnostic by construction: generation runs through
the injected :data:`~d3bs.core.pipeline.StageRunner` (the same seam
agent nodes use), with structured output carried by the shared recorder
tools (shallow schema, deep Pydantic validation, invalid calls bounced
back to the model as tool results). That makes the builder work on ANY
provider — the Claude driver, OpenAI-compatible endpoints, local
models — with no vendor structured-output mode involved.

The model emits a **flat IR** (:class:`~d3bs.core.tools.WorkflowGraphArgs`)
rather than the native document: the discriminated node shape and the
mandatory ``limits`` block are failure magnets for weaker models, so a
compiler bridges the gap — routing ``params`` by kind, slugifying ids,
defaulting limits, and bounding back-edges — before the real schema
validates the result. Validation failures (with **valid alternatives**
named for unknown agents/actions) feed a repair loop capped at
:data:`MAX_REPAIR_ROUNDS`.

Secrets rule: generated documents may reference connectors implicitly
through actions, but ``${VAR}`` / ``${secret:...}`` references are
rejected by the compiler — the builder never touches credential values.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import yaml as pyyaml
from pydantic import ValidationError

from .agent_loader import AgentSpec
from .pipeline import StageResult, StageRunner, StageSpec
from .toolcore import TOOL_SCHEMAS, short_tool_name
from .tools import (
    BUILDER_GRAPH_TOOL_NAME,
    BUILDER_INSTRUCTIONS_TOOL_NAME,
    BUILDER_PLAN_TOOL_NAME,
    AgentInstructionsArgs,
    WorkflowGraphArgs,
    WorkflowPlanArgs,
)
from .workflow.schema import (
    MAX_LLM_CALLS_CAP,
    MAX_NODE_EXECUTIONS_CAP,
    TERMINAL_SENTINELS,
    WorkflowValidationError,
    load_workflow_doc,
)

_log = logging.getLogger(__name__)

MAX_REPAIR_ROUNDS = 3
TRIGGER_PROVIDERS = ("github", "gitlab", "jira")
KNOWN_RUNNERS = ("builtin:validator", "builtin:diff_capture")

_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ENV_OR_SECRET_RE = re.compile(r"\$\{[^}]*\}")


class BuilderError(RuntimeError):
    """The builder LLM call itself failed (driver error / no recorder)."""


# ---------------------------------------------------------------------------
#  Context: what generation is grounded on
# ---------------------------------------------------------------------------


@dataclass
class BuilderContext:
    """The catalogs + few-shots a generation request is grounded on."""

    #: {name, description, parameters, tools} per available agent.
    agents: list[dict[str, Any]]
    #: {name, description, idempotent} per registered action.
    actions: list[dict[str, Any]]
    #: (name, yaml) few-shot workflow examples.
    templates: list[tuple[str, str]] = field(default_factory=list)

    @property
    def agent_names(self) -> list[str]:
        return sorted(a["name"] for a in self.agents)

    @property
    def action_names(self) -> list[str]:
        return sorted(a["name"] for a in self.actions)


# ---------------------------------------------------------------------------
#  IR → document compiler
# ---------------------------------------------------------------------------


def _slugify_id(raw: str) -> str:
    slug = re.sub(r"[^a-z0-9_]+", "_", raw.strip().lower()).strip("_")
    slug = re.sub(r"^[^a-z]+", "", slug)
    return slug[:64] or "node"


def compile_graph(ir: WorkflowGraphArgs) -> tuple[dict[str, Any], list[str]]:
    """Compile the flat IR into an alias-keyed document dict.

    Deterministic repairs (each noted as a warning): id slugify +
    dedupe, limits defaults, and ``max_fires`` injection on unbounded
    back-edges. Anything the compiler can't fix deterministically is
    left for schema validation to report.
    """
    warnings: list[str] = []

    # --- node ids: slugify + dedupe (edges follow the mapping) --------
    id_map: dict[str, str] = {}
    used: set[str] = set()
    for node in ir.nodes:
        slug = _slugify_id(node.id)
        if not _ID_RE.match(slug):
            slug = "node"
        base = slug
        n = 2
        while slug in used:
            slug = f"{base}_{n}"
            n += 1
        used.add(slug)
        if slug != node.id:
            warnings.append(f"node id {node.id!r} normalized to {slug!r}")
        id_map[node.id] = slug

    nodes: list[dict[str, Any]] = []
    agent_count = 0
    timer_count = 0
    for node in ir.nodes:
        spec: dict[str, Any] = {"id": id_map[node.id], "type": node.kind}
        if node.kind == "agent":
            agent_count += 1
            if node.agent:
                spec["agent"] = node.agent
            if node.model:
                spec["model"] = node.model
            if node.params:
                spec["inputs"] = dict(node.params)
        elif node.kind == "action":
            if node.action:
                spec["action"] = node.action
            if node.params:
                spec["with"] = dict(node.params)
        elif node.kind == "human":
            if node.prompt:
                spec["prompt"] = node.prompt
            if node.choices:
                spec["choices"] = list(node.choices)
            if node.timeout:
                spec["timeout"] = node.timeout
        else:  # timer
            timer_count += 1
            if node.duration:
                spec["duration"] = node.duration
        if node.retry_max is not None or node.retry_backoff_seconds is not None:
            retry: dict[str, Any] = {}
            if node.retry_max is not None:
                retry["max"] = node.retry_max
            if node.retry_backoff_seconds is not None:
                retry["backoff_seconds"] = node.retry_backoff_seconds
            spec["retry"] = retry
        if node.timeout_seconds is not None:
            spec["timeout_seconds"] = node.timeout_seconds
        if node.edge_mode in ("all", "first"):
            spec["edge_mode"] = node.edge_mode
        if node.outputs:
            spec["outputs"] = list(node.outputs)
        nodes.append(spec)

    # --- edges: id mapping + back-edge bounding ------------------------
    order = {spec["id"]: i for i, spec in enumerate(nodes)}
    edges: list[dict[str, Any]] = []
    for ir_edge in ir.edges:
        src = id_map.get(ir_edge.from_, _slugify_id(ir_edge.from_))
        dst = ir_edge.to if ir_edge.to in TERMINAL_SENTINELS else id_map.get(
            ir_edge.to, _slugify_id(ir_edge.to)
        )
        edge: dict[str, Any] = {"from": src, "to": dst}
        if ir_edge.if_:
            edge["if"] = ir_edge.if_
        if ir_edge.max_fires is not None:
            edge["max_fires"] = ir_edge.max_fires
        elif dst in order and src in order and order[dst] <= order[src]:
            # A back-edge (cycle) with no explicit bound: cap it rather
            # than trusting run limits alone.
            edge["max_fires"] = 10
            warnings.append(
                f"back-edge {src} -> {dst} had no max_fires; capped at 10"
            )
        edges.append(edge)

    # --- trigger -------------------------------------------------------
    trigger: dict[str, Any] = {"type": ir.trigger_type}
    if ir.trigger_type == "webhook":
        if ir.trigger_provider:
            trigger["provider"] = ir.trigger_provider
        if ir.trigger_events:
            trigger["events"] = list(ir.trigger_events)
        if ir.trigger_map:
            trigger["map"] = dict(ir.trigger_map)
    elif ir.trigger_type == "schedule":
        if ir.trigger_cron:
            trigger["cron"] = ir.trigger_cron
        if ir.trigger_timezone:
            trigger["timezone"] = ir.trigger_timezone
    if ir.trigger_inputs:
        trigger["inputs"] = dict(ir.trigger_inputs)

    # --- limits: defaults when omitted --------------------------------
    # M2: these defaults scale with the graph (more nodes/agents -> a
    # bigger budget), so they are clamped to the same ceilings
    # `LimitsSpec` enforces — a doc this compiler defaults for should
    # never need a repair round over its OWN generated numbers. Anything
    # the model set explicitly in `ir.limits` is left for schema
    # validation to report (the repair loop's job, not the compiler's).
    limits: dict[str, Any] = dict(ir.limits)
    if "max_node_executions" not in limits:
        limits["max_node_executions"] = min(MAX_NODE_EXECUTIONS_CAP, max(20, 10 * len(nodes)))
        warnings.append("limits.max_node_executions defaulted")
    if "max_duration" not in limits:
        limits["max_duration"] = "7d" if timer_count else "2h"
        warnings.append("limits.max_duration defaulted")
    if "max_llm_calls" not in limits:
        limits["max_llm_calls"] = min(MAX_LLM_CALLS_CAP, max(1, 3 * agent_count))
        warnings.append("limits.max_llm_calls defaulted")

    doc: dict[str, Any] = {
        "workflow": ir.name,
        "description": ir.description,
        "trigger": trigger,
        "limits": limits,
        "nodes": nodes,
        "edges": edges,
    }
    return doc, warnings


def doc_to_yaml(doc: dict[str, Any]) -> str:
    return pyyaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=88)


# ---------------------------------------------------------------------------
#  Validation: schema + catalogs (+ the secrets rule)
# ---------------------------------------------------------------------------


def _walk_strings(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        return [s for v in value.values() for s in _walk_strings(v)]
    if isinstance(value, list):
        return [s for v in value for s in _walk_strings(v)]
    return []


def validate_generated(
    doc: dict[str, Any], ctx: BuilderContext
) -> tuple[list[str], list[dict[str, Any]]]:
    """Schema-validate + catalog-check a compiled document.

    Every error names valid alternatives where they exist — the
    repair-feedback content the model fixes against."""
    errors: list[str] = []
    structured: list[dict[str, Any]] = []

    for s in _walk_strings(doc):
        if _ENV_OR_SECRET_RE.search(s):
            errors.append(
                f"environment/secret references are not allowed in generated "
                f"documents (found {s!r}); reference connectors implicitly "
                "through actions instead"
            )

    try:
        load_workflow_doc(doc)
    except WorkflowValidationError as exc:
        errors.extend(str(exc).splitlines()[:1])
        structured.extend(exc.structured)

    def entry(node_id: str | None, field_name: str | None, msg: str) -> None:
        errors.append(msg)
        structured.append(
            {
                "loc": [],
                "msg": msg,
                "type": "catalog",
                "node_id": node_id,
                "edge_index": None,
                "field": field_name,
            }
        )

    agent_names = set(ctx.agent_names)
    action_names = set(ctx.action_names)
    for node in doc.get("nodes", []):
        if not isinstance(node, dict):
            continue
        nid = node.get("id") if isinstance(node.get("id"), str) else None
        agent = node.get("agent")
        if isinstance(agent, str) and agent and agent not in agent_names:
            entry(
                nid,
                "agent",
                f"unknown agent {agent!r}; available: {ctx.agent_names}",
            )
        runner = node.get("runner")
        if isinstance(runner, str) and runner and runner not in KNOWN_RUNNERS:
            entry(
                nid,
                "runner",
                f"unknown runner {runner!r}; available: {list(KNOWN_RUNNERS)}",
            )
        action = node.get("action")
        if isinstance(action, str) and action and action not in action_names:
            entry(
                nid,
                "action",
                f"unknown action {action!r}; available: {ctx.action_names}",
            )
    trigger = doc.get("trigger")
    if isinstance(trigger, dict) and trigger.get("type") == "webhook":
        provider = trigger.get("provider")
        if provider not in TRIGGER_PROVIDERS:
            entry(
                None,
                "trigger.provider",
                f"unknown trigger provider {provider!r}; "
                f"available: {list(TRIGGER_PROVIDERS)}",
            )
    return errors, structured


# ---------------------------------------------------------------------------
#  needs_setup: what the user must configure before this doc runs
# ---------------------------------------------------------------------------

_ACTION_CONNECTOR_PREFIXES = (
    ("jira.", "jira"),
    ("gitlab.", "gitlab"),
    ("github.", "github"),
)


def needs_setup(doc: dict[str, Any]) -> list[dict[str, str]]:
    """Doc-derived setup checklist. Server-side and store-free: the
    frontend joins these with the live connector state."""
    out: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def add(kind: str, ident: str, reason: str) -> None:
        if (kind, ident) in seen:
            return
        seen.add((kind, ident))
        out.append({"kind": kind, "id": ident, "reason": reason})

    nodes = [n for n in doc.get("nodes", []) if isinstance(n, dict)]
    for node in nodes:
        action = node.get("action")
        if not isinstance(action, str):
            continue
        for prefix, connector in _ACTION_CONNECTOR_PREFIXES:
            if action.startswith(prefix):
                add("connector", connector, f"action {action} needs {connector}")
        if action.startswith("repo."):
            host = None
            with_args = node.get("with")
            if isinstance(with_args, dict):
                host = with_args.get("repo_host")
            if isinstance(host, str) and "github" in host:
                add("connector", "github", f"action {action} targets GitHub")
            elif isinstance(host, str) and "gitlab" in host:
                add("connector", "gitlab", f"action {action} targets GitLab")
            else:
                add(
                    "connector",
                    "repo",
                    f"action {action} needs a repo provider (GitHub or GitLab)",
                )
    if any(n.get("type") == "agent" and n.get("agent") for n in nodes):
        add("connector", "llm", "agent nodes need an LLM credential (or managed inference)")
    trigger = doc.get("trigger")
    if isinstance(trigger, dict):
        if trigger.get("type") == "webhook" and isinstance(trigger.get("provider"), str):
            add(
                "webhook_secret",
                f"webhook.{trigger['provider']}.secret",
                "webhook triggers verify deliveries against a stored secret",
            )
        inputs = trigger.get("inputs")
        if isinstance(inputs, dict):
            for key, value in inputs.items():
                if value == "!required":
                    add("trigger_input", key, "caller must supply this input")
    return out


# ---------------------------------------------------------------------------
#  Prompts
# ---------------------------------------------------------------------------

_SCHEMA_CHEAT_SHEET = """\
d3bs workflows are durable graphs:
- Node kinds: `agent` (a NAMED agent from the catalog; its `params` become
  the agent's template variables; optional `model` overrides that agent's
  model for this node — same configured provider), `action` (a deterministic call from the
  action catalog; `params` are its arguments), `timer` (a `duration` like
  30s/15m/2h/7d that parks the run durably — use timers for polling loops),
  `human` (an approval gate: `prompt` is the question shown to a person,
  `choices` the decisions offered — defaults to approve/reject — and an
  optional `timeout` duration after which the run auto-decides "timeout";
  use it for approval gates before irreversible actions; routing reads
  `$nodes.<id>.outputs.decision`).
- Edges connect node ids; `to` may also be a terminal sentinel: done,
  failed, escalated. At least one edge must reach a terminal. An edge
  without `if` always fires. Conditions are a small restricted
  expression language (NOT Jinja/Python — no arithmetic, no method
  calls): `$trigger.<path>` / `$nodes.<id>.status` /
  `$nodes.<id>.outputs.<key>` / `$nodes.<id>.error` / `$run.<field>`
  refs (dotted, `[n]`/`['key']` indexing); operators `== != < <= > >=
  in not in and or not`; string/number/true/false/null literals and
  `[a, b]` list literals; pipe filters `default(x) lower upper trim
  length int string startswith(s) endswith(s) contains(s) matches(re)`.
  A missing ref reads as `null`, never an error — write
  "$nodes.check.outputs.status | default('') == 'failed'" rather than
  assuming the key exists yet. `$nodes.<id>` must name a real node id
  (checked at validation).
- Cycles are allowed and must be bounded: give loop-back edges a
  `max_fires` cap.
- Values in `params` may reference `$trigger.<input>` /
  `$nodes.<id>.outputs.<key>` or be literals; refs may also be embedded
  inside longer strings ("d3bs/$trigger.ticket_id"). $trigger, $nodes and
  $run are the ONLY roots there (`$secrets.NAME` too, but ONLY inside an
  action node's `with:` — see below); a dotted $token with any other
  root (e.g. $stages.x) is rejected at validation, so write literal text
  that looks like a ref with a doubled dollar ("$$stages.x").
- A webhook-triggered run's raw delivery payload is available as
  `$trigger.payload` from any condition or param, not just from values
  listed in `trigger_map` — e.g. "$trigger.payload.pull_request.number".
- Credentials: NEVER emit a raw token/secret VALUE anywhere in the
  document. To use one inside an action's `with:`, first declare it in
  a top-level `secrets` block — `{NAME: {secret: KEY}}` (a tenant
  credential) or `{NAME: {env: VAR}}` (a server environment variable) —
  then reference it as `$secrets.NAME` in that action's `with:` ONLY
  (never in a condition, `inputs:`, `description`, or `prompt:` —
  rejected at validation). Connectors themselves are configured
  separately; you are only ever naming which declared secret an action
  argument uses.
- `trigger_inputs` maps input name -> "!required" (caller must supply)
  or a default value. Webhook triggers also need `trigger_provider`,
  `trigger_events`, and `trigger_map` (input -> $trigger.payload.<path>)
  covering every required input.
- Scheduled runs: `trigger_type schedule` + `trigger_cron` (a standard
  5-field cron expression, e.g. "0 9 * * mon-fri") — all inputs need
  defaults (no "!required": a schedule has no caller to supply one).
  `trigger_timezone` is optional (default UTC)."""


def _agents_catalog_text(ctx: BuilderContext) -> str:
    lines = []
    for a in sorted(ctx.agents, key=lambda x: x["name"]):
        params = ", ".join(a.get("parameters", [])) or "none"
        lines.append(f"- {a['name']}: {a.get('description', '')} (params: {params})")
    return "\n".join(lines) or "- (no agents available)"


def _actions_catalog_text(ctx: BuilderContext) -> str:
    lines = []
    for a in sorted(ctx.actions, key=lambda x: x["name"]):
        lines.append(f"- {a['name']}: {a.get('description', '')}")
    return "\n".join(lines) or "- (no actions available)"


def _examples_text(ctx: BuilderContext) -> str:
    parts = []
    for name, yaml_text in ctx.templates[:2]:
        parts.append(f"Example workflow `{name}`:\n```yaml\n{yaml_text.strip()}\n```")
    return "\n\n".join(parts)


# One shallow-schema field summary per recorder tool ("field (type), ...").
def recorder_parameter_summary(tool_name: str) -> str:
    """Render ``TOOL_SCHEMAS[tool_name]`` as a comma-separated
    ``field (type)`` list, in schema field order."""
    return ", ".join(f"{field} ({t.__name__})" for field, t in TOOL_SCHEMAS[tool_name].items())


#: Minimal valid example call per recorder tool, shown to the model when a
#: round produced no valid recorder call.
_RECORDER_EXAMPLES: dict[str, str] = {
    BUILDER_GRAPH_TOOL_NAME: (
        '{"name": "my_workflow", "nodes": [{"id": "check", "kind": "action", '
        '"action": "<action name from the catalog>"}], '
        '"edges": [{"from": "check", "to": "done"}]}'
    ),
    BUILDER_PLAN_TOOL_NAME: (
        '{"summary": "...", "trigger_type": "manual", '
        '"steps": [{"description": "...", "kind": "action", '
        '"action": "<action name from the catalog>"}]}'
    ),
}


def recorder_feedback(
    tool_short_name: str, tool_name: str, validation_errors: list[str] | None
) -> str:
    """The prompt section for a round that did NOT produce a valid recorder
    call — no tool call at all, a call to a different tool, or arguments
    that failed the recorder's deep (Pydantic) validation."""
    parts = [
        f"Your previous answer did not call {tool_short_name} with the required "
        "shape (no tool call, a different tool, or arguments that failed "
        "validation).",
        f"Call {tool_short_name} exactly once with these parameters: "
        f"{recorder_parameter_summary(tool_name)}",
    ]
    example = _RECORDER_EXAMPLES.get(tool_name)
    if example:
        parts.append(f"Minimal example call: {example}")
    if validation_errors:
        numbered = "\n".join(f"{i + 1}. {e}" for i, e in enumerate(validation_errors[:8]))
        parts.append(f"The arguments you passed failed validation:\n{numbered}")
    return "\n\n".join(parts)


def plan_prompt(
    description: str, ctx: BuilderContext, *, recorder_feedback: str | None = None
) -> str:
    prompt = f"""You are the d3bs workflow builder. A user described an automation;
produce a short reviewable PLAN (not the graph yet) and record it with
the record_workflow_plan tool. Call the tool exactly once and stop.

{_SCHEMA_CHEAT_SHEET}

Available agents:
{_agents_catalog_text(ctx)}

Available actions:
{_actions_catalog_text(ctx)}

Rules:
- Steps must be achievable with the catalogs above; use only listed
  agent/action names in the `agent`/`action` fields.
- Prefer assume-and-state: put reasonable choices in `assumptions`.
  Use `clarifying_questions` ONLY for gaps that would force a guess
  about the user's intent (missing service, ambiguous goal).
- Polling/watching = a timer node looping back to a check.

User's description:
{description}"""
    if recorder_feedback:
        prompt = f"{prompt}\n\n{recorder_feedback}"
    return prompt


def graph_prompt(
    description: str,
    plan: dict[str, Any] | None,
    ctx: BuilderContext,
    *,
    previous_ir: str | None = None,
    errors: list[str] | None = None,
    recorder_feedback: str | None = None,
) -> str:
    parts = [
        """You are the d3bs workflow builder. Produce the COMPLETE workflow
graph for the user's automation and record it with the
record_workflow_graph tool. Call the tool exactly once and stop.""",
        _SCHEMA_CHEAT_SHEET,
        f"Available agents:\n{_agents_catalog_text(ctx)}",
        f"Available actions:\n{_actions_catalog_text(ctx)}",
    ]
    examples = _examples_text(ctx)
    if examples:
        parts.append(examples)
    parts.append(
        """Graph shape to record:
- name: a lowercase slug for the workflow
- nodes: [{id, kind: agent|action|timer|human, agent?, model?, action?,
  duration?, prompt?, choices?, timeout?, params?, retry_max?,
  timeout_seconds?, edge_mode?, outputs?}]
- edges: [{from, to, if?, max_fires?}] — reach a terminal sentinel
- trigger_type/trigger_provider/trigger_events/trigger_inputs/trigger_map
  /trigger_cron/trigger_timezone
- limits may be omitted (safe defaults are applied)"""
    )
    if plan:
        parts.append(f"The user approved this plan — follow it:\n{json.dumps(plan, indent=1)}")
    parts.append(f"User's description:\n{description}")
    if previous_ir and errors:
        numbered = "\n".join(f"{i + 1}. {e}" for i, e in enumerate(errors[:8]))
        parts.append(
            f"""Your previous graph failed validation. Fix ONLY these problems and
re-record the FULL corrected graph:
{numbered}

Previous graph:
{previous_ir}"""
        )
    if recorder_feedback:
        parts.append(recorder_feedback)
    return "\n\n".join(parts)


def instructions_prompt(
    description: str,
    *,
    agent_name: str | None,
    parameters: list[str],
    tools: list[str],
    current_instructions: str | None,
) -> str:
    params_text = ", ".join(parameters) or "(none yet — introduce what the job needs)"
    tools_text = ", ".join(tools) or "(none selected)"
    parts = [
        f"""You draft instruction templates for d3bs agents — reusable LLM
workers that workflow nodes parameterize via inputs. Write the
instructions for the agent described below and record them with the
record_agent_instructions tool. Call the tool exactly once and stop.

Rules:
- The instructions are a Jinja2 template: reference every dynamic value
  as {{{{ parameter_name }}}}. Declare a variable for each input the
  calling node should supply. Parameters to use: {params_text}.
- The agent may only use these tools: {tools_text}. Do not instruct it
  to use anything else. If more would clearly help, list their names in
  suggested_tools instead.
- Be direct and operational: what the agent is, what it receives, what
  it must produce, and when it must stop. No filler.
- Also record a one-line suggested_description.""",
    ]
    if agent_name:
        parts.append(f"Agent name: {agent_name}")
    if current_instructions:
        parts.append(
            f"Current instructions (rewrite, keeping what works):\n{current_instructions}"
        )
    parts.append(f"The agent's job, as described by the user:\n{description}")
    return "\n\n".join(parts)


# ---------------------------------------------------------------------------
#  The service
# ---------------------------------------------------------------------------


def _merge_usage(total: dict[str, Any], usage: dict[str, Any] | None) -> dict[str, Any]:
    for key, value in (usage or {}).items():
        if isinstance(value, (int, float)):
            total[key] = total.get(key, 0) + value
    return total


class BuilderService:
    """Plan / generate / instructions over an injected StageRunner."""

    def __init__(
        self,
        stage_runner: StageRunner,
        context_provider: Callable[[], Awaitable[BuilderContext]],
    ) -> None:
        self._stage_runner = stage_runner
        self._context = context_provider

    async def _call(
        self, stage_id: str, tool_name: str, prompt: str, output_keys: list[str]
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        stage = StageSpec(id=stage_id, agent="__builder__", outputs=output_keys)
        spec = AgentSpec(
            name="__builder__",
            description="the d3bs AI workflow builder",
            prompt=prompt,
            tools=[tool_name],
            max_iterations=4,
            timeout_seconds=180,
        )
        result: StageResult = await self._stage_runner(stage, spec, {}, None)
        if result.status != "ok":
            raise BuilderError(result.error or "builder model produced no structured output")
        return result.outputs or {}, result.token_usage

    async def plan(self, description: str) -> dict[str, Any]:
        ctx = await self._context()
        short_name = short_tool_name(BUILDER_PLAN_TOOL_NAME)
        usage_total: dict[str, Any] = {}
        fb: str | None = None

        for round_no in range(1, MAX_REPAIR_ROUNDS + 1):
            outputs, usage = await self._call(
                "builder_plan",
                BUILDER_PLAN_TOOL_NAME,
                plan_prompt(description, ctx, recorder_feedback=fb),
                list(WorkflowPlanArgs.model_fields),
            )
            _merge_usage(usage_total, usage)
            if not outputs:
                _log.info("builder round %d: no valid recorder call", round_no)
                fb = recorder_feedback(short_name, BUILDER_PLAN_TOOL_NAME, None)
                continue
            try:
                plan_ir = WorkflowPlanArgs.model_validate(outputs)
            except ValidationError as exc:
                _log.info("builder round %d: no valid recorder call", round_no)
                validation_errors = [
                    f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()
                ]
                fb = recorder_feedback(short_name, BUILDER_PLAN_TOOL_NAME, validation_errors)
                continue
            return {"plan": plan_ir.model_dump(), "token_usage": usage_total}

        raise BuilderError(
            f"builder model produced no valid {short_name} call in {MAX_REPAIR_ROUNDS} rounds"
        )

    async def generate(
        self, description: str, plan: dict[str, Any] | None
    ) -> dict[str, Any]:
        ctx = await self._context()
        short_name = short_tool_name(BUILDER_GRAPH_TOOL_NAME)
        usage_total: dict[str, Any] = {}
        previous_ir: str | None = None
        feedback: list[str] | None = None
        fb: str | None = None
        best: tuple[dict[str, Any], list[str], list[str], list[dict[str, Any]]] | None = None

        for round_no in range(1, MAX_REPAIR_ROUNDS + 1):
            outputs, usage = await self._call(
                "builder_graph",
                BUILDER_GRAPH_TOOL_NAME,
                graph_prompt(
                    description,
                    plan,
                    ctx,
                    previous_ir=previous_ir,
                    errors=feedback,
                    recorder_feedback=fb,
                ),
                list(WorkflowGraphArgs.model_fields),
            )
            _merge_usage(usage_total, usage)
            if not outputs:
                _log.info("builder round %d: no valid recorder call", round_no)
                fb = recorder_feedback(short_name, BUILDER_GRAPH_TOOL_NAME, None)
                continue
            try:
                ir = WorkflowGraphArgs.model_validate(outputs)
            except ValidationError as exc:
                _log.info("builder round %d: no valid recorder call", round_no)
                validation_errors = [
                    f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()
                ]
                fb = recorder_feedback(short_name, BUILDER_GRAPH_TOOL_NAME, validation_errors)
                continue
            fb = None
            doc, warnings = compile_graph(ir)
            errors, structured = validate_generated(doc, ctx)
            best = (doc, warnings, errors, structured)
            if not errors:
                return {
                    "ok": True,
                    "name_suggestion": ir.name,
                    "yaml": doc_to_yaml(doc),
                    "doc": doc,
                    "warnings": warnings,
                    "errors": [],
                    "errors_structured": [],
                    "needs_setup": needs_setup(doc),
                    "repair_rounds": round_no - 1,
                    "token_usage": usage_total,
                }
            _log.info(
                "builder round %d: %d validation errors", round_no, len(errors)
            )
            previous_ir = json.dumps(ir.model_dump(by_alias=True), indent=1)
            feedback = errors

        if best is None:
            raise BuilderError(
                f"builder model produced no valid {short_name} call in "
                f"{MAX_REPAIR_ROUNDS} rounds"
            )
        doc, warnings, errors, structured = best
        return {
            "ok": False,
            "name_suggestion": doc.get("workflow", "generated_workflow"),
            "yaml": doc_to_yaml(doc),
            "doc": doc,
            "warnings": warnings,
            "errors": errors,
            "errors_structured": structured,
            "needs_setup": needs_setup(doc),
            "repair_rounds": MAX_REPAIR_ROUNDS,
            "token_usage": usage_total,
        }

    async def instructions(
        self,
        description: str,
        *,
        agent_name: str | None = None,
        parameters: list[str] | None = None,
        tools: list[str] | None = None,
        current_instructions: str | None = None,
    ) -> dict[str, Any]:
        from .agent_loader import derive_parameters

        outputs, usage = await self._call(
            "builder_instructions",
            BUILDER_INSTRUCTIONS_TOOL_NAME,
            instructions_prompt(
                description,
                agent_name=agent_name,
                parameters=parameters or [],
                tools=tools or [],
                current_instructions=current_instructions,
            ),
            list(AgentInstructionsArgs.model_fields),
        )
        if not outputs:
            raise BuilderError("builder model produced no structured output")
        drafted = AgentInstructionsArgs.model_validate(outputs)
        try:
            detected = derive_parameters(drafted.instructions)
        except Exception:  # Jinja syntax slip: still return the draft
            detected = []
        return {
            "instructions": drafted.instructions,
            "suggested_tools": drafted.suggested_tools,
            "suggested_description": drafted.suggested_description,
            "parameters_detected": detected,
            "token_usage": usage,
        }
