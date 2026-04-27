"""Pipeline orchestrator.

Runs a fixed sequence of stages defined by a pipeline YAML. Each stage
executes exactly one agent (or a non-LLM runner) and produces a dict of
named outputs. Later stages can refer to earlier outputs via `$stages.*`
references and to the triggering event via `$event.*`.

Intentional non-goals:
  - No dynamic branching beyond `skip_if`. If a workflow doesn't fit a
    fixed DAG, fork it into a new pipeline YAML. Don't build Temporal-lite.
  - No parallel stages. Stages run sequentially.
  - Retry is bounded and escalates on exhaustion — never retries infinitely.

Stage runner contract: `StageRunner` is a callable the caller supplies. The
default runner would call `claude_agent_sdk.query()` with the agent spec's
prompt/tools, but the pipeline treats it as an opaque async function. This
makes the pipeline trivially testable with a fake runner that returns a
canned dict of outputs.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import yaml
from jinja2 import StrictUndefined, TemplateError
from jinja2.sandbox import SandboxedEnvironment
from pydantic import BaseModel, Field, ValidationError

from .agent_loader import AgentSpec
from .config import ConfigError, _read_yaml_bounded, _walk_and_expand
from .log import log_event
from .sandbox import Sandbox

_log = logging.getLogger(__name__)


# ----------------------------------------------------------------------------
#  Pipeline schema
# ----------------------------------------------------------------------------


class RetryPolicy(BaseModel):
    max: int = 0
    backoff: Literal["none", "linear", "exponential"] = "exponential"
    # Terminal action when `max` is exhausted.
    on_failure: Literal["escalate", "skip_remaining", "raise"] = "escalate"
    # For validator-style stages: re-enter a prior stage before giving up.
    feedback_to: str | None = None


class StageSpec(BaseModel):
    id: str
    agent: str | None = None  # agent name; None means non-LLM runner
    runner: str | None = None  # non-LLM runner name (e.g. "builtin:noop")
    inputs: dict[str, str] = Field(default_factory=dict)
    # Declared output keys. If the stage returns something else, we raise.
    outputs: list[str] = Field(default_factory=list)
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    skip_if: str | None = None
    needs_sandbox: bool = False


class PipelineSpec(BaseModel):
    name: str
    description: str = ""
    stages: list[StageSpec]
    # What to do when the pipeline as a whole fails (after per-stage escalation).
    on_failure: dict[str, Any] = Field(default_factory=dict)


def load_pipeline_spec(
    path: str | Path,
    *,
    env: dict[str, str] | None = None,
) -> PipelineSpec:
    """Low-level loader: parse a pipeline YAML file with no overlay."""
    import os as _os

    p = Path(path).expanduser()
    if not p.is_file():
        raise ConfigError(f"Pipeline YAML not found: {p}")
    try:
        raw = yaml.safe_load(_read_yaml_bounded(p)) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML at {p}: {e}") from e
    expanded = _walk_and_expand(raw, dict(_os.environ) if env is None else env)
    try:
        return PipelineSpec.model_validate(expanded)
    except ValidationError as e:
        raise ConfigError(f"Pipeline validation failed at {p}:\n{e}") from e


def load_pipeline(
    name: str,
    *,
    env: dict[str, str] | None = None,
    override_yaml: str | Path | None = None,
) -> PipelineSpec:
    """Return a `PipelineSpec` for the built-in pipeline `name`, optionally overlaid.

    Zero-config path: `load_pipeline("solve_ticket")` returns the built-in.
    Override path: `override_yaml=Path("./config/pipelines/solve_ticket.yaml")`
    — top-level keys in the YAML replace the built-in's values. If the file
    doesn't exist, the built-in is used as-is (not an error).
    """
    # Local import avoids a cycle.
    import os as _os

    from ..pipelines import BUILTIN_PIPELINES

    if name not in BUILTIN_PIPELINES:
        raise ConfigError(
            f"No built-in pipeline named {name!r}. "
            f"Available: {sorted(BUILTIN_PIPELINES)}"
        )

    base = dict(BUILTIN_PIPELINES[name])
    effective_env = dict(_os.environ) if env is None else env

    override: dict[str, Any] = {}
    if override_yaml is not None:
        p = Path(override_yaml).expanduser()
        if p.is_file():
            try:
                override_raw = yaml.safe_load(_read_yaml_bounded(p)) or {}
            except yaml.YAMLError as e:
                raise ConfigError(f"Invalid YAML at {p}: {e}") from e
            override = _walk_and_expand(override_raw, effective_env)
        else:
            # M7: visibility on override paths that don't exist.
            _log.info(
                "Pipeline %r override path %s not found; using built-in defaults.",
                name,
                p,
            )

    merged = {**base, **override}  # top-level scalar keys overridden; lists replaced
    try:
        return PipelineSpec.model_validate(merged)
    except ValidationError as e:
        raise ConfigError(
            f"Pipeline {name!r} validation failed after overlay:\n{e}"
        ) from e


# ----------------------------------------------------------------------------
#  Stage runner contract
# ----------------------------------------------------------------------------


StageStatus = Literal["ok", "skipped", "failed", "escalated"]


@dataclass
class StageResult:
    """What a stage returns. `outputs` keys must match `StageSpec.outputs`."""

    status: StageStatus
    outputs: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    # Number of attempts used (1 = succeeded on first try).
    attempts: int = 1
    # Token usage from the underlying LLM call, if available.
    token_usage: dict[str, Any] | None = None


@dataclass
class PipelineResult:
    """Aggregate of all stage results."""

    pipeline_name: str
    status: StageStatus
    stages: dict[str, StageResult] = field(default_factory=dict)
    error: str | None = None


# Stage runner signature: (stage, agent_spec_or_None, resolved_inputs, sandbox) → StageResult.
StageRunner = Callable[
    [StageSpec, AgentSpec | None, dict[str, Any], Sandbox | None],
    Awaitable[StageResult],
]


def make_runner_dispatcher(
    llm_runner: StageRunner,
    non_llm_runners: dict[str, StageRunner],
) -> StageRunner:
    """Compose a runner that routes per-stage.

    If the `StageSpec.runner` field is set, the string is looked up in
    `non_llm_runners`. Otherwise the `llm_runner` handles the stage.
    Unknown runner names produce a clear failure.
    """

    async def dispatcher(
        stage: StageSpec,
        agent_spec: AgentSpec | None,
        inputs: dict[str, Any],
        sandbox: Sandbox | None,
    ) -> StageResult:
        if stage.runner is not None:
            impl = non_llm_runners.get(stage.runner)
            if impl is None:
                return StageResult(
                    status="failed",
                    error=(
                        f"Stage {stage.id!r} requested unknown runner "
                        f"{stage.runner!r}. Known: {sorted(non_llm_runners)}."
                    ),
                )
            return await impl(stage, agent_spec, inputs, sandbox)
        return await llm_runner(stage, agent_spec, inputs, sandbox)

    return dispatcher


# ----------------------------------------------------------------------------
#  Reference resolution
# ----------------------------------------------------------------------------


_REF_PREFIX = "$"


def _resolve_ref(ref: str, ctx: dict[str, Any]) -> Any:
    """Resolve a `$event.foo.bar` or `$stages.x.outputs.y` reference.

    References are dotted paths starting with `$`. Anything without a leading
    `$` is returned unchanged (it's a literal).

    Security: reject path parts that begin with `_` to prevent a malicious
    pipeline YAML from reaching Python internals (e.g.
    `$event.ticket.__class__.__mro__` exposing base classes) — the same class
    of attack SandboxedEnvironment blocks for Jinja2, applied here for our
    own reference resolver.
    """
    if not isinstance(ref, str) or not ref.startswith(_REF_PREFIX):
        return ref
    path = ref[len(_REF_PREFIX):]
    parts = path.split(".")
    for part in parts:
        if not part or part.startswith("_"):
            raise PipelineError(
                f"Reference {ref!r} is invalid: underscore-prefixed or empty "
                f"path parts are rejected (got {part!r})."
            )
    cur: Any = ctx
    for i, part in enumerate(parts):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif hasattr(cur, part):
            cur = getattr(cur, part)
        else:
            # Build a friendly error showing how far we got.
            got = ".".join(parts[:i]) or "<root>"
            raise PipelineError(
                f"Reference {ref!r} could not be resolved: "
                f"{got} has no attribute {part!r}"
            )
    return cur


def _resolve_inputs(
    inputs: dict[str, str],
    ctx: dict[str, Any],
) -> dict[str, Any]:
    """Resolve every input mapping's value as a `$`-ref or literal."""
    return {k: _resolve_ref(v, ctx) for k, v in inputs.items()}


# ----------------------------------------------------------------------------
#  skip_if evaluation
# ----------------------------------------------------------------------------


# Sandboxed Jinja2 environment for `skip_if` expression evaluation.
# SandboxedEnvironment blocks `__class__`, `__globals__`, etc. so a
# malicious pipeline YAML can't escape into Python internals via skip_if.
_jinja_env = SandboxedEnvironment(
    undefined=StrictUndefined, autoescape=False, keep_trailing_newline=False
)

# M9: compiled-template cache. For daemon mode or repeated runs, the same
# skip_if expression is evaluated once per stage invocation. Parsing Jinja2
# is non-trivial; `from_string` compiles a fresh Template every call.
# Keyed by the raw expression string (small, bounded set in practice).
_skip_if_cache: dict[str, Any] = {}


def _eval_skip_if(expr: str, ctx: dict[str, Any]) -> bool:
    """Evaluate a `skip_if` Jinja2 expression against the pipeline context.

    Templates are compiled once per unique expression and cached for the
    process lifetime; only rendering happens per call.
    """
    template = _skip_if_cache.get(expr)
    if template is None:
        wrapped = "{{ " + expr + " }}"
        try:
            template = _jinja_env.from_string(wrapped)
        except TemplateError as e:
            raise PipelineError(
                f"skip_if compilation failed for {expr!r}: {e}"
            ) from e
        _skip_if_cache[expr] = template
    try:
        result = template.render(**ctx)
    except TemplateError as e:
        raise PipelineError(f"skip_if evaluation failed for {expr!r}: {e}") from e
    # Jinja2 renders to strings; coerce truthiness from common string forms.
    val = result.strip().lower()
    if val in ("true", "1", "yes"):
        return True
    if val in ("false", "0", "no", ""):
        return False
    # Fallback: any non-empty string is truthy.
    return bool(result.strip())


# ----------------------------------------------------------------------------
#  Errors
# ----------------------------------------------------------------------------


class PipelineError(RuntimeError):
    """Any pipeline-level failure."""


# ----------------------------------------------------------------------------
#  Orchestrator
# ----------------------------------------------------------------------------


def _find_stage(spec: PipelineSpec, stage_id: str) -> StageSpec | None:
    """Look up a stage by id in the pipeline spec."""
    return next((s for s in spec.stages if s.id == stage_id), None)


async def _run_feedback(
    *,
    target: StageSpec,
    feedback_from: StageSpec,
    failure: StageResult,
    attempt: int,
    spec: PipelineSpec,
    ctx: dict[str, Any],
    agents: dict[str, AgentSpec],
    runner: StageRunner,
    sandbox: Sandbox | None,
    result: PipelineResult,
) -> StageResult | None:
    """Re-enter a target stage with the failing stage's report as feedback.

    Returns the target's StageResult (so the caller can abort on failure),
    or None if the target can't be run (missing agent, etc.).
    """
    _log.info(
        "feedback loop: re-entering %s with failure report from %s (attempt %d)",
        target.id,
        feedback_from.id,
        attempt,
    )

    # Inject the failure context so the target's prompt can reference it.
    ctx["_feedback"] = {
        "from_stage": feedback_from.id,
        "attempt": attempt,
        "error": failure.error,
        "outputs": failure.outputs,
    }

    target_agent: AgentSpec | None = None
    if target.agent is not None:
        target_agent = agents.get(target.agent)
        if target_agent is None:
            _log.warning("feedback target agent %r not found", target.agent)
            return None

    try:
        target_inputs = _resolve_inputs(target.inputs, ctx)
    except PipelineError as e:
        _log.warning("feedback target %s input resolution failed: %s", target.id, e)
        return StageResult(status="failed", error=str(e))

    # Pass the feedback report as an extra input so the target's prompt can
    # render with it (e.g., "the validator failed because lint found X").
    target_inputs["feedback"] = ctx["_feedback"]

    try:
        target_result = await runner(target, target_agent, target_inputs, sandbox)
    except Exception as e:  # noqa: BLE001
        target_result = StageResult(status="failed", error=f"runner raised: {e}")

    # Update pipeline state.
    result.stages[target.id] = target_result
    ctx["stages"][target.id] = {
        "status": target_result.status,
        "outputs": target_result.outputs,
    }
    return target_result


async def run_pipeline(
    spec: PipelineSpec,
    *,
    event: dict[str, Any],
    agents: dict[str, AgentSpec],
    runner: StageRunner,
    sandbox: Sandbox | None = None,
    pre_computed_stages: dict[str, dict[str, Any]] | None = None,
) -> PipelineResult:
    """Run a pipeline to completion.

    Parameters
    ----------
    spec:
        Parsed pipeline YAML.
    event:
        The event that triggered the pipeline (e.g. `{"ticket": Ticket(...)}`).
    agents:
        Agent specs keyed by name. Stages referring to an unknown agent raise.
    runner:
        The callable that actually executes a stage. See `StageRunner`.
    sandbox:
        A pre-started Sandbox, or None. Stages with `needs_sandbox: true`
        require this to be non-None.
    pre_computed_stages:
        Optional mapping of stage id → pre-computed outputs dict. When a
        stage's id is present here, the pipeline injects a synthetic
        ``StageResult(status="ok", outputs=<value>)`` and skips execution.
        Used by the orchestrator to inject Tier-3 context cache hits so the
        real LLM call is bypassed without modifying the pipeline YAML.
    """
    ctx: dict[str, Any] = {"event": event, "stages": {}}
    result = PipelineResult(pipeline_name=spec.name, status="ok")
    _pre = pre_computed_stages or {}

    pipeline_t0 = time.monotonic()
    log_event(
        _log,
        logging.INFO,
        "pipeline.start",
        pipeline=spec.name,
    )

    for stage in spec.stages:
        # 0. pre-computed injection (Tier-3 cache hit)
        if stage.id in _pre:
            log_event(
                _log,
                logging.INFO,
                "stage.cache_hit",
                stage=stage.id,
            )
            sr = StageResult(status="ok", outputs=_pre[stage.id])
            result.stages[stage.id] = sr
            ctx["stages"][stage.id] = {"status": sr.status, "outputs": sr.outputs}
            continue

        # 1. skip_if
        if stage.skip_if is not None and _eval_skip_if(stage.skip_if, ctx):
            log_event(
                _log,
                logging.INFO,
                "stage.skip",
                stage=stage.id,
                reason=f"skip_if={stage.skip_if!r}",
            )
            sr = StageResult(status="skipped")
            result.stages[stage.id] = sr
            ctx["stages"][stage.id] = {
                "status": sr.status,
                "outputs": sr.outputs,
            }
            continue

        # 2. sandbox precondition
        if stage.needs_sandbox and sandbox is None:
            raise PipelineError(
                f"Stage {stage.id!r} needs a sandbox but none was provided."
            )

        # 3. agent resolution
        agent_spec: AgentSpec | None = None
        if stage.agent is not None:
            if stage.agent not in agents:
                raise PipelineError(
                    f"Stage {stage.id!r} references unknown agent {stage.agent!r}."
                )
            agent_spec = agents[stage.agent]

        # 4. input resolution
        try:
            resolved_inputs = _resolve_inputs(stage.inputs, ctx)
        except PipelineError as e:
            # Input resolution failure is a configuration error, not retry-able.
            result.status = "failed"
            result.error = f"Stage {stage.id}: {e}"
            result.stages[stage.id] = StageResult(status="failed", error=str(e))
            return result

        # 5. run with retry (includes feedback_to loop)
        attempt = 0
        stage_result: StageResult | None = None
        stage_t0 = time.monotonic()
        log_event(_log, logging.INFO, "stage.start", stage=stage.id)
        while True:
            attempt += 1
            try:
                stage_result = await runner(stage, agent_spec, resolved_inputs, sandbox)
            except Exception as e:  # noqa: BLE001 — runner may raise anything
                stage_result = StageResult(
                    status="failed", error=f"runner raised: {e}", attempts=attempt
                )

            if stage_result.status == "ok":
                break
            if attempt > stage.retry.max:
                break  # exhausted retries

            log_event(
                _log,
                logging.WARNING,
                "stage.retry",
                stage=stage.id,
                attempt=attempt,
                error=stage_result.error,
            )

            # --- feedback_to loop ---
            # If this stage declares a feedback target (e.g. validator →
            # implementer), re-enter the target with the failure report so it
            # can fix its work before we retry this stage.
            if stage.retry.feedback_to:
                target = _find_stage(spec, stage.retry.feedback_to)
                if target is None:
                    _log.warning(
                        "feedback_to target %r not found in pipeline; "
                        "skipping feedback loop",
                        stage.retry.feedback_to,
                    )
                else:
                    feedback_result = await _run_feedback(
                        target=target,
                        feedback_from=stage,
                        failure=stage_result,
                        attempt=attempt,
                        spec=spec,
                        ctx=ctx,
                        agents=agents,
                        runner=runner,
                        sandbox=sandbox,
                        result=result,
                    )
                    if feedback_result is not None and feedback_result.status != "ok":
                        # Target itself failed during feedback — escalate the
                        # whole pipeline rather than looping further.
                        result.status = "escalated"
                        result.error = (
                            f"Feedback target {target.id!r} failed during "
                            f"re-entry: {feedback_result.error}"
                        )
                        return result
                    # Re-resolve this stage's inputs so they pick up the
                    # target's updated outputs. Ref resolution may transiently
                    # fail; let the next iteration surface it.
                    import contextlib as _ctxlib
                    with _ctxlib.suppress(PipelineError):
                        resolved_inputs = _resolve_inputs(stage.inputs, ctx)

        assert stage_result is not None  # loop guarantees this
        stage_result.attempts = attempt
        stage_duration_ms = int((time.monotonic() - stage_t0) * 1000)

        # 6. on retry exhaustion
        if stage_result.status != "ok":
            policy = stage.retry.on_failure
            if policy == "raise":
                raise PipelineError(
                    f"Stage {stage.id!r} failed after {attempt} attempts: "
                    f"{stage_result.error}"
                )
            # "escalate" and "skip_remaining" both stop the pipeline cleanly;
            # the caller's on_failure handler decides what to do (e.g. post
            # a "needs human" comment).
            stage_result.status = "escalated" if policy == "escalate" else "failed"
            result.stages[stage.id] = stage_result
            ctx["stages"][stage.id] = {
                "status": stage_result.status,
                "outputs": stage_result.outputs,
                "error": stage_result.error,
            }
            result.status = stage_result.status
            result.error = f"Stage {stage.id} escalated: {stage_result.error}"
            log_event(
                _log,
                logging.ERROR,
                "stage.escalate",
                stage=stage.id,
                error=stage_result.error,
                attempts=attempt,
                duration_ms=stage_duration_ms,
            )
            return result

        # 7. validate declared outputs are present (informational only — we
        #    don't strip extras, and don't require all declared keys, since
        #    some may be optional)
        missing = [k for k in stage.outputs if k not in stage_result.outputs]
        if missing:
            _log.warning(
                "stage %s did not produce declared outputs: %s", stage.id, missing
            )

        # Unpack token usage for structured logging (may be None for non-LLM stages).
        tu = stage_result.token_usage or {}
        log_event(
            _log,
            logging.INFO,
            "stage.complete",
            stage=stage.id,
            status=stage_result.status,
            duration_ms=stage_duration_ms,
            attempts=attempt,
            token_input=tu.get("input_tokens"),
            token_output=tu.get("output_tokens"),
            token_cache_read=tu.get("cache_read_input_tokens"),
        )

        result.stages[stage.id] = stage_result
        ctx["stages"][stage.id] = {
            "status": stage_result.status,
            "outputs": stage_result.outputs,
        }

    pipeline_duration_ms = int((time.monotonic() - pipeline_t0) * 1000)
    log_event(
        _log,
        logging.INFO,
        "pipeline.complete",
        pipeline=spec.name,
        status=result.status,
        duration_ms=pipeline_duration_ms,
    )
    return result
