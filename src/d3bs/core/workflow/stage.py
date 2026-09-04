"""Stage types and `$`-reference resolution shared by the legacy pipeline
and the graph workflow engine.

Moved here (Phase 3, decision #2 — legacy freeze) from `core/pipeline.py`
so the engine core no longer depends on the legacy pipeline module:
`core/workflow/engine.py` needs `StageSpec`/`StageResult`/`StageRunner` to
invoke agent nodes, and `core/workflow/refs.py` needs `PipelineError`/
`resolve_ref` for its own dotted-path walk. `core/pipeline.py` re-exports
every name here so legacy callers (the `d3bs legacy` commands, frozen
until v0.3) keep working unchanged.

`resolve_ref` is the new public name; `_resolve_ref` stays as an alias
for the pipeline module's original (private-by-convention) spelling.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import BaseModel, Field

from ..agent_loader import AgentSpec
from ..sandbox import Sandbox

# ----------------------------------------------------------------------------
#  Errors
# ----------------------------------------------------------------------------


class PipelineError(RuntimeError):
    """Any pipeline-level failure."""


# ----------------------------------------------------------------------------
#  Stage schema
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


# Stage runner signature: (stage, agent_spec_or_None, resolved_inputs, sandbox) → StageResult.
StageRunner = Callable[
    [StageSpec, AgentSpec | None, dict[str, Any], Sandbox | None],
    Awaitable[StageResult],
]


# ----------------------------------------------------------------------------
#  Reference resolution
# ----------------------------------------------------------------------------


_REF_PREFIX = "$"


def resolve_ref(ref: str, ctx: dict[str, Any]) -> Any:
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


#: Backward-compatible alias — every legacy caller (`core/pipeline.py`,
#: `core/workflow/refs.py` prior to this move) used the underscore spelling.
_resolve_ref = resolve_ref
