"""Unit tests for d3bs.core.pipeline with stub stage runners.

These tests inject a fake `StageRunner` that returns canned outputs, so we
verify the orchestrator's retry/skip/ref-resolution/escalation logic without
any Claude calls, Docker, or network.
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent
from typing import Any

import pytest

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.pipeline import (
    PipelineError,
    PipelineSpec,
    StageResult,
    StageSpec,
    _eval_skip_if,
    _resolve_ref,
    _skip_if_cache,
    load_pipeline_spec,
    run_pipeline,
)
from d3bs.core.providers import Ticket

# ---------- reference resolution -------------------------------------------


def test_resolve_event_ref() -> None:
    ctx = {"event": {"ticket": {"id": "PROJ-1"}}}
    assert _resolve_ref("$event.ticket.id", ctx) == "PROJ-1"


def test_resolve_stages_ref() -> None:
    ctx = {
        "event": {},
        "stages": {"x": {"outputs": {"y": 42}}},
    }
    assert _resolve_ref("$stages.x.outputs.y", ctx) == 42


def test_resolve_literal_passes_through() -> None:
    ctx: dict[str, Any] = {}
    assert _resolve_ref("plain string", ctx) == "plain string"
    assert _resolve_ref(42, ctx) == 42  # type: ignore[arg-type]


def test_resolve_missing_ref_raises() -> None:
    with pytest.raises(PipelineError, match="could not be resolved"):
        _resolve_ref("$event.missing.deeper", {"event": {"x": 1}})


# ---------- skip_if --------------------------------------------------------


def test_skip_if_truthy() -> None:
    ctx = {"stages": {"x": {"outputs": {"requires_human": True}}}}
    assert _eval_skip_if("stages.x.outputs.requires_human", ctx) is True


def test_skip_if_falsy() -> None:
    ctx = {"stages": {"x": {"outputs": {"requires_human": False}}}}
    assert _eval_skip_if("stages.x.outputs.requires_human", ctx) is False


def test_skip_if_negation() -> None:
    ctx = {"stages": {"v": {"outputs": {"passed": True}}}}
    assert _eval_skip_if("not stages.v.outputs.passed", ctx) is False
    ctx2 = {"stages": {"v": {"outputs": {"passed": False}}}}
    assert _eval_skip_if("not stages.v.outputs.passed", ctx2) is True


# ---------- orchestration --------------------------------------------------


async def _simple_runner(
    stage: StageSpec,
    agent: AgentSpec | None,
    inputs: dict[str, Any],
    sandbox: Any,
) -> StageResult:
    """Default test runner: success, echoes stage.id into outputs."""
    return StageResult(
        status="ok",
        outputs={k: f"{stage.id}-value" for k in stage.outputs} or {"echo": stage.id},
    )


async def test_two_stage_happy_path() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[
            StageSpec(id="a", outputs=["x"]),
            StageSpec(id="b", inputs={"from_a": "$stages.a.outputs.x"}, outputs=["y"]),
        ],
    )
    agents: dict[str, AgentSpec] = {}
    result = await run_pipeline(
        spec, event={}, agents=agents, runner=_simple_runner
    )
    assert result.status == "ok"
    assert result.stages["a"].outputs["x"] == "a-value"
    assert result.stages["b"].outputs["y"] == "b-value"


async def test_skip_if_skips_stage() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[
            StageSpec(id="a", outputs=["flag"]),
            StageSpec(
                id="b",
                inputs={"from_a": "$stages.a.outputs.flag"},
                outputs=["y"],
                skip_if="stages.a.outputs.flag",
            ),
        ],
    )

    async def runner(
        stage: StageSpec,
        _a: AgentSpec | None,
        _i: dict[str, Any],
        _s: Any,
    ) -> StageResult:
        if stage.id == "a":
            return StageResult(status="ok", outputs={"flag": True})
        # b should be skipped and never invoked
        raise AssertionError("stage b must be skipped")

    result = await run_pipeline(spec, event={}, agents={}, runner=runner)
    assert result.stages["b"].status == "skipped"
    assert result.status == "ok"


async def test_retry_then_succeed() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[StageSpec(id="flaky", outputs=["x"], retry={"max": 3})],
    )
    attempts: list[int] = []

    async def runner(stage: StageSpec, _a, _i, _s) -> StageResult:  # type: ignore[no-untyped-def]
        attempts.append(1)
        if len(attempts) < 3:
            return StageResult(status="failed", error="transient")
        return StageResult(status="ok", outputs={"x": "finally"})

    result = await run_pipeline(spec, event={}, agents={}, runner=runner)
    assert result.stages["flaky"].outputs["x"] == "finally"
    assert result.stages["flaky"].attempts == 3
    assert result.status == "ok"


async def test_retry_exhausted_escalates_and_stops_pipeline() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[
            StageSpec(
                id="broken",
                outputs=["x"],
                retry={"max": 2, "on_failure": "escalate"},
            ),
            StageSpec(id="after_broken", outputs=["y"]),
        ],
    )

    async def runner(_s, _a, _i, _sb) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="failed", error="always fails")

    result = await run_pipeline(spec, event={}, agents={}, runner=runner)
    assert result.status == "escalated"
    assert result.stages["broken"].status == "escalated"
    assert result.stages["broken"].attempts == 3  # initial + 2 retries
    # Subsequent stages must NOT have run.
    assert "after_broken" not in result.stages


async def test_retry_on_failure_raise_propagates() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[
            StageSpec(id="doomed", retry={"max": 1, "on_failure": "raise"}),
        ],
    )

    async def runner(_s, _a, _i, _sb) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="failed", error="boom")

    with pytest.raises(PipelineError, match="doomed"):
        await run_pipeline(spec, event={}, agents={}, runner=runner)


async def test_missing_agent_raises() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[StageSpec(id="x", agent="missing")],
    )
    with pytest.raises(PipelineError, match="unknown agent"):
        await run_pipeline(spec, event={}, agents={}, runner=_simple_runner)


async def test_needs_sandbox_without_sandbox_raises() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[StageSpec(id="x", needs_sandbox=True)],
    )
    with pytest.raises(PipelineError, match="sandbox"):
        await run_pipeline(spec, event={}, agents={}, runner=_simple_runner)


async def test_input_ref_resolution_and_runner_sees_resolved_values() -> None:
    spec = PipelineSpec(
        name="p",
        stages=[
            StageSpec(
                id="uses_event",
                inputs={"tid": "$event.ticket.id", "literal": "hello"},
                outputs=["echo"],
            )
        ],
    )
    seen: dict[str, Any] = {}

    async def runner(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        seen.update(inputs)
        return StageResult(status="ok", outputs={"echo": inputs["tid"]})

    await run_pipeline(
        spec,
        event={"ticket": {"id": "PROJ-77"}},
        agents={},
        runner=runner,
    )
    assert seen == {"tid": "PROJ-77", "literal": "hello"}


# ---------- YAML loading ---------------------------------------------------


def test_load_pipeline_yaml(tmp_path: Path) -> None:
    pf = tmp_path / "p.yaml"
    pf.write_text(
        dedent(
            """
            name: solve_ticket
            stages:
              - id: reader
                agent: ticket_reader
                inputs: { ticket: $event.ticket }
                outputs: [summary]
              - id: impl
                agent: implementer
                inputs:
                  context: $stages.reader.outputs.summary
                outputs: [diff]
                retry: { max: 3, on_failure: escalate }
                needs_sandbox: true
            """
        ).lstrip()
    )
    spec = load_pipeline_spec(pf, env={})
    assert spec.name == "solve_ticket"
    assert len(spec.stages) == 2
    assert spec.stages[1].retry.max == 3
    assert spec.stages[1].needs_sandbox is True


# ===========================================================================
#  M9 (round 4) — skip_if templates are compiled once and cached
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_m9_skip_if_templates_cached() -> None:
    _skip_if_cache.clear()
    # First evaluation populates the cache.
    _eval_skip_if(
        "stages.x.outputs.requires_human",
        {"stages": {"x": {"outputs": {"requires_human": True}}}},
    )
    assert "stages.x.outputs.requires_human" in _skip_if_cache

    # Capture the template object; second eval should reuse it, not re-compile.
    first = _skip_if_cache["stages.x.outputs.requires_human"]
    _eval_skip_if(
        "stages.x.outputs.requires_human",
        {"stages": {"x": {"outputs": {"requires_human": False}}}},
    )
    assert _skip_if_cache["stages.x.outputs.requires_human"] is first


# ===========================================================================
#  S2 (round-2 audit) — skip_if uses SandboxedEnvironment: blocks
#  `__class__`-style attribute escape even in a Jinja2 expression
#  S4 (round-2 audit) — pipeline $ref rejects underscore/dunder path parts
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold. This
#  is the LEGACY pipeline's own dunder guard on `_eval_skip_if`/
#  `_resolve_ref`; the new workflow engine has the analogous guard on its
#  own `refs.py`/`conditions.py`, covered separately in
#  test_workflow_refs.py / test_workflow_conditions.py / test_props_refs.py
#  — different modules, not duplicates of these.)
# ===========================================================================


def test_s2_skip_if_cannot_access_dunder_attributes() -> None:
    """`SandboxedEnvironment` blocks `__class__` and friends even in a Jinja2
    expression. A malicious pipeline YAML with `skip_if: obj.__class__` is
    neutered."""

    class Obj:
        pass

    with pytest.raises(PipelineError):
        _eval_skip_if("obj.__class__", {"obj": Obj()})


def test_s4_ref_with_dunder_part_is_rejected() -> None:
    with pytest.raises(PipelineError, match="underscore-prefixed"):
        _resolve_ref("$event.ticket.__class__", {"event": {"ticket": Ticket(id="X", title="t")}})


def test_s4_ref_with_single_underscore_is_rejected() -> None:
    with pytest.raises(PipelineError, match="underscore-prefixed"):
        _resolve_ref("$event._private", {"event": {"_private": "secret"}})


def test_s4_normal_ref_still_resolves() -> None:
    assert _resolve_ref("$event.ticket.id", {"event": {"ticket": {"id": "PROJ-1"}}}) == "PROJ-1"
