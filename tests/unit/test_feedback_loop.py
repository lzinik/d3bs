"""Tests for the feedback_to loop in run_pipeline.

When a stage fails and declares `retry.feedback_to: <target>`, the pipeline
re-enters the target with the failure report, then retries the failing
stage. This tests that:
  1. The target stage is re-run with `feedback` in its inputs.
  2. The failing stage picks up the target's updated outputs on retry.
  3. The loop is bounded by `retry.max`.
  4. If the target itself fails during re-entry, the pipeline escalates.
  5. A missing `feedback_to` target is a non-fatal warning (falls back to
     normal retry).
"""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.pipeline import (
    PipelineSpec,
    StageResult,
    StageSpec,
    run_pipeline,
)


def _agent(name: str = "a") -> AgentSpec:
    return AgentSpec(name=name, description="t", prompt="p", tools=[])


# ---------- happy path: feedback fixes the issue --------------------------


async def test_feedback_loop_fixes_validator_failure_on_second_try() -> None:
    """Validator fails → implementer re-runs with feedback → validator passes."""
    impl_calls: list[dict[str, Any]] = []
    validator_calls: list[int] = []

    async def runner(
        stage: StageSpec,
        agent: AgentSpec | None,
        inputs: dict[str, Any],
        sandbox: Any,
    ) -> StageResult:
        if stage.id == "impl":
            impl_calls.append(dict(inputs))
            return StageResult(
                status="ok",
                outputs={"diff": f"diff-v{len(impl_calls)}"},
            )
        if stage.id == "validator":
            validator_calls.append(1)
            if len(validator_calls) == 1:
                # First run: fail with a lint error.
                return StageResult(
                    status="failed",
                    outputs={"passed": False, "lint_report": "unused import"},
                    error="lint failed",
                )
            # Second run: pass (implementer fixed the issue).
            return StageResult(status="ok", outputs={"passed": True})
        return StageResult(status="ok")

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="impl", agent="impl", outputs=["diff"]),
            StageSpec(
                id="validator",
                runner="builtin:validator",
                inputs={"diff": "$stages.impl.outputs.diff"},
                outputs=["passed"],
                retry={"max": 2, "feedback_to": "impl"},
                needs_sandbox=False,
            ),
        ],
    )
    result = await run_pipeline(
        spec,
        event={},
        agents={"impl": _agent("impl")},
        runner=runner,
    )

    # Pipeline succeeded.
    assert result.status == "ok"
    # Implementer was called TWICE: once in the normal flow, once via feedback.
    assert len(impl_calls) == 2
    # The second call has "feedback" in its inputs.
    assert "feedback" in impl_calls[1]
    assert impl_calls[1]["feedback"]["from_stage"] == "validator"
    assert "lint failed" in impl_calls[1]["feedback"]["error"]
    # Validator was called TWICE: once failed, once passed.
    assert len(validator_calls) == 2


# ---------- bounded: exhausts retries and escalates -----------------------


async def test_feedback_loop_escalates_after_max_retries() -> None:
    """Validator always fails; after `max` retries the pipeline escalates."""

    async def runner(stage, agent, inputs, sandbox) -> StageResult:
        if stage.id == "impl":
            return StageResult(status="ok", outputs={"diff": "d"})
        return StageResult(
            status="failed",
            outputs={"passed": False},
            error="always fails",
        )

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="impl", agent="impl", outputs=["diff"]),
            StageSpec(
                id="validator",
                runner="builtin:validator",
                retry={"max": 2, "on_failure": "escalate", "feedback_to": "impl"},
            ),
        ],
    )
    result = await run_pipeline(
        spec,
        event={},
        agents={"impl": _agent("impl")},
        runner=runner,
    )
    assert result.status == "escalated"
    # Validator was tried 3 times (initial + 2 retries).
    assert result.stages["validator"].attempts == 3


# ---------- target failure during feedback → pipeline stops ---------------


async def test_feedback_target_failure_escalates_pipeline() -> None:
    """If the target stage itself fails during re-entry, the pipeline
    escalates immediately rather than looping."""

    call_count = {"impl": 0, "validator": 0}

    async def runner(stage, agent, inputs, sandbox) -> StageResult:
        call_count[stage.id] = call_count.get(stage.id, 0) + 1
        if stage.id == "impl":
            if call_count["impl"] == 1:
                return StageResult(status="ok", outputs={"diff": "d"})
            # Second call (feedback re-entry): fail.
            return StageResult(status="failed", error="impl crashed on feedback")
        # Validator always fails.
        return StageResult(status="failed", error="lint fails")

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="impl", agent="impl", outputs=["diff"]),
            StageSpec(
                id="validator",
                runner="builtin:validator",
                retry={"max": 3, "feedback_to": "impl"},
            ),
        ],
    )
    result = await run_pipeline(
        spec,
        event={},
        agents={"impl": _agent("impl")},
        runner=runner,
    )
    assert result.status == "escalated"
    assert "impl" in (result.error or "")
    # Validator ran once (failed), then impl was re-entered (failed) → stop.
    assert call_count["impl"] == 2
    assert call_count["validator"] == 1


# ---------- missing feedback_to target is a non-fatal warning -------------


async def test_missing_feedback_target_falls_back_to_normal_retry() -> None:
    """If `feedback_to` references a nonexistent stage, the retry loop still
    works (just without the feedback re-entry)."""
    validator_calls = {"n": 0}

    async def runner(stage, agent, inputs, sandbox) -> StageResult:
        if stage.id == "v":
            validator_calls["n"] += 1
            if validator_calls["n"] < 3:
                return StageResult(status="failed", error="transient")
            return StageResult(status="ok", outputs={"passed": True})
        return StageResult(status="ok", outputs={"x": "1"})

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="v", retry={"max": 3, "feedback_to": "nonexistent"}),
        ],
    )
    result = await run_pipeline(
        spec, event={}, agents={}, runner=runner
    )
    assert result.status == "ok"
    assert validator_calls["n"] == 3


# ---------- feedback injects data the target prompt can read -------------


async def test_feedback_report_shape_is_well_structured() -> None:
    """Verify the `feedback` dict passed to the target has all expected keys."""
    captured_feedback: dict[str, Any] = {}

    async def runner(stage, agent, inputs, sandbox) -> StageResult:
        if stage.id == "target" and "feedback" in inputs:
            captured_feedback.update(inputs["feedback"])
            return StageResult(status="ok", outputs={"x": "fixed"})
        if stage.id == "target":
            return StageResult(status="ok", outputs={"x": "initial"})
        # Failing stage.
        return StageResult(
            status="failed",
            outputs={"lint": "error on line 5"},
            error="lint check failed",
        )

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="target", agent="t", outputs=["x"]),
            StageSpec(
                id="checker",
                retry={"max": 1, "feedback_to": "target"},
            ),
        ],
    )
    await run_pipeline(
        spec,
        event={},
        agents={"t": _agent("t")},
        runner=runner,
    )

    assert captured_feedback["from_stage"] == "checker"
    assert captured_feedback["attempt"] == 1
    assert captured_feedback["error"] == "lint check failed"
    assert captured_feedback["outputs"]["lint"] == "error on line 5"
