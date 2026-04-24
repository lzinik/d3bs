"""Unit tests for the runner dispatcher and the non-LLM validator runner."""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.agent_loader import AgentSpec
from d3bs.core.pipeline import (
    PipelineSpec,
    StageResult,
    StageSpec,
    make_runner_dispatcher,
    run_pipeline,
)
from d3bs.core.runners.validator import make_validator_runner
from d3bs.core.sandbox import ExecResult, Sandbox


class _FakeSandbox(Sandbox):
    """Sandbox stub that records commands and returns caller-supplied results."""

    def __init__(self, responses: dict[str, ExecResult]) -> None:
        self.calls: list[str] = []
        self.responses = responses
        # Fallback ok result.
        self._default = ExecResult(0, "", "")

    async def start(self) -> str:
        return "cid"

    async def exec(self, command: str, timeout: float = 60.0, env=None) -> ExecResult:  # noqa: ARG002
        self.calls.append(command)
        for pattern, response in self.responses.items():
            if pattern in command:
                return response
        return self._default

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "cid"

    async def destroy(self) -> None:
        pass


# ---------- dispatcher ----------------------------------------------------


async def test_dispatcher_routes_to_llm_when_no_runner_field() -> None:
    async def llm_runner(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="ok", outputs={"who": "llm"})

    async def nonllm(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        raise AssertionError("non-LLM runner must not be invoked for LLM stages")

    disp = make_runner_dispatcher(llm_runner, {"builtin:validator": nonllm})

    result = await disp(StageSpec(id="s", agent="a"), None, {}, None)
    assert result.outputs["who"] == "llm"


async def test_dispatcher_routes_to_named_non_llm_runner() -> None:
    async def llm_runner(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        raise AssertionError("llm runner must not be invoked for non-LLM stages")

    async def validator(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="ok", outputs={"who": "validator"})

    disp = make_runner_dispatcher(llm_runner, {"builtin:validator": validator})

    stage = StageSpec(id="v", runner="builtin:validator")
    result = await disp(stage, None, {}, None)
    assert result.outputs["who"] == "validator"


async def test_dispatcher_unknown_runner_id_fails_cleanly() -> None:
    async def llm_runner(stage, agent, inputs, sandbox) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="ok")

    disp = make_runner_dispatcher(llm_runner, {})
    stage = StageSpec(id="v", runner="builtin:nonexistent")
    result = await disp(stage, None, {}, None)
    assert result.status == "failed"
    assert "unknown runner" in result.error.lower()


# ---------- validator -----------------------------------------------------


async def test_validator_reports_pass_when_tests_pass() -> None:
    sandbox = _FakeSandbox(
        responses={
            "pytest -q": ExecResult(0, "3 passed in 0.1s", ""),
            # detection ls returns empty = falls back to pytest -q
            "ls ": ExecResult(0, "", ""),
            "grep ": ExecResult(1, "", ""),  # no ruff config
        }
    )
    runner = make_validator_runner()
    stage = StageSpec(id="validator", runner="builtin:validator", needs_sandbox=True)
    result = await runner(stage, None, {}, sandbox)

    assert result.status == "ok"
    assert result.outputs["passed"] is True
    assert result.outputs["test_report"]["command"] == "pytest -q"
    assert result.outputs["test_report"]["exit_code"] == 0
    assert result.outputs["lint_report"]["skipped"] is True  # ruff not configured


async def test_validator_reports_failure_when_tests_fail() -> None:
    sandbox = _FakeSandbox(
        responses={
            "pytest -q": ExecResult(
                1,
                "",
                "FAILED tests/test_auth.py::test_timeout",
            ),
            "ls ": ExecResult(0, "", ""),
            "grep ": ExecResult(1, "", ""),
        }
    )
    runner = make_validator_runner()
    stage = StageSpec(id="validator", runner="builtin:validator", needs_sandbox=True)
    result = await runner(stage, None, {}, sandbox)

    assert result.status == "failed"
    assert result.outputs["passed"] is False
    assert "FAILED" in result.outputs["test_report"]["stderr_tail"]


async def test_validator_without_sandbox_fails_cleanly() -> None:
    runner = make_validator_runner()
    stage = StageSpec(id="validator", runner="builtin:validator")
    result = await runner(stage, None, {}, None)
    assert result.status == "failed"
    assert "sandbox" in result.error.lower()


async def test_validator_detects_ruff_from_pyproject() -> None:
    """If pyproject.toml has [tool.ruff], lint command is 'ruff check .'."""
    sandbox = _FakeSandbox(
        responses={
            "pytest -q": ExecResult(0, "", ""),
            "ls ": ExecResult(0, "", ""),  # no direct config files
            # grep returns the file path when [tool.ruff exists
            "grep -l '\\[tool\\.ruff'": ExecResult(0, "/tmp/ws/pyproject.toml\n", ""),
            "ruff check": ExecResult(0, "All checks passed.", ""),
        }
    )
    runner = make_validator_runner()
    stage = StageSpec(id="validator", runner="builtin:validator", needs_sandbox=True)
    result = await runner(stage, None, {}, sandbox)

    assert result.outputs["passed"] is True
    assert result.outputs["lint_report"].get("command") == "ruff check ."


# ---------- run_pipeline end-to-end with dispatcher -----------------------


async def test_run_pipeline_with_dispatcher_mixes_llm_and_nonllm() -> None:
    """End-to-end: a pipeline with one LLM stage + one non-LLM validator stage."""
    sandbox = _FakeSandbox(
        responses={
            "pytest -q": ExecResult(0, "ok", ""),
            "ls ": ExecResult(0, "", ""),
            "grep ": ExecResult(1, "", ""),
        }
    )

    async def llm_runner(stage, agent_spec, inputs, sb) -> StageResult:  # type: ignore[no-untyped-def]
        return StageResult(status="ok", outputs={"impl_did_something": True})

    dispatcher = make_runner_dispatcher(
        llm_runner,
        {"builtin:validator": make_validator_runner()},
    )

    spec = PipelineSpec(
        name="test",
        stages=[
            StageSpec(id="impl", agent="implementer", outputs=["impl_did_something"]),
            StageSpec(
                id="validate",
                runner="builtin:validator",
                inputs={},
                outputs=["passed"],
                needs_sandbox=True,
            ),
        ],
    )
    result = await run_pipeline(
        spec,
        event={},
        agents={"implementer": AgentSpec(name="implementer", description="t", prompt="p")},
        runner=dispatcher,
        sandbox=sandbox,
    )

    assert result.status == "ok"
    assert result.stages["impl"].outputs["impl_did_something"] is True
    assert result.stages["validate"].outputs["passed"] is True
