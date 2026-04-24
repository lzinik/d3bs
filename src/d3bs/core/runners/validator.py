"""Non-LLM validator stage runner.

Runs the project's linter + test suite in the sandbox after the implementer
finishes. Keeps verbose lint/test output out of the implementer's context —
the implementer sees only a structured pass/fail summary if the validator
fails and the pipeline's feedback loop re-enters it.

Design choices:
  - Auto-detect toolchain (same heuristics as `tool_server._detect_test_command`,
    plus linter detection). Override by setting `command` and `lint_command`
    in the stage's `inputs` (YAML-configurable).
  - No LLM involvement — this is deterministic. Output is a structured
    `StageResult` the pipeline can feed back to the implementer or forward
    to the mr_author.
  - Security scanner (Semgrep) is a hook for Phase 4; leave a stub entry
    in the outputs so the consumer shape is stable.
"""

from __future__ import annotations

import logging
from typing import Any

from ..pipeline import StageResult, StageSpec
from ..sandbox import Sandbox

_log = logging.getLogger(__name__)


def make_validator_runner(
    *,
    default_test_command: str = "",
    default_lint_command: str = "",
    timeout_seconds: float = 600.0,
):
    """Create a validator stage runner.

    The returned callable matches the `StageRunner` protocol.
    """

    async def runner(
        stage: StageSpec,
        agent_spec: Any,  # unused — this is a non-LLM runner
        inputs: dict[str, Any],  # noqa: ARG001
        sandbox: Sandbox | None,
    ) -> StageResult:
        if sandbox is None:
            return StageResult(
                status="failed",
                error=f"Stage {stage.id!r} (validator) requires a sandbox but none was bound.",
            )

        test_cmd = default_test_command or await _detect_test_command(sandbox)
        lint_cmd = default_lint_command or await _detect_lint_command(sandbox)

        lint_report: dict[str, Any] = {"skipped": True}
        if lint_cmd:
            lint_result = await sandbox.exec(lint_cmd, timeout=timeout_seconds)
            lint_report = {
                "command": lint_cmd,
                "exit_code": lint_result.exit_code,
                "passed": lint_result.ok,
                "stdout_tail": _tail(lint_result.stdout, 2000),
                "stderr_tail": _tail(lint_result.stderr, 1000),
            }

        test_result = await sandbox.exec(test_cmd, timeout=timeout_seconds)
        test_report = {
            "command": test_cmd,
            "exit_code": test_result.exit_code,
            "passed": test_result.ok,
            "stdout_tail": _tail(test_result.stdout, 4000),
            "stderr_tail": _tail(test_result.stderr, 2000),
        }

        passed = test_report["passed"] and (
            lint_report.get("passed", True) if not lint_report.get("skipped") else True
        )

        return StageResult(
            status="ok" if passed else "failed",
            outputs={
                "lint_report": lint_report,
                # Phase 4 will populate this with Semgrep / secret-scan output.
                "security_report": {"skipped": True},
                "test_report": test_report,
                "passed": passed,
            },
            error=None if passed else "validator failed — feedback should re-enter implementer",
        )

    return runner


# ----------------------------------------------------------------------------
#  Detection helpers (a bit more thorough than the tool_server counterpart)
# ----------------------------------------------------------------------------


async def _detect_test_command(sandbox: Sandbox) -> str:
    ws = sandbox.workspace_path()
    check = await sandbox.exec(
        f"ls {ws}/package.json {ws}/Cargo.toml {ws}/go.mod "
        f"{ws}/pyproject.toml {ws}/pytest.ini 2>/dev/null | sort -u",
        timeout=5.0,
    )
    present = set(check.stdout.split())
    if any(p.endswith("package.json") for p in present):
        return "npm test --silent"
    if any(p.endswith("Cargo.toml") for p in present):
        return "cargo test --quiet"
    if any(p.endswith("go.mod") for p in present):
        return "go test ./..."
    return "pytest -q"


async def _detect_lint_command(sandbox: Sandbox) -> str:
    ws = sandbox.workspace_path()
    # Strongest signal first: dedicated config files.
    check = await sandbox.exec(
        f"ls {ws}/.eslintrc.json {ws}/.eslintrc.js {ws}/.eslintrc.yml "
        f"{ws}/ruff.toml 2>/dev/null",
        timeout=5.0,
    )
    present = check.stdout
    if ".eslintrc" in present:
        return "npx eslint ."
    if "ruff.toml" in present:
        return "ruff check ."

    # Weaker signal: pyproject.toml with a [tool.ruff] section.
    pyproject = await sandbox.exec(
        f"grep -l '\\[tool\\.ruff' {ws}/pyproject.toml 2>/dev/null",
        timeout=5.0,
    )
    if pyproject.ok and pyproject.stdout.strip():
        return "ruff check ."

    return ""  # no lint step — silently skip


def _tail(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    return "... [truncated] ...\n" + text[-max_chars:]
