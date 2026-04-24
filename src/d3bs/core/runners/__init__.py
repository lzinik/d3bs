"""Non-LLM stage runners (e.g. validator).

`DefaultStageRunner` handles LLM-backed stages. This module hosts runners for
stages that don't need an LLM — typically deterministic checks like running
tests, linters, and security scans.

Registry of runners by `runner:` string in the pipeline YAML:

    stages:
      - id: validator
        runner: builtin:validator
        ...

Each built-in runner ID maps to a factory that produces a `StageRunner`
(async callable with the same signature as `DefaultStageRunner.__call__`).
"""

from __future__ import annotations

from collections.abc import Callable

from ..pipeline import StageRunner
from .diff_capture import make_diff_capture_runner
from .validator import make_validator_runner

# runner_id -> factory taking a RuntimeContext-shaped dict of dependencies and
# returning a StageRunner.
#
# The mapping is intentionally explicit (no plugin discovery): the orchestrator
# imports this dict at startup and wires each factory into the stage
# dispatcher. Adding a new non-LLM stage is a two-line change here plus the
# factory module — we don't auto-import to keep import order deterministic.
BUILTIN_RUNNERS: dict[str, Callable[..., StageRunner]] = {
    "builtin:validator": make_validator_runner,
    # Lightweight stage between `implementer` and `validator` that captures
    # the sandbox's working-tree diff as structured output. See
    # core/runners/diff_capture.py for the full rationale.
    "builtin:diff_capture": make_diff_capture_runner,
}

__all__ = [
    "BUILTIN_RUNNERS",
    "make_validator_runner",
    "make_diff_capture_runner",
]
