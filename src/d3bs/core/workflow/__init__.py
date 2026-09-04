"""Durable graph workflow engine (Phase 1 of the platform pivot).

This package is the vendor-neutral core: it MUST NOT import
`claude_agent_sdk` (or `stage_runner` / `tool_server`, which do), and MUST
NOT import `core.pipeline` (the frozen legacy pipeline — Phase 3,
decision #2). Agent nodes execute through the injected `StageRunner`
callable type defined in `core.workflow.stage`; the Claude driver enters
only via `d3bs.workflow_runtime`. An AST-level test
(`tests/unit/test_workflow_import_clean.py`) enforces both invariants.

See `docs/platform-roadmap.md` §3-§4 for the semantics this implements.
"""

from .schema import (
    EdgeSpec,
    LimitsSpec,
    NodeRetry,
    NodeSpec,
    TriggerSpec,
    WorkflowDoc,
    WorkflowValidationError,
    load_workflow,
    load_workflow_doc,
    load_workflow_yaml,
    parse_duration,
)

__all__ = [
    "EdgeSpec",
    "LimitsSpec",
    "NodeRetry",
    "NodeSpec",
    "TriggerSpec",
    "WorkflowDoc",
    "WorkflowValidationError",
    "load_workflow",
    "load_workflow_doc",
    "load_workflow_yaml",
    "parse_duration",
]
