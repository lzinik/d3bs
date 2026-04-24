"""Built-in pipeline defaults.

Like `d3bs.agents`, each pipeline here is a sensible default so the
system runs with zero YAML. `load_pipeline(name, override_yaml=...)` applies
any user YAML on top.

Pipelines are defined as dict literals so the schema is symmetric with
pipeline YAML files and the overlay semantics are trivial.
"""

from __future__ import annotations

from typing import Any

# ----------------------------------------------------------------------------
#  solve_ticket — the primary pipeline: ticket -> MR
# ----------------------------------------------------------------------------

_SOLVE_TICKET: dict[str, Any] = {
    "name": "solve_ticket",
    "description": (
        "Read a ticket, gather repo context, implement the fix in a Docker "
        "sandbox, and open a merge request."
    ),
    "stages": [
        {
            "id": "ticket_reader",
            "agent": "ticket_reader",
            "inputs": {"ticket": "$event.ticket"},
            "outputs": [
                "summary",
                "acceptance_criteria",
                "entities",
                "requires_human",
                "requires_human_reason",
            ],
            "retry": {"max": 2, "backoff": "exponential", "on_failure": "escalate"},
        },
        {
            "id": "context_gatherer",
            "agent": "context_gatherer",
            "inputs": {
                "ticket_summary": "$stages.ticket_reader.outputs",
                "workspace": "$event.workspace",
            },
            "outputs": [
                # `task_type` drives downstream conventions (branch prefix,
                # commit subject `<type>(scope): ...`). See TaskType in
                # core/tools/__init__.py for allowed values.
                "task_type",
                "relevant_files",
                "architectural_pattern",
                "enriched_description",
                "repo_map_excerpt",
                "proposed_approach",
                "in_scope",
                "out_of_scope",
                "requires_human",
                "requires_human_reason",
            ],
            "skip_if": "stages.ticket_reader.outputs.requires_human",
            "needs_sandbox": True,
            "retry": {"max": 1, "on_failure": "escalate"},
        },
        {
            "id": "implementer",
            "agent": "implementer",
            "inputs": {
                "ticket": "$event.ticket",
                "context": "$stages.context_gatherer.outputs",
                "workspace": "$event.workspace",
                # `skip_tests` is threaded through so the implementer's prompt
                # can branch: when true (set via `d3bs solve --skip-tests`),
                # it tells the agent NOT to call `run_tests` at all — useful
                # when the sandbox image lacks the project's runtime (e.g.
                # Python sandbox + Node/PHP repo).
                "skip_tests": "$event.skip_tests",
            },
            "outputs": ["diff", "passed"],
            # `skip_if` is evaluated by Jinja2 `SandboxedEnvironment` with
            # StrictUndefined — so ``stages.context_gatherer.outputs.requires_human``
            # would RAISE if context_gatherer was itself skipped (its outputs
            # dict is empty). We wrap in `|default({})` + `.get(..., false)`
            # so a skipped upstream stage is treated as "not blocked by
            # requires_human" — the actual gate is ticket_reader's flag.
            "skip_if": (
                "stages.ticket_reader.outputs.requires_human or "
                "(stages.context_gatherer.outputs|default({})).get('requires_human', false)"
            ),
            "needs_sandbox": True,
            "retry": {"max": 0, "on_failure": "escalate"},  # implementer has its own inner retry via run_tests
        },
        {
            # `diff_capture` is a trivial non-LLM stage that runs `git diff`
            # in the sandbox and publishes the unified diff as its structured
            # output. Exists because (a) the implementer is native-tool driven
            # and doesn't call a `record_*` recorder to emit structured
            # output, so `$stages.implementer.outputs.diff` would never
            # resolve; (b) the validator and mr_author both need the diff as
            # input. Running it as a dedicated stage keeps the capture
            # deterministic and testable without coupling it to the LLM.
            "id": "diff_capture",
            "runner": "builtin:diff_capture",
            "inputs": {"workspace": "$event.workspace"},
            "outputs": ["diff", "files_changed"],
            "skip_if": "not stages.implementer.outputs and stages.implementer.status != 'ok'",
            "needs_sandbox": True,
            "retry": {"max": 0, "on_failure": "escalate"},
        },
        {
            # Validator runs lint + security scan + full tests post-implementer.
            # Structured feedback loops back to the implementer on failure.
            "id": "validator",
            "runner": "builtin:validator",
            "inputs": {
                "diff": "$stages.diff_capture.outputs.diff",
                "workspace": "$event.workspace",
            },
            "outputs": ["lint_report", "security_report", "test_report", "passed"],
            # Skip the validator when (a) diff_capture was skipped/failed
            # (nothing to validate), or (b) the caller explicitly asked to
            # skip tests (--skip-tests). In case (b) the MR will be opened as
            # a draft with a `needs-human` label so a reviewer runs tests.
            "skip_if": "event.skip_tests or not stages.diff_capture.outputs",
            "needs_sandbox": True,
            "retry": {"max": 2, "on_failure": "escalate", "feedback_to": "implementer"},
        },
        {
            "id": "mr_author",
            "agent": "mr_author",
            "inputs": {
                "ticket": "$event.ticket",
                # Sourced from `diff_capture`, not the implementer — see the
                # stage comment above for why.
                "diff": "$stages.diff_capture.outputs.diff",
                "validation": "$stages.validator.outputs",
                "context": "$stages.context_gatherer.outputs",
                # Same flag forwarded to the mr_author so its template can
                # force `draft=true` + add a "Testing" note to the body.
                "skip_tests": "$event.skip_tests",
            },
            # New outputs `branch_name` and `commit_message` are what the
            # orchestrator uses to create the branch + commit after the
            # pipeline succeeds. Both are regex-validated in MRMetadataArgs.
            "outputs": [
                "title",
                "body",
                "branch_name",
                "commit_message",
                "labels",
                "draft",
                "follow_up_comment",
            ],
            # Skip mr_author when an upstream stage flagged a total block
            # (requires_human=true). Without this, resolving
            # ``$stages.diff_capture.outputs.diff`` would raise PipelineError
            # because diff_capture was itself skipped. The orchestrator then
            # routes through `_post_needs_human` instead of crashing.
            # Symmetric to implementer.skip_if above.
            "skip_if": (
                "stages.ticket_reader.outputs.requires_human or "
                "(stages.context_gatherer.outputs|default({})).get('requires_human', false)"
            ),
            "retry": {"max": 2, "on_failure": "escalate"},
        },
    ],
    "on_failure": {
        "action": "post_needs_human_comment",
        "target": "$event.ticket",
    },
}


# ---------------------------------------------------------------------------
#  Mini-pipelines — named presets for single-purpose runs
# ---------------------------------------------------------------------------

_ANALYZE: dict[str, Any] = {
    "name": "analyze",
    "description": "Read a ticket and produce structured analysis (1 stage).",
    "stages": [
        {
            "id": "ticket_reader",
            "agent": "ticket_reader",
            "inputs": {"ticket": "$event.ticket"},
            "outputs": [
                "summary",
                "acceptance_criteria",
                "entities",
                "requires_human",
            ],
        },
    ],
}

_EXPLORE: dict[str, Any] = {
    "name": "explore",
    "description": (
        "Read a ticket + gather codebase context — find relevant files "
        "and propose an implementation approach (2 stages)."
    ),
    "stages": [
        {
            "id": "ticket_reader",
            "agent": "ticket_reader",
            "inputs": {"ticket": "$event.ticket"},
            "outputs": ["summary", "acceptance_criteria", "entities", "requires_human"],
        },
        {
            "id": "context_gatherer",
            "agent": "context_gatherer",
            "inputs": {
                "ticket_summary": "$stages.ticket_reader.outputs",
                "workspace": "$event.workspace",
            },
            "outputs": ["relevant_files", "repo_map_excerpt", "proposed_approach"],
            "skip_if": "stages.ticket_reader.outputs.requires_human",
            "needs_sandbox": True,
        },
    ],
}

_ENRICH_MR: dict[str, Any] = {
    "name": "enrich_mr",
    "description": "Generate MR title + body from an existing diff (1 stage).",
    "stages": [
        {
            "id": "mr_author",
            "agent": "mr_author",
            "inputs": {
                "ticket": "$event.ticket",
                "diff": "$event.diff",
                "validation": "$event.validation",
                "context": "$event.context",
            },
            "outputs": ["title", "body", "labels", "draft", "follow_up_comment"],
        },
    ],
}


_HANDLE_COMMENTS: dict[str, Any] = {
    "name": "handle_comments",
    "description": (
        "Process unresolved review comments on an MR: classify, apply "
        "code changes, post replies, and escalate safety concerns."
    ),
    "stages": [
        {
            "id": "comment_handler",
            "agent": "comment_handler",
            "inputs": {
                "mr": "$event.mr",
                "comments": "$event.comments",
                "workspace": "$event.workspace",
            },
            "outputs": ["decisions"],
            "needs_sandbox": True,
            "retry": {"max": 0, "on_failure": "escalate"},
        },
    ],
    "on_failure": {
        "action": "post_needs_human_comment",
        "target": "$event.mr",
    },
}


BUILTIN_PIPELINES: dict[str, dict[str, Any]] = {
    "solve_ticket": _SOLVE_TICKET,
    "analyze": _ANALYZE,
    "explore": _EXPLORE,
    "enrich_mr": _ENRICH_MR,
    "handle_comments": _HANDLE_COMMENTS,
}


__all__ = ["BUILTIN_PIPELINES"]
