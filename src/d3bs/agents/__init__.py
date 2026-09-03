"""Built-in agent defaults.

Each d3bs agent has a sensible default here so users can run the system
with ZERO YAML. YAML exists only as an OVERLAY when a user needs to tweak a
prompt, change a model, or swap tools.

Structure:
  - `BUILTIN_AGENTS` — a dict `name -> defaults_dict`. The defaults_dict has
    the same schema as an agent YAML file (so the overlay semantics are
    trivially symmetric).
  - Prompt bodies live as `.md` files under `src/d3bs/agents/prompts/`
    so they're easy to read / edit / diff. They're Jinja2 templates —
    rendered at agent-spec construction time with the per-stage parameters.

Tool names:
  - `Read`, `Write`, `Edit`, `Grep`, `Glob`, `Bash` — native SDK tools.
  - `mcp__d3bs__*` — SDK MCP tools defined in `d3bs.core.tools` and
    wired into the agent at runtime by the pipeline. The tool is referenced
    here by its final SDK-exposed name so the whitelist is one-to-one with
    what the SDK actually sees.
"""

from __future__ import annotations

from importlib.resources import files
from typing import Any

from ..core.tools import (
    CI_DIAGNOSIS_TOOL_NAME,
    COMMENT_DECISION_TOOL_NAME,
    CONTEXT_TOOL_NAME,
    ESCALATION_TOOL_NAME,
    MR_METADATA_TOOL_NAME,
    RUN_TESTS_TOOL_NAME,
    TICKET_ANALYSIS_TOOL_NAME,
)

# ----------------------------------------------------------------------------
#  Prompt loader (package resource)
# ----------------------------------------------------------------------------


def _prompt(name: str) -> str:
    """Return the bundled prompt markdown for `<name>.md`."""
    # M6: explicit UTF-8 so behaviour is identical on every platform
    # (some Windows locales default to cp1252).
    return (
        files("d3bs.agents.prompts")
        .joinpath(f"{name}.md")
        .read_text(encoding="utf-8")
    )


# ----------------------------------------------------------------------------
#  Agent defaults
# ----------------------------------------------------------------------------


# Each entry is the dict-shaped equivalent of an agent YAML file.
# The `load_agent()` function overlays any user YAML on top of this dict.
BUILTIN_AGENTS: dict[str, dict[str, Any]] = {
    # ------------------------------------------------------------ ci analyst
    # ci_failure_analyst — watcher-workflow diagnostician. Reads the
    # aggregate check payload (statuses only in v0 — no log access yet) and
    # writes a reviewer-facing diagnosis via one recorder. No file/shell
    # tools: it must work with zero workspace, because watcher workflows
    # park across restarts and never hold a sandbox.
    "ci_failure_analyst": {
        "name": "ci_failure_analyst",
        "description": "Diagnose a failing MR/PR pipeline and draft the comment.",
        "model": None,  # inherit project default
        "prompt": _prompt("ci_failure_analyst"),
        "tools": [CI_DIAGNOSIS_TOOL_NAME],
        "max_iterations": 8,
        "timeout_seconds": 180,
        "parameters": ["repo_path", "mr_id", "check"],
        "hooks": {},
    },
    # --------------------------------------------------------------- reader
    # ticket_reader — pure read-only analysis stage. No file access, no
    # shell access, no hooks required. Tool whitelist is a single recorder
    # so the SDK only ships that one tool schema (saves ~40 tokens per
    # stage). max_iterations=5 is generous for a one-shot "call
    # record_ticket_analysis exactly once" contract — 5 turns absorb any
    # retry-on-validation-error bounces from the LLM. timeout_seconds=120
    # is a conservative wall-clock ceiling; real runs finish in ~5-10 s.
    "ticket_reader": {
        "name": "ticket_reader",
        "description": "Read a ticket and produce a structured analysis.",
        "model": None,  # inherit project default
        "prompt": _prompt("ticket_reader"),
        "tools": [TICKET_ANALYSIS_TOOL_NAME],
        "max_iterations": 5,
        "timeout_seconds": 120,
        "parameters": ["ticket"],
        "hooks": {},
    },
    # --------------------------------------------------------------- context
    # context_gatherer — inspects the repo, NEVER writes code. Tool
    # whitelist is Read/Grep/Glob + record_context only (no Write/Edit/Bash
    # on purpose — this stage must not mutate the working tree, and we
    # prefer a hard whitelist over a soft "please don't" in the prompt).
    # max_iterations=60 is a high ceiling so the agent can do proper
    # breadth → depth → scope-split passes on monorepos (~30 grep calls +
    # ~20 read calls + the final record_context comfortably fits).
    # timeout_seconds=480 (8 minutes) is the wall-clock bound. Hooks:
    # guard_file_tools + scrub_secrets — file-read targets might include
    # .env / fixtures that accidentally contain tokens.
    "context_gatherer": {
        "name": "context_gatherer",
        "description": (
            "Deeply explore the codebase, identify the canonical file for the "
            "change, and produce an enriched ticket description + plan."
        ),
        "model": None,
        "prompt": _prompt("context_gatherer"),
        "tools": ["Read", "Grep", "Glob", CONTEXT_TOOL_NAME],
        # Higher ceiling so the agent can do proper 3-pass exploration on
        # large repos (breadth → depth → wire-up). 60 turns comfortably
        # accommodates ~30 grep calls + ~20 read calls + record_context.
        "max_iterations": 60,
        "timeout_seconds": 480,
        "parameters": ["ticket_summary", "workspace"],
        "hooks": {
            "PreToolUse": [
                {
                    "match": "Read|Write|Edit|Glob|Grep",
                    "handler": "guard_file_tools_to_workspace",
                }
            ],
            "PostToolUse": [
                # H1: scrub provider tokens + well-known secret patterns from
                # tool output before they reach the LLM's next turn.
                {"match": ".*", "handler": "scrub_secrets"},
            ],
        },
    },
    # ----------------------------------------------------------- implementer
    # implementer — the only agent that mutates code. Full native toolset
    # (Read/Write/Edit/Grep/Glob/Bash) plus run_tests (executor) and
    # record_escalation_decision (for unrecoverable blocks; safety
    # concerns). No recorder tool — the implementer is native-tool
    # driven, so the subsequent `diff_capture` runner snapshots the diff
    # from the sandbox instead of asking the LLM to reproduce it.
    # max_iterations=50 covers the edit-test-fix inner loop the prompt
    # describes (up to 4 test attempts + surrounding reads + edits).
    # timeout_seconds=900 (15 min) is the largest of any stage — same
    # reason. Hooks include route_bash_to_sandbox (every Bash call is
    # rewritten into docker exec before the SDK runs it), plus
    # guard_file_tools_to_workspace and scrub_secrets.
    "implementer": {
        "name": "implementer",
        "description": "Modify code in the sandbox to satisfy the ticket.",
        "model": None,
        "prompt": _prompt("implementer"),
        "tools": [
            "Read",
            "Write",
            "Edit",
            "Grep",
            "Glob",
            "Bash",
            RUN_TESTS_TOOL_NAME,
            ESCALATION_TOOL_NAME,
        ],
        "max_iterations": 50,
        "timeout_seconds": 900,
        "parameters": ["ticket", "context", "workspace"],
        "hooks": {
            "PreToolUse": [
                {"match": "Bash", "handler": "route_bash_to_sandbox"},
                {
                    "match": "Read|Write|Edit|Glob|Grep",
                    "handler": "guard_file_tools_to_workspace",
                },
            ],
            "PostToolUse": [
                # H1: scrub secrets from Bash / Read / run_tests output — the
                # implementer reads source code, which may contain tokens in
                # .env / fixtures / config files.
                {"match": ".*", "handler": "scrub_secrets"},
            ],
        },
    },
    # ------------------------------------------------------------ mr_author
    # mr_author — final stage; turns the diff + validation report + scope
    # split into MR metadata. Tool whitelist is the single record_mr_metadata
    # recorder (see MRMetadataArgs for the regex-validated branch_name +
    # commit_message fields this agent now owns after the 2026-04 refactor).
    # No file / shell tools: the upstream diff_capture stage already
    # snapshotted the diff, so re-reading the repo would be wasted effort.
    # max_iterations=3 is deliberately tight — one successful recorder
    # call is the full job, the extra turns are slack for
    # validation-error retries (e.g. branch_name regex bounces).
    # timeout_seconds=120 (2 min) — the agent's input context (diff +
    # scope split) is bounded, so this is plenty.
    "mr_author": {
        "name": "mr_author",
        "description": (
            "Write MR title/body from the diff. Surfaces the scope split "
            "(in-scope vs out-of-scope from context_gatherer) and produces "
            "an optional follow-up comment for out-of-scope items."
        ),
        "model": None,
        "prompt": _prompt("mr_author"),
        "tools": [MR_METADATA_TOOL_NAME],
        "max_iterations": 3,
        "timeout_seconds": 120,
        # Now also receives `context` so it knows what was in_scope vs
        # out_of_scope and can annotate the MR appropriately.
        "parameters": ["ticket", "diff", "validation", "context"],
        "hooks": {},
    },
    # -------------------------------------------------------- comment_handler
    # comment_handler — not part of solve_ticket; runs in the separate
    # `handle_comments` pipeline triggered by `d3bs comments <mr>`.
    # Shape mirrors the implementer (full native toolset + run_tests)
    # because for code_change comments it actually edits files in-place.
    # Plus record_comment_decision (one per comment, accumulated into
    # outputs["decisions"]) and record_escalation_decision (for safety
    # disagreements). max_iterations=50 and timeout_seconds=900 match
    # the implementer for the same reason: multi-comment MRs need enough
    # budget for read + edit + run_tests per comment. Hooks also match
    # the implementer.
    "comment_handler": {
        "name": "comment_handler",
        "description": (
            "Process unresolved review comments on an MR: classify each, "
            "apply code changes if requested, or escalate on safety concerns."
        ),
        "model": None,
        "prompt": _prompt("comment_handler"),
        "tools": [
            "Read",
            "Write",
            "Edit",
            "Grep",
            "Glob",
            "Bash",
            RUN_TESTS_TOOL_NAME,
            COMMENT_DECISION_TOOL_NAME,
            ESCALATION_TOOL_NAME,
        ],
        "max_iterations": 50,
        "timeout_seconds": 900,
        # comment_roles: dict[comment_id, "member"|"non_member"|"unknown"],
        # resolved by the orchestrator via GitLabClient.member_role() from
        # the provider payload's author id (H6). Optional in the template
        # (defaults missing entries to "unknown") so this stays backward
        # compatible with any caller not yet passing it.
        "parameters": ["mr", "comments", "workspace", "comment_roles"],
        "hooks": {
            "PreToolUse": [
                {"match": "Bash", "handler": "route_bash_to_sandbox"},
                {
                    "match": "Read|Write|Edit|Glob|Grep",
                    "handler": "guard_file_tools_to_workspace",
                },
            ],
            "PostToolUse": [
                # Same scrubbing as implementer — the agent reads source
                # files + runs shell commands that could surface tokens.
                {"match": ".*", "handler": "scrub_secrets"},
            ],
        },
    },
}


# Tool names re-exported so the agent YAMLs (overlay) can reference them too.
__all__ = [
    "BUILTIN_AGENTS",
    "TICKET_ANALYSIS_TOOL_NAME",
    "CONTEXT_TOOL_NAME",
    "MR_METADATA_TOOL_NAME",
    "COMMENT_DECISION_TOOL_NAME",
    "ESCALATION_TOOL_NAME",
    "RUN_TESTS_TOOL_NAME",
]
