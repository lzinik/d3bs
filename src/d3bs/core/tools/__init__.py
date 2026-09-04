"""SDK MCP tools exposed to agents.

Each tool defined here:
  - Has a stable fully-qualified SDK name (`mcp__d3bs__<tool>`) used in
    agent `tools` whitelists so the mapping is one-to-one with what the SDK
    sees at runtime.
  - Declares a Pydantic schema for its arguments, so structured output from
    the LLM is validated at the tool boundary (not at the next stage).

The actual SDK MCP server (via `claude_agent_sdk.create_sdk_mcp_server`) is
assembled in `d3bs.core.tool_server` — Phase 1b slice 2. This module is
imported by `d3bs.agents.__init__` so agent whitelists can reference the
names without pulling the whole SDK server setup.
"""

from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from ..outbound_text import check_provider_text

# ----------------------------------------------------------------------------
#  SDK tool name constants
# ----------------------------------------------------------------------------

# Format: mcp__<server_name>__<tool_name>. `d3bs` is the MCP server name.
_PREFIX = "mcp__d3bs__"

TICKET_ANALYSIS_TOOL_NAME = _PREFIX + "record_ticket_analysis"
CONTEXT_TOOL_NAME = _PREFIX + "record_context"
MR_METADATA_TOOL_NAME = _PREFIX + "record_mr_metadata"
COMMENT_DECISION_TOOL_NAME = _PREFIX + "record_comment_decision"
ESCALATION_TOOL_NAME = _PREFIX + "record_escalation_decision"
RUN_TESTS_TOOL_NAME = _PREFIX + "run_tests"
CI_DIAGNOSIS_TOOL_NAME = _PREFIX + "record_ci_diagnosis"
BUILDER_PLAN_TOOL_NAME = _PREFIX + "record_workflow_plan"
BUILDER_GRAPH_TOOL_NAME = _PREFIX + "record_workflow_graph"
BUILDER_INSTRUCTIONS_TOOL_NAME = _PREFIX + "record_agent_instructions"


# ----------------------------------------------------------------------------
#  Tool argument schemas — what each tool accepts from the LLM
# ----------------------------------------------------------------------------


# H6: any field whose value is posted verbatim to a provider (GitLab/
# GitHub/Jira comment, MR body, escalation note) gets this validator.
# Unlike `sanitize_provider_text` (used at the deterministic action
# layer — see `d3bs.core.outbound_text`), this REJECTS rather than
# rewrites: the model sees the same validation-error retry loop it
# already gets from `branch_name`/`commit_message`, so a dangerous
# shape never silently becomes something the model didn't write.
def _reject_dangerous_provider_text(field_name: str, v: str) -> str:
    if v:
        reason = check_provider_text(v)
        if reason:
            raise ValueError(f"{field_name}: {reason}")
    return v


class TicketAnalysisArgs(BaseModel):
    """Arguments to `record_ticket_analysis`."""

    summary: str = Field(..., description="1-3 sentence essence of the ticket.")
    acceptance_criteria: list[str] = Field(
        default_factory=list,
        description="Concrete, testable criteria the MR must satisfy.",
    )
    entities: list[str] = Field(
        default_factory=list,
        description="Files/functions/classes/errors mentioned; used for grep.",
    )
    requires_human: bool = Field(
        default=False, description="True iff the ticket is not solvable autonomously."
    )
    requires_human_reason: str = Field(
        default="", description="Short explanation if requires_human is true."
    )


class ScopeItem(BaseModel):
    """One work item from the context gatherer's scope split."""

    task: str = Field(
        ..., description="Short description of the change (e.g. 'Add allowGuestOrders to GROUP_CFG_FIELDS in formsUtils.js')."
    )
    reason: str = Field(
        default="",
        description=(
            "For out-of-scope items: why the automated pipeline can't or "
            "shouldn't handle this (e.g. 'DB migration — requires production "
            "access', 'PHP backend not in sandbox image')."
        ),
    )
    suggested_owner: str = Field(
        default="",
        description=(
            "For out-of-scope items: who should pick this up "
            "(e.g. 'backend team', 'DBA', 'the ticket author')."
        ),
    )


TaskType = Literal["feat", "fix", "refactor", "chore"]


class ContextArgs(BaseModel):
    """Arguments to `record_context`."""

    task_type: TaskType = Field(
        default="chore",
        description=(
            "Conventional-commit category for this ticket, chosen from "
            "{feat, fix, refactor, chore}. `feat` = new user-visible "
            "capability; `fix` = bug fix / regression / defect; `refactor` "
            "= internal restructuring with no behaviour change; `chore` = "
            "tooling / config / docs / dep bumps / cleanup that isn't the "
            "other three. Picks drive the branch prefix and commit subject "
            "downstream — pick accurately; don't default to 'chore' unless "
            "it genuinely fits."
        ),
    )
    relevant_files: list[str] = Field(
        default_factory=list,
        description=(
            "Absolute paths inside the workspace, ordered by expected edit "
            "order / importance. Only files that will be touched or directly "
            "referenced — not everything that mentions the concept. The "
            "first entry should be the file with the most concentrated "
            "changes, but we don't require a single 'primary' — many "
            "projects legitimately spread a change across equal-weight files."
        ),
    )
    architectural_pattern: str = Field(
        default="",
        description=(
            "The existing pattern the change should follow, named + located. "
            "Point at a concrete reference implementation in THIS codebase. "
            "1-3 sentences."
        ),
    )
    enriched_description: str = Field(
        default="",
        description=(
            "An expanded version of the ticket description, rewritten with "
            "codebase-specific context: concrete file/function references, "
            "naming conventions, prerequisites, and gotchas discovered during "
            "exploration. 200-800 words."
        ),
    )
    repo_map_excerpt: str = Field(
        default="",
        description="Subsystem architecture summary, ≤2000 chars.",
    )
    proposed_approach: str = Field(
        default="",
        description="Concrete implementation plan with file + function references.",
    )
    # ---- Scope split — the new partial-completion mechanism ----------------
    in_scope: list[ScopeItem] = Field(
        default_factory=list,
        description=(
            "Tasks the automated pipeline CAN handle in this run. The "
            "implementer will work through these. If this list is empty and "
            "out_of_scope is non-empty, no code changes will be produced — "
            "the MR will be draft-only with a 'not covered' note."
        ),
    )
    out_of_scope: list[ScopeItem] = Field(
        default_factory=list,
        description=(
            "Tasks that need human / external work (DB migrations, prod "
            "access, cross-team coordination, missing info, non-sandbox "
            "runtimes like PHP/Composer when the image is Python). The MR "
            "body will surface these in a '## Not covered' section and the "
            "mr_author may post a follow-up comment about them."
        ),
    )
    # ---- Hard block — rarely used now --------------------------------------
    requires_human: bool = Field(
        default=False,
        description=(
            "Set true ONLY for total blocks: the ticket is unintelligible, "
            "references features that don't exist, or conflicts with the "
            "codebase in an unresolvable way. Do NOT use for 'part of the "
            "work is outside my visibility' — put those items in "
            "`out_of_scope` instead and set this to false."
        ),
    )
    requires_human_reason: str = Field(default="")

    @model_validator(mode="after")
    def _enforce_scope_discipline(self) -> ContextArgs:
        # 1. Calling record_context with essentially empty fields is a cop-out.
        #    If the agent hasn't figured anything out, it shouldn't call the
        #    tool at all — keep exploring.
        empty_call = (
            not self.relevant_files
            and not self.proposed_approach.strip()
            and not self.enriched_description.strip()
            and not self.in_scope
            and not self.out_of_scope
            and not self.requires_human
        )
        if empty_call:
            raise ValueError(
                "record_context was called with all fields empty. Do NOT "
                "call this tool until you have actually explored the "
                "codebase. Use Read/Grep/Glob first; return with real "
                "findings. If the ticket is genuinely unintelligible, set "
                "`requires_human=true` with a `requires_human_reason`."
            )
        # 2. Concrete plan without a scope split is the other cop-out.
        if self.proposed_approach.strip() and not (self.in_scope or self.out_of_scope):
            raise ValueError(
                "You produced a non-empty `proposed_approach` but left both "
                "`in_scope` and `out_of_scope` empty. Split the work: put "
                "implementable steps in `in_scope` and anything the pipeline "
                "can't do (DB, PHP backend, etc.) in `out_of_scope`."
            )
        # 3. requires_human=true with non-empty in_scope is inconsistent.
        if self.requires_human and self.in_scope:
            raise ValueError(
                "`requires_human=true` means the WHOLE ticket is inexecutable, "
                "so `in_scope` must be empty. If there's any work you can do, "
                "set `requires_human=false` and put it in `in_scope`."
            )
        # 4. A real plan deserves a real spec.
        if self.proposed_approach.strip() and len(self.enriched_description) < 200:
            raise ValueError(
                "`enriched_description` must be 200+ chars whenever you've "
                "produced a `proposed_approach`. This is the technical spec "
                "the implementer relies on — don't skip it."
            )
        return self


# Branch-name discipline. Enforced by MRMetadataArgs:
#   - Must start with `d3bs/` (session-reconciliation convention).
#   - Lower-case letters, digits, dash, dot, underscore, slash only.
#   - ≤ 80 chars total (git is happy well beyond but GitLab truncates in UI
#     around 90; 80 leaves slack for any prefix/suffix).
_BRANCH_NAME_RE = re.compile(r"^d3bs/[a-z0-9][a-z0-9./_-]{0,79}$")

# Conventional-commit subject line — we accept the subset the project actually
# uses; the exhaustive spec lists more types but adding them later is cheap.
#   <type>(<scope>)?: <description>
# Max 72 chars total (kernel / git stdlib convention — anything above wraps
# poorly in `git log --oneline`).
_COMMIT_SUBJECT_RE = re.compile(
    r"^(?P<type>feat|fix|refactor|chore|docs|test|perf|style|ci|build)"
    r"(?:\([a-z0-9][a-z0-9._/-]*\))?!?:\s.{1,60}$"
)


class MRMetadataArgs(BaseModel):
    """Arguments to `record_mr_metadata`."""

    title: str = Field(..., max_length=140, description="MR title, imperative, ≤70 chars.")
    body: str = Field(..., description="Markdown MR description.")
    branch_name: str = Field(
        ...,
        description=(
            "Source branch name for the MR. MUST start with `d3bs/` and "
            "use only lowercase letters, digits, `.`, `_`, `-`, `/`. Suggested "
            "shape: `d3bs/<type>-<ticket-id-lower>-<kebab-slug>`. Example: "
            "`d3bs/feat-abc-928-move-setting-to-profile`. Keep ≤80 chars. "
            "The orchestrator creates this branch from the repo's default "
            "branch, commits your changes with `commit_message`, then pushes."
        ),
    )
    commit_message: str = Field(
        ...,
        max_length=72,
        description=(
            "Conventional-commit subject line for the single commit this MR "
            "produces. Format: `<type>(<scope>)?: <description>` where type ∈ "
            "{feat, fix, refactor, chore, docs, test, perf, style, ci, build}. "
            "MUST be ≤72 chars. MUST be short, consistent, and match the "
            "task_type picked by context_gatherer. Example: "
            "`feat(abc-928): move setting X from partner to profile level`."
        ),
    )
    labels: list[str] = Field(default_factory=lambda: ["d3bs"])
    draft: bool = Field(default=False)
    follow_up_comment: str = Field(
        default="",
        description=(
            "Optional comment posted on the MR immediately after creation. "
            "Use this for information that deserves more visibility than a "
            "section buried in the description — most commonly, to flag "
            "out-of-scope items that a human reviewer must pick up. The "
            "orchestrator posts it via the general MR comment endpoint (not "
            "a threaded review comment). Empty string = don't post."
        ),
    )

    @field_validator("branch_name")
    @classmethod
    def _valid_branch(cls, v: str) -> str:
        if not _BRANCH_NAME_RE.fullmatch(v):
            raise ValueError(
                "branch_name must start with 'd3bs/' and only contain "
                "lowercase letters, digits, and `._-/`. Suggested shape: "
                "'d3bs/<type>-<ticket-id-lower>-<kebab-slug>'. Got: "
                f"{v!r}."
            )
        return v

    @field_validator("commit_message")
    @classmethod
    def _valid_commit_subject(cls, v: str) -> str:
        # Reject multi-line messages here — this field is the SUBJECT only.
        # The orchestrator adds a `D3bs-Run-Id:` trailer as a separate -m.
        if "\n" in v:
            raise ValueError(
                "commit_message must be a single line (subject only). The "
                "orchestrator appends a D3bs-Run-Id trailer automatically."
            )
        if not _COMMIT_SUBJECT_RE.fullmatch(v):
            raise ValueError(
                "commit_message must follow Conventional Commits and be "
                "≤72 chars total: '<type>(<scope>)?: <description>' where "
                "type ∈ {feat, fix, refactor, chore, docs, test, perf, "
                "style, ci, build}. Example: 'feat(abc-928): move setting "
                f"X to profile level'. Got: {v!r}."
            )
        return v

    @field_validator("body")
    @classmethod
    def _safe_body(cls, v: str) -> str:
        return _reject_dangerous_provider_text("body", v)

    @field_validator("follow_up_comment")
    @classmethod
    def _safe_follow_up_comment(cls, v: str) -> str:
        return _reject_dangerous_provider_text("follow_up_comment", v)


CommentClassification = Literal[
    "code_change",
    "question",
    "disagreement_stylistic",
    "disagreement_safety",
]


class CommentDecisionArgs(BaseModel):
    """Arguments to `record_comment_decision`."""

    comment_id: str
    classification: CommentClassification
    reply_body: str = Field(default="", description="Reply text (for question/disagreement).")
    code_change_summary: str = Field(
        default="", description="What the implementer should do (for code_change)."
    )

    @field_validator("reply_body")
    @classmethod
    def _safe_reply_body(cls, v: str) -> str:
        return _reject_dangerous_provider_text("reply_body", v)


EscalationSeverity = Literal["low", "medium", "high"]


class EscalationArgs(BaseModel):
    """Arguments to `record_escalation_decision`."""

    reason: str = Field(..., description="Short explanation for the human.")
    severity: EscalationSeverity = Field(default="medium")

    @field_validator("reason")
    @classmethod
    def _safe_reason(cls, v: str) -> str:
        return _reject_dangerous_provider_text("reason", v)


class CIDiagnosisArgs(BaseModel):
    """Structured output of the `ci_failure_analyst` watcher agent.

    `summary` is what lands verbatim as the MR/PR comment — it must stand
    alone (a reviewer sees only this). The other fields are structured
    context for the workflow run record.
    """

    summary: str = Field(min_length=30, description="Human-facing diagnosis comment")
    likely_cause: str = ""
    suggested_commands: list[str] = Field(default_factory=list)
    confidence: Literal["low", "medium", "high"] = "medium"

    @field_validator("summary")
    @classmethod
    def _safe_summary(cls, v: str) -> str:
        return _reject_dangerous_provider_text("summary", v)


#: M9 hard ceiling: `execute_run_tests` (toolcore.py) additionally clamps
#: to this in case the field bound below is ever bypassed (e.g. a caller
#: constructing `RunTestsArgs` directly rather than through
#: `validate_tool_args`).
RUN_TESTS_TIMEOUT_CAP_SECONDS = 1800.0


class RunTestsArgs(BaseModel):
    """Arguments to `run_tests`."""

    command: str = Field(
        default="",
        description=(
            "Optional override shell command. Empty = use project default "
            "(auto-detected: pytest, npm test, cargo test, etc.)."
        ),
    )
    timeout_seconds: float = Field(
        default=300.0, gt=0, le=RUN_TESTS_TIMEOUT_CAP_SECONDS,
        description=f"Exec timeout, up to {RUN_TESTS_TIMEOUT_CAP_SECONDS:.0f}s.",
    )


# ----------------------------------------------------------------------------
#  AI-builder recorders (plan / graph IR / instructions)
# ----------------------------------------------------------------------------

_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


class PlanStep(BaseModel):
    """One step of a workflow plan (shown to the user for approval)."""

    description: str = Field(..., min_length=1)
    kind: Literal["agent", "action", "timer"]
    #: Suggested agent name (agent steps) — must come from the catalog.
    agent: str = ""
    #: Suggested action name (action steps) — must come from the catalog.
    action: str = ""


class WorkflowPlanArgs(BaseModel):
    """Arguments to `record_workflow_plan`."""

    summary: str = Field(..., min_length=1)
    trigger_type: Literal["manual", "webhook"] = "manual"
    trigger_provider: str = ""
    steps: list[PlanStep] = Field(..., min_length=1)
    assumptions: list[str] = Field(default_factory=list)
    clarifying_questions: list[str] = Field(default_factory=list)


class IRNode(BaseModel):
    """Flat, LLM-facing node — compiled server-side into a NodeSpec.

    `params` routes to `inputs` (agent) or `with` (action) by kind; the
    compiler drops fields banned for the kind rather than erroring, and
    the real schema validates the result.
    """

    id: str = Field(..., min_length=1)
    kind: Literal["agent", "action", "timer", "human"]
    agent: str = ""
    #: agent kind only — override the named agent's model for this node.
    model: str = ""
    action: str = ""
    duration: str = ""
    #: human kind only (PR 5.1): text shown to the approver, the
    #: decisions offered (empty -> compiler defaults to approve/reject),
    #: and an optional duration after which the run auto-decides
    #: "timeout" — same shape as `duration` above, different field so a
    #: human node's timeout is never confused with a timer's.
    prompt: str = ""
    choices: list[str] = Field(default_factory=list)
    timeout: str = ""
    params: dict[str, str] = Field(default_factory=dict)
    retry_max: int | None = Field(default=None, ge=0)
    retry_backoff_seconds: float | None = Field(default=None, ge=0)
    timeout_seconds: float | None = Field(default=None, gt=0)
    edge_mode: Literal["", "all", "first"] = ""
    outputs: list[str] = Field(default_factory=list)


class IREdge(BaseModel):
    """Flat edge; `to` may be a node id or done/failed/escalated."""

    from_: str = Field(..., alias="from", min_length=1)
    to: str = Field(..., min_length=1)
    if_: str = Field(default="", alias="if")
    max_fires: int | None = Field(default=None, ge=1)

    model_config = {"populate_by_name": True}


class WorkflowGraphArgs(BaseModel):
    """Arguments to `record_workflow_graph` — the whole graph IR."""

    name: str = Field(..., min_length=1)
    description: str = ""
    trigger_type: Literal["manual", "webhook", "schedule"] = "manual"
    trigger_provider: str = ""
    trigger_events: list[str] = Field(default_factory=list)
    #: input name -> "!required" or a default value.
    trigger_inputs: dict[str, str] = Field(default_factory=dict)
    #: webhook payload extraction: input name -> "$payload.<path>".
    trigger_map: dict[str, str] = Field(default_factory=dict)
    #: schedule trigger only — a standard 5-field cron expression.
    trigger_cron: str = ""
    #: schedule trigger only — an IANA zone name; empty = "UTC".
    trigger_timezone: str = ""
    nodes: list[IRNode] = Field(..., min_length=1)
    edges: list[IREdge] = Field(..., min_length=1)
    #: optional; the compiler fills safe defaults when omitted.
    limits: dict[str, float | int | str] = Field(default_factory=dict)

    @field_validator("name")
    @classmethod
    def _slug(cls, v: str) -> str:
        if not _IDENT_RE.match(v):
            raise ValueError(
                "workflow name must match ^[a-z][a-z0-9_]{0,63}$ "
                "(lowercase slug, e.g. 'ci_watchdog')"
            )
        return v


class AgentInstructionsArgs(BaseModel):
    """Arguments to `record_agent_instructions`."""

    instructions: str = Field(..., min_length=1)
    suggested_tools: list[str] = Field(default_factory=list)
    suggested_description: str = ""


__all__ = [
    "TICKET_ANALYSIS_TOOL_NAME",
    "CONTEXT_TOOL_NAME",
    "MR_METADATA_TOOL_NAME",
    "COMMENT_DECISION_TOOL_NAME",
    "ESCALATION_TOOL_NAME",
    "RUN_TESTS_TOOL_NAME",
    "CI_DIAGNOSIS_TOOL_NAME",
    "BUILDER_PLAN_TOOL_NAME",
    "BUILDER_GRAPH_TOOL_NAME",
    "BUILDER_INSTRUCTIONS_TOOL_NAME",
    "TicketAnalysisArgs",
    "ContextArgs",
    "MRMetadataArgs",
    "CommentDecisionArgs",
    "EscalationArgs",
    "RunTestsArgs",
    "WorkflowPlanArgs",
    "WorkflowGraphArgs",
    "AgentInstructionsArgs",
    "PlanStep",
    "IRNode",
    "IREdge",
    "CommentClassification",
    "EscalationSeverity",
]
