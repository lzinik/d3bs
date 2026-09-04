"""Built-in workflow documents.

Dict-shaped equivalents of workflow YAML files (the same convention as
``BUILTIN_PIPELINES``): keys use the YAML aliases (``with`` / ``from`` /
``if``), and ``load_workflow(name, override_yaml=...)`` overlays user
YAML on top with top-level-key replacement.

Authoring notes that apply to every builtin:

- Edge conditions are written defensively with ``| default('')`` around
  node outputs: a node that *failed* has empty outputs, and a watcher
  must treat that as "try again later", never as a run-killing
  StrictUndefined error.
- Every doc declares explicit ``limits`` — the engine enforces them.
"""

from __future__ import annotations

from typing import Any

_CI_BABYSITTER: dict[str, Any] = {
    "workflow": "ci_babysitter",
    "description": (
        "Watch an MR/PR until it merges or closes: poll CI on a timer, wake "
        "the LLM at most once to diagnose a red pipeline, post the diagnosis "
        "as a comment. Deterministic spine — runs without any AI key while "
        "CI stays green."
    ),
    "trigger": {
        "type": "manual",
        "inputs": {
            "repo_host": "!required",
            "repo_path": "!required",
            "mr_id": "!required",
        },
    },
    "start": "check",
    "nodes": [
        {
            "id": "check",
            "type": "action",
            "action": "repo.check_mr",
            "edge_mode": "first",
            "with": {
                "repo_host": "$trigger.repo_host",
                "repo_path": "$trigger.repo_path",
                "mr_id": "$trigger.mr_id",
            },
            "outputs": ["mr_state", "ci_status", "has_conflicts", "approved", "behind_count"],
            # Absorb transient provider errors: 3 attempts, 30s apart. A
            # check that still fails routes to `nap` (unconditional last
            # edge) — a two-week watch survives an API outage.
            "retry": {"max": 2, "backoff_seconds": 30},
        },
        {
            "id": "diagnose",
            "type": "agent",
            "agent": "ci_failure_analyst",
            "edge_mode": "first",
            "inputs": {
                "repo_path": "$trigger.repo_path",
                "mr_id": "$trigger.mr_id",
                "check": "$nodes.check.outputs",
            },
            # The ci_failure_analyst recorder (CIDiagnosisArgs) requires
            # `summary`; `report` consumes it below. Declarations are
            # informational (outputs flow regardless) but editors scaffold
            # from them — keep them honest.
            "outputs": ["summary"],
        },
        {
            "id": "report",
            "type": "action",
            "action": "repo.post_mr_comment",
            "with": {
                "repo_host": "$trigger.repo_host",
                "repo_path": "$trigger.repo_path",
                "mr_id": "$trigger.mr_id",
                "body": "$nodes.diagnose.outputs.summary",
            },
        },
        {"id": "nap", "type": "timer", "duration": "5m"},
    ],
    "edges": [
        # merged/closed ends the watch. `default('')` keeps this total when
        # the check failed (empty outputs).
        {
            "from": "check",
            "to": "done",
            "if": "$nodes.check.outputs.mr_state | default('') in ['merged', 'closed']",
        },
        # LLM wakes at most once per run: `diagnose.status == 'pending'`
        # is false forever after its first (ok OR failed) attempt.
        {
            "from": "check",
            "to": "diagnose",
            "if": (
                "$nodes.check.outputs.ci_status | default('') == 'failed' "
                "and $nodes.diagnose.status == 'pending'"
            ),
        },
        # Everything else — green, in-progress, operator states, and a
        # failed check — naps and looks again.
        {"from": "check", "to": "nap"},
        {"from": "diagnose", "to": "report", "if": "$nodes.diagnose.status == 'ok'"},
        # A failed diagnosis (no key, model error) never blocks the watch.
        {"from": "diagnose", "to": "nap"},
        {"from": "report", "to": "nap"},
        {"from": "nap", "to": "check"},
    ],
    # ~14 days of 5-minute check+nap pairs is ~4000 executions; 2000 gives
    # the watch a week+ of headroom while still bounding a runaway cycle.
    "limits": {"max_node_executions": 2000, "max_duration": "14d", "max_llm_calls": 20},
}


_TICKET_TO_MR: dict[str, Any] = {
    "workflow": "ticket_to_mr",
    "description": (
        "The legacy solve_ticket pipeline as a graph: fetch ticket, set up a "
        "workspace, read/contextualize/implement, capture the diff, validate "
        "with a REAL feedback edge back to the implementer (max 2 re-entries), "
        "author and open the MR, link the ticket. Every failure routes to a "
        "needs-human escalation instead of dying silently."
    ),
    "trigger": {
        "type": "manual",
        "inputs": {
            "ticket_id": "!required",
            "repo_host": "!required",
            "repo_path": "!required",
            "default_branch": "main",
            "skip_tests": False,
            "use_cache": True,
            "refresh_cache": False,
        },
    },
    "start": "fetch_ticket",
    "nodes": [
        {"id": "fetch_ticket", "type": "action", "action": "jira.fetch_ticket",
         "edge_mode": "first",
         "with": {"ticket_id": "$trigger.ticket_id"},
         "outputs": ["ticket"]},
        {"id": "setup", "type": "action", "action": "workspace.setup",
         "edge_mode": "first",
         "with": {
             "repo_host": "$trigger.repo_host",
             "repo_path": "$trigger.repo_path",
             "default_branch": "$trigger.default_branch",
             "use_cache": "$trigger.use_cache",
             "refresh_cache": "$trigger.refresh_cache",
         },
         "outputs": ["workspace"]},
        # Agent-node `inputs` replicate the legacy pipeline stage inputs
        # exactly — the runner re-renders each prompt from these alone.
        {"id": "ticket_reader", "type": "agent", "agent": "ticket_reader",
         "edge_mode": "first",
         "inputs": {"ticket": "$nodes.fetch_ticket.outputs.ticket"},
         "outputs": ["summary", "acceptance_criteria", "entities",
                     "requires_human", "requires_human_reason"],
         "retry": {"max": 2}},
        {"id": "context_gatherer", "type": "agent", "agent": "context_gatherer",
         "edge_mode": "first", "needs_workspace": True,
         "inputs": {
             "ticket_summary": "$nodes.ticket_reader.outputs",
             "workspace": "$nodes.setup.outputs.workspace",
         },
         "outputs": ["task_type", "relevant_files", "proposed_approach",
                     "requires_human", "requires_human_reason"],
         "retry": {"max": 1}},
        {"id": "implementer", "type": "agent", "agent": "implementer",
         "edge_mode": "first", "needs_workspace": True,
         "inputs": {
             "ticket": "$nodes.fetch_ticket.outputs.ticket",
             "context": "$nodes.context_gatherer.outputs",
             # acceptance_criteria live on ticket_reader's outputs, not the
             # context — the legacy template read the wrong var (latent bug
             # caught by the parity harness) and is now tolerant + sourced
             # from here.
             "acceptance_criteria": "$nodes.ticket_reader.outputs.acceptance_criteria",
             "workspace": "$nodes.setup.outputs.workspace",
             "skip_tests": "$trigger.skip_tests",
             # {} on the first pass; the validator's failure report on
             # feedback re-entry — the legacy retry.feedback_to contract.
             "feedback": "$nodes.validator.outputs",
         }},
        {"id": "diff_capture", "type": "agent", "runner": "builtin:diff_capture",
         "edge_mode": "first", "needs_workspace": True,
         "inputs": {"workspace": "$nodes.setup.outputs.workspace"},
         "outputs": ["diff", "files_changed"]},
        {"id": "validator", "type": "agent", "runner": "builtin:validator",
         "edge_mode": "first", "needs_workspace": True,
         "inputs": {
             "diff": "$nodes.diff_capture.outputs.diff",
             "workspace": "$nodes.setup.outputs.workspace",
         },
         "outputs": ["lint_report", "security_report", "test_report", "passed"]},
        {"id": "mr_author", "type": "agent", "agent": "mr_author",
         "edge_mode": "first",
         "inputs": {
             "ticket": "$nodes.fetch_ticket.outputs.ticket",
             "diff": "$nodes.diff_capture.outputs.diff",
             "validation": "$nodes.validator.outputs",
             "context": "$nodes.context_gatherer.outputs",
             "skip_tests": "$trigger.skip_tests",
         },
         "outputs": ["title", "body", "branch_name", "commit_message",
                     "labels", "draft", "follow_up_comment"],
         "retry": {"max": 2}},
        {"id": "create_branch", "type": "action", "action": "git.create_branch",
         "edge_mode": "first",
         "with": {"branch": "$nodes.mr_author.outputs.branch_name"}},
        {"id": "commit", "type": "action", "action": "git.commit_all",
         "edge_mode": "first",
         # `run_id` is NOT passed here: `git_commit_all` derives it from
         # `ctx.run_id` internally and explicitly rejects it as a caller
         # argument (C1: an unquoted, args-controlled run_id was a host
         # shell-injection vector via the export sidecar). This doc used
         # to pass it before that fix landed; found live-broken (every
         # `ticket_to_mr` run failed at the commit node with "run_id is
         # not an action argument") by the Phase 3.1 engine parity soak
         # test — see tests/soak/test_tier1_workflow_parity.py.
         "with": {"message": "$nodes.mr_author.outputs.commit_message"}},
        {"id": "push", "type": "action", "action": "gitlab.push_branch",
         "edge_mode": "first",
         "with": {"repo_host": "$trigger.repo_host",
                  "repo_path": "$trigger.repo_path",
                  "default_branch": "$trigger.default_branch",
                  "branch": "$nodes.mr_author.outputs.branch_name"}},
        {"id": "open_mr", "type": "action", "action": "gitlab.create_mr",
         "edge_mode": "first",
         "with": {"repo_host": "$trigger.repo_host",
                  "repo_path": "$trigger.repo_path",
                  "default_branch": "$trigger.default_branch",
                  "source_branch": "$nodes.mr_author.outputs.branch_name",
                  "target_branch": "$trigger.default_branch",
                  "title": "$nodes.mr_author.outputs.title",
                  "body": "$nodes.mr_author.outputs.body",
                  "draft": "$nodes.mr_author.outputs.draft",
                  "labels": "$nodes.mr_author.outputs.labels"},
         "outputs": ["mr_id", "mr_url"]},
        {"id": "comment_followup", "type": "action", "action": "gitlab.post_mr_comment",
         "with": {"repo_host": "$trigger.repo_host",
                  "repo_path": "$trigger.repo_path",
                  "mr_id": "$nodes.open_mr.outputs.mr_id",
                  "body": "$nodes.mr_author.outputs.follow_up_comment"}},
        {"id": "link_ticket", "type": "action", "action": "jira.link_mr",
         "with": {"ticket_id": "$trigger.ticket_id",
                  "mr_url": "$nodes.open_mr.outputs.mr_url",
                  "draft": "$nodes.mr_author.outputs.draft"}},
        {"id": "teardown", "type": "action", "action": "workspace.teardown",
         "with": {}},
        {"id": "needs_human", "type": "action", "action": "escalate.post_needs_human",
         "with": {"ticket_id": "$trigger.ticket_id",
                  "run_id": "$run.id",
                  "reason": "automated ticket_to_mr run could not complete; "
                            "see the workflow run log for the failing node"}},
    ],
    "edges": [
        {"from": "fetch_ticket", "to": "needs_human",
         "if": "$nodes.fetch_ticket.status != 'ok'"},
        {"from": "fetch_ticket", "to": "setup"},
        {"from": "setup", "to": "needs_human", "if": "$nodes.setup.status != 'ok'"},
        {"from": "setup", "to": "ticket_reader"},
        {"from": "ticket_reader", "to": "needs_human",
         "if": ("$nodes.ticket_reader.status != 'ok' or "
                "$nodes.ticket_reader.outputs.requires_human | default(false)")},
        {"from": "ticket_reader", "to": "context_gatherer"},
        {"from": "context_gatherer", "to": "needs_human",
         "if": ("$nodes.context_gatherer.status != 'ok' or "
                "$nodes.context_gatherer.outputs.requires_human | default(false)")},
        {"from": "context_gatherer", "to": "implementer"},
        {"from": "implementer", "to": "needs_human",
         "if": "$nodes.implementer.status != 'ok'"},
        {"from": "implementer", "to": "diff_capture"},
        {"from": "diff_capture", "to": "needs_human",
         "if": "$nodes.diff_capture.status != 'ok'"},
        # --skip-tests bypasses the validator, matching the legacy skip_if.
        {"from": "diff_capture", "to": "mr_author", "if": "$trigger.skip_tests"},
        {"from": "diff_capture", "to": "validator"},
        # THE feedback loop, finally a real edge (legacy retry.feedback_to
        # was schema-only). Bounded by max_fires, then falls through.
        {"from": "validator", "to": "implementer", "max_fires": 2,
         "if": "$nodes.validator.status == 'failed'"},
        {"from": "validator", "to": "needs_human",
         "if": "$nodes.validator.status != 'ok'"},
        {"from": "validator", "to": "mr_author"},
        {"from": "mr_author", "to": "needs_human",
         "if": "$nodes.mr_author.status != 'ok'"},
        {"from": "mr_author", "to": "create_branch"},
        {"from": "create_branch", "to": "needs_human",
         "if": "$nodes.create_branch.status != 'ok'"},
        {"from": "create_branch", "to": "commit"},
        {"from": "commit", "to": "needs_human", "if": "$nodes.commit.status != 'ok'"},
        {"from": "commit", "to": "push"},
        {"from": "push", "to": "needs_human", "if": "$nodes.push.status != 'ok'"},
        {"from": "push", "to": "open_mr"},
        {"from": "open_mr", "to": "needs_human", "if": "$nodes.open_mr.status != 'ok'"},
        {"from": "open_mr", "to": "comment_followup",
         "if": "$nodes.mr_author.outputs.follow_up_comment | default('')"},
        {"from": "open_mr", "to": "link_ticket"},
        {"from": "comment_followup", "to": "link_ticket"},
        {"from": "link_ticket", "to": "teardown"},
        {"from": "teardown", "to": "done"},
        # Engine finally-teardown destroys any live workspace on terminal.
        {"from": "needs_human", "to": "escalated"},
    ],
    "limits": {"max_node_executions": 40, "max_duration": "2h", "max_llm_calls": 25},
}


BUILTIN_WORKFLOWS: dict[str, dict[str, Any]] = {
    "ci_babysitter": _CI_BABYSITTER,
    "ticket_to_mr": _TICKET_TO_MR,
}

def list_templates() -> list[dict[str, str]]:
    """Curated starter workflows shipped as YAML resources — browsable
    in the web UI's New-workflow gallery. Each is a valid document
    using only registered actions and builtin agents (test-enforced)."""
    from importlib.resources import files

    import yaml as _yaml

    out: list[dict[str, str]] = []
    for entry in files("d3bs.workflows.templates").iterdir():
        if entry.name.endswith((".yaml", ".yml")):
            text = entry.read_text(encoding="utf-8")
            raw = _yaml.safe_load(text)
            out.append(
                {
                    "name": str(raw.get("workflow", entry.name)),
                    "description": str(raw.get("description", "")).strip(),
                    "yaml": text,
                }
            )
    out.sort(key=lambda t: t["name"])
    return out


__all__ = ["BUILTIN_WORKFLOWS", "list_templates"]
