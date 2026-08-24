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


BUILTIN_WORKFLOWS: dict[str, dict[str, Any]] = {
    "ci_babysitter": _CI_BABYSITTER,
}

__all__ = ["BUILTIN_WORKFLOWS"]
