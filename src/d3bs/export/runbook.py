"""Render a WorkflowDoc as an operator runbook for a foreign harness.

In the d3bs engine, control flow is ENFORCED by code. In an exported
pack it is INSTRUCTED — the harness's model follows this document, and
the d3bs-runtime sidecar mediates every side effect, validation, and
checkpoint. The runbook therefore has to be precise about three things:
what tool to call at each node, how to consult state (`checkpoint_read`
is the `$nodes.*` / `$trigger.*` oracle), and exactly which routing rule
fires next.
"""

from __future__ import annotations

from typing import Any

from ..core.workflow.schema import EdgeSpec, NodeSpec, WorkflowDoc
from .conditions_text import describe_condition

#: doc action name -> curated runtime tool name. Anything else is not
#: reachable from export mode — the sidecar's `run_action` escape hatch
#: (which forwarded raw model args straight to the action registry) was
#: removed as a host shell-injection vector (C1); _action_node below
#: tells the harness plainly instead of routing through it.
CURATED_TOOLS: dict[str, str] = {
    "repo.check_mr": "repo_check_mr",
    "repo.post_mr_comment": "repo_post_mr_comment",
    "jira.fetch_ticket": "jira_fetch_ticket",
    "jira.post_comment": "jira_post_comment",
    "jira.link_mr": "jira_link_mr",
    "git.create_branch": "git_create_branch",
    "git.commit_all": "git_commit_all",
    "gitlab.push_branch": "gitlab_push_branch",
    "gitlab.create_mr": "gitlab_create_mr",
    "http.fetch": "http_fetch",
    "http.request": "http_request",
    "shell.run": "shell_run",
}

#: Actions whose runtime tool needs the harness working copy path.
WORKSPACE_TOOLS = frozenset(
    {"git.create_branch", "git.commit_all", "gitlab.push_branch", "shell.run"}
)

#: `mcp.call` deliberately has NO sidecar wrapper (unlike PR 5.3's other
#: three generic actions): an MCP sidecar calling other MCP servers on
#: behalf of a foreign harness — proxying a second hop of opaque,
#: operator-configured tool calls through export mode — is out of scope.
#: `_action_node` below gives it a specific explanation instead of the
#: generic "not available" text every other non-curated action gets.
_MCP_CALL_ACTION = "mcp.call"

FIDELITY_BANNER = (
    "> **How this pack works.** In d3bs's own engine this control flow is "
    "ENFORCED by code. In this exported pack it is INSTRUCTED — you, the "
    "operating model, follow it; the `d3bs` MCP sidecar (d3bs-runtime) "
    "mediates every side effect, validation, and checkpoint. Follow it "
    "exactly."
)


def _ref_text(value: Any) -> str:
    """Translate a `$ref` (or literal) into runbook English."""
    if not isinstance(value, str) or not value.startswith("$"):
        return repr(value)
    parts = value[1:].split(".")
    root = parts[0]
    if root == "trigger":
        return f"the run input `{'.'.join(parts[1:])}`"
    if root == "run":
        return f"the run's `{'.'.join(parts[1:])}` (from `checkpoint_read`)"
    if root == "nodes" and len(parts) >= 2:
        node = parts[1]
        rest = parts[2:]
        if rest and rest[0] == "outputs":
            field = ".".join(rest[1:])
            if field:
                return f"output `{field}` of node `{node}` (from `checkpoint_read`)"
            return f"all recorded outputs of node `{node}` (from `checkpoint_read`)"
        return f"`{'.'.join(rest)}` of node `{node}` (from `checkpoint_read`)"
    return f"`{value}`"


def _args_table(args: dict[str, Any]) -> list[str]:
    lines = ["  | arg | value |", "  |---|---|"]
    for key, value in args.items():
        lines.append(f"  | `{key}` | {_ref_text(value)} |")
    return lines


def _retry_line(node: NodeSpec) -> str | None:
    if node.retry.max <= 0:
        return None
    wait = (
        f", waiting {node.retry.backoff_seconds:g}s between attempts"
        if node.retry.backoff_seconds > 0
        else ""
    )
    return f"- On failure, retry up to {node.retry.max} more time(s){wait}."


def _action_node(node: NodeSpec) -> list[str]:
    assert node.action is not None
    lines: list[str] = []
    if node.action in CURATED_TOOLS:
        lines.append(f"Call the `{CURATED_TOOLS[node.action]}` tool with:")
        lines.extend(_args_table(node.with_))
        if node.action in WORKSPACE_TOOLS:
            lines.append(
                "  | `workspace` | the absolute path of your working copy |"
            )
        lines.append(
            f"Then record it: `checkpoint_node {{node_id: \"{node.id}\", "
            "status: \"ok\"|\"failed\", outputs: <the tool's result>}}`."
        )
        retry = _retry_line(node)
        if retry:
            lines.append(retry)
        return lines
    if node.action == _MCP_CALL_ACTION:
        lines.append(
            "**Not available in export mode.** `mcp.call` has no runtime "
            "tool in the d3bs-runtime sidecar — deliberately: it would mean "
            "the sidecar calling OTHER MCP servers on your behalf, a second "
            "hop of opaque, operator-configured tool calls proxied through "
            "export mode, which is out of scope here. Do not attempt this "
            "step. Record it as `checkpoint_node "
            f"{{node_id: \"{node.id}\", status: \"failed\", error: \"mcp.call "
            "is not available in export mode\"}}` and follow the failure "
            "routing below (or, if the routing does not cover this, stop "
            "and tell the user this step needs to be done manually)."
        )
        return lines
    lines.append(
        f"**Not available in export mode.** The `{node.action}` action has "
        "no runtime tool in the d3bs-runtime sidecar — only these are: "
        f"{', '.join(sorted(CURATED_TOOLS.values()))}. Do not attempt this "
        "step. Record it as `checkpoint_node "
        f"{{node_id: \"{node.id}\", status: \"failed\", error: \"{node.action} "
        "is not available in export mode\"}}` and follow the failure routing "
        "below (or, if the routing does not cover this, stop and tell the "
        "user this step needs to be done manually)."
    )
    return lines


def _agent_node(node: NodeSpec) -> list[str]:
    assert node.agent is not None
    lines = [
        f"Adopt the role defined in `agents/{node.agent}.md`. Its inputs:",
    ]
    lines.extend(_args_table(node.inputs))
    lines.append(
        "Compose the structured output the card specifies, call "
        "`validate_output` with it and **repeat until it answers Valid**, then "
        f"`checkpoint_node {{node_id: \"{node.id}\", status: \"ok\", "
        "outputs: <the validated args>}}`."
    )
    retry = _retry_line(node)
    if retry:
        lines.append(retry)
    return lines


_RUNNER_PROCEDURES: dict[str, list[str]] = {
    "builtin:diff_capture": [
        "**Manual procedure** (this node has no runtime tool — fidelity note: "
        "in the engine this is deterministic code):",
        "1. In your working copy run `git diff HEAD` (plus "
        "`git ls-files --others --exclude-standard` for untracked files).",
        "2. `checkpoint_node` with status ok and outputs "
        "`{diff: <the unified diff>, files_changed: [<paths>]}`.",
    ],
    "builtin:validator": [
        "**Manual procedure** (no runtime tool — in the engine this is "
        "deterministic code; report HONESTLY):",
        "1. Run the project's test suite and linter in your working copy.",
        "2. `checkpoint_node` with outputs `{passed: <bool>, test_report: "
        "<tail of output>, lint_report: <tail>}` and status ok if they ran "
        "(passed=false is still status ok — routing reads `passed`), or "
        "status failed if you could not run them.",
    ],
}


def _runner_node(node: NodeSpec) -> list[str]:
    assert node.runner is not None
    procedure = _RUNNER_PROCEDURES.get(node.runner)
    if procedure is None:
        return [
            f"**Manual procedure**: this node uses the engine runner "
            f"`{node.runner}`, which has no export-mode equivalent. Perform "
            "the equivalent work in your working copy and `checkpoint_node` "
            "the outputs the routing rules below consume.",
        ]
    return list(procedure)


def _human_node(node: NodeSpec) -> list[str]:
    choices = node.choices or ["approve", "reject"]
    choices_text = ", ".join(f"`{c}`" for c in choices)
    prompt = node.prompt or "Approve or reject this step?"
    lines = [
        f"**STOP and ask the user:** {prompt}",
        f"Offer exactly these choices: {choices_text}.",
        "Wait for the user's actual decision — do not guess, assume, or "
        "proceed without it.",
        "Then record it: `checkpoint_node "
        f"{{node_id: \"{node.id}\", status: \"ok\", outputs: {{decision: "
        "<the chosen option>, comment: <any comment the user gave, or "
        "omit>}}`.",
    ]
    if node.timeout:
        lines.append(
            f"If the user does not respond within {node.timeout}, record "
            f"`checkpoint_node {{node_id: \"{node.id}\", status: \"ok\", "
            'outputs: {decision: "timeout"}}` instead — a chat harness is '
            "not a daemon: if you cannot genuinely wait that long, STOP and "
            "tell the user to re-run this pack later; state persists in "
            "`.d3bs-run.json`."
        )
    return lines


def _timer_node(node: NodeSpec) -> list[str]:
    return [
        f"**Wait {node.duration}.** A chat harness is not a daemon: if you "
        "cannot genuinely wait, STOP here and tell the user to re-run this "
        "pack later — state persists in `.d3bs-run.json`, and the run "
        "resumes exactly where it left off. Record the wait as "
        f"`checkpoint_node {{node_id: \"{node.id}\", status: \"ok\"}}` when "
        "it has elapsed.",
    ]


def _routing(doc: WorkflowDoc, node: NodeSpec) -> list[str]:
    edges: list[tuple[int, EdgeSpec]] = doc.edges_from(node.id)
    if not edges:
        return []
    lines = ["**Then route:**"]
    if node.edge_mode == "first":
        lines.append(
            "_Apply the FIRST matching rule below, in order — exactly one fires._"
        )
    else:
        lines.append(
            "_Every matching rule fires — perform them one at a time, in order._"
        )
    for _idx, edge in edges:
        cond = (
            f"If {describe_condition(edge.if_)}"
            if edge.if_ is not None
            else "Otherwise (no condition)"
        )
        cap = (
            f" _(at most {edge.max_fires}× per run; after that this rule is void)_"
            if edge.max_fires is not None
            else ""
        )
        if edge.to in ("done", "failed", "escalated"):
            lines.append(
                f"- {cond} → the run is **COMPLETE with status {edge.to}**: "
                f"record it via `checkpoint_node {{node_id: \"{node.id}\", "
                f"status: \"ok\", run_status: \"{edge.to}\"}}` and report to "
                f"the user.{cap}"
            )
        else:
            lines.append(f"- {cond} → go to node `{edge.to}`.{cap}")
    return lines


def build_runbook(doc: WorkflowDoc) -> str:
    parts: list[str] = [
        f"# Runbook — `{doc.workflow}` (exported d3bs workflow)",
        "",
        FIDELITY_BANNER,
        "",
        doc.description.strip(),
        "",
        "## Protocol",
        "",
        "1. Start every session with `checkpoint_init {workflow: "
        f"\"{doc.workflow}\", inputs: <the run inputs below>, limits: <the "
        "limits below>}`. If a previous session was interrupted, this "
        "RESUMES it — continue from the recorded state instead of starting "
        "over.",
        "2. **The sidecar knows the graph** (it was launched with "
        "`--workflow workflow.json`): `checkpoint_init` and every "
        "`checkpoint_node` answer with `next` (what just fired) and "
        "`eligible` (what you may record next) — do exactly those, do not "
        "re-derive routing yourself. An out-of-order record is REFUSED "
        "with an error naming the eligible node id(s) — when that "
        "happens, do not retry the node you just tried: call "
        "`checkpoint_node` again with `node_id` set to one of the named "
        "eligible id(s) instead. Call `checkpoint_next` any time you are "
        "unsure what to do next — it reports `{status, eligible, "
        "last_node, budget}` without recording anything, and is always "
        "safe to call (including right after a crash-resume).",
        "3. After every node, `checkpoint_node`. For any `nodes.*` or "
        "`trigger.*` value a rule references, consult `checkpoint_read`. A "
        "node missing from `nodes` has status `pending`.",
        "4. When `checkpoint_node`'s response reaches a terminal status "
        "(`done`/`failed`/`escalated` — it sets this automatically, you do "
        "not need to pass `run_status` for it), you are done: report to "
        "the user.",
        "5. When `checkpoint_node` refuses because the execution budget is "
        "exhausted, the ONLY accepted record is one with "
        "`run_status: \"escalated\"` — make exactly that call, then stop "
        "and report to the user.",
        "6. State lives in `.d3bs-run.json` next to this pack — run your "
        "harness from the pack directory.",
        "",
        "## Run inputs",
        "",
        "| input | required / default |",
        "|---|---|",
    ]
    for key, value in doc.trigger.inputs.items():
        shown = "**required**" if value == "!required" else f"default: `{value!r}`"
        parts.append(f"| `{key}` | {shown} |")
    parts += [
        "",
        "## Budgets (hard limits — stop when reached)",
        "",
        f"- At most **{doc.limits.max_node_executions} node executions** — "
        "`checkpoint_node`'s response warns you when exhausted: stop, mark "
        "the run escalated, and report.",
        f"- Wall clock: **{doc.limits.max_duration}** from the run's "
        "`created_at`.",
        f"- At most **{doc.limits.max_llm_calls} agent-node executions** — "
        "use each node's `executions` counter in `checkpoint_read` as the "
        "odometer.",
        "",
        "## Procedure",
        "",
        f"Start at node `{doc.start}`.",
        "",
    ]
    ordered = [doc.node(doc.start)] if doc.start else []
    ordered += [n for n in doc.nodes if not ordered or n.id != ordered[0].id]
    for node in ordered:
        parts.append(f"### Node `{node.id}` ({node.type})")
        parts.append("")
        if node.type == "action":
            parts.extend(_action_node(node))
        elif node.type == "timer":
            parts.extend(_timer_node(node))
        elif node.type == "human":
            parts.extend(_human_node(node))
        elif node.agent is not None:
            parts.extend(_agent_node(node))
        else:
            parts.extend(_runner_node(node))
        parts.append("")
        routing = _routing(doc, node)
        if routing:
            parts.extend(routing)
            parts.append("")
    return "\n".join(parts).rstrip() + "\n"
