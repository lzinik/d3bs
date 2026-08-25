"""Render one agent card per agent-backed node.

The card ships the agent's prompt **template** verbatim — `{{ var }}`
placeholders intact — with an inputs table explaining where each value
comes from, and the recorder contract rewritten for export mode
(`validate_output` + `checkpoint_node` replace the in-engine recorder
tools).
"""

from __future__ import annotations

from typing import Any

from ..core.toolcore import TOOL_MODELS, short_tool_name
from ..core.workflow.schema import NodeSpec
from .runbook import _ref_text

_RECORDER_SHORTS = {short_tool_name(full) for full in TOOL_MODELS}

_NATIVE_NOTE = {
    "Read", "Write", "Edit", "Grep", "Glob", "Bash", "MultiEdit",
}


def build_agent_card(node: NodeSpec, raw_agent: dict[str, Any]) -> str:
    name = raw_agent.get("name", node.agent or node.id)
    parts: list[str] = [
        f"# Agent card — `{name}`",
        "",
        str(raw_agent.get("description", "")).strip(),
        "",
        "## Inputs",
        "",
        "Render every `{{ var }}` in the role prompt below with:",
        "",
        "| variable | source |",
        "|---|---|",
    ]
    seen: set[str] = set()
    for key, value in node.inputs.items():
        parts.append(f"| `{key}` | {_ref_text(value)} |")
        seen.add(key)
    for param in raw_agent.get("parameters", []):
        if param not in seen:
            parts.append(f"| `{param}` | (see the runbook's inputs for this node) |")

    recorders = sorted(
        short_tool_name(t)
        for t in raw_agent.get("tools", [])
        if short_tool_name(t) in _RECORDER_SHORTS and short_tool_name(t) != "run_tests"
    )
    natives = sorted(
        t for t in raw_agent.get("tools", []) if t in _NATIVE_NOTE
    )
    parts += ["", "## Output contract (export mode)", ""]
    if recorders:
        for recorder in recorders:
            parts.append(
                f"- Where the prompt says to call `{recorder}`: compose those "
                f"arguments, call `validate_output {{tool: \"{recorder}\", "
                "args: ...}}` and repeat until it answers **Valid**, then "
                "persist with `checkpoint_node` as the runbook instructs."
            )
    else:
        parts.append(
            "- This agent records no structured output; follow the runbook's "
            "checkpoint instruction for this node."
        )
    if natives:
        parts.append(
            f"- The prompt may reference these workspace tools: "
            f"{', '.join(f'`{t}`' for t in natives)} — use your harness's own "
            "equivalents inside the working copy."
        )
    if "run_tests" in {short_tool_name(t) for t in raw_agent.get("tools", [])}:
        parts.append(
            "- Where the prompt says `run_tests`: run the project's test "
            "suite yourself in the working copy and treat its result the "
            "same way."
        )
    iterations = raw_agent.get("max_iterations")
    timeout = raw_agent.get("timeout_seconds")
    guidance: list[str] = []
    if iterations:
        guidance.append(f"aim to finish within ~{iterations} reasoning/tool turns")
    if timeout:
        guidance.append(f"the engine budget for this role is {timeout}s — stay brisk")
    if guidance:
        parts += ["", f"_Guidance: {'; '.join(guidance)}._"]

    parts += [
        "",
        "## Role prompt (template — render the variables above, then follow it)",
        "",
        "````",
        str(raw_agent.get("prompt", "")).rstrip(),
        "````",
        "",
    ]
    return "\n".join(parts)
