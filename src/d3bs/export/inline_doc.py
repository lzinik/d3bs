"""Single-file operating docs for harnesses that auto-read one file
(Codex's AGENTS.md, Gemini's GEMINI.md).

Composed from the SAME build_runbook / build_agent_card outputs as the
standalone pack files, so the two never drift. The only transform is a
fence-aware heading shift: agent cards embed raw prompt templates in
four-backtick fences, and a ``#`` line INSIDE a prompt must never be
treated as a document heading.
"""

from __future__ import annotations

import re

from ..core.workflow.schema import WorkflowDoc

_HEADING = re.compile(r"^(#{1,6})(\s)")
_FENCE = re.compile(r"^(`{3,}|~{3,})")


def shift_headings(md: str, by: int) -> str:
    """Shift every markdown heading OUTSIDE code fences by ``by`` levels
    (capped at 6). Fence-interior lines pass through untouched."""
    out: list[str] = []
    fence: str | None = None
    for line in md.splitlines():
        m = _FENCE.match(line.strip())
        if fence is None and m:
            fence = m.group(1)[0]  # ` or ~
            out.append(line)
            continue
        if fence is not None:
            # a closing fence is >= the opener of the same char, no info after
            stripped = line.strip()
            if stripped and set(stripped) == {fence}:
                fence = None
            out.append(line)
            continue
        h = _HEADING.match(line)
        if h:
            level = min(len(h.group(1)) + by, 6)
            out.append("#" * level + h.group(2) + line[h.end():])
        else:
            out.append(line)
    return "\n".join(out)


_FLAVOR = {
    "codex": (
        "# AGENTS.md — {workflow}",
        "> Codex CLI reads this file automatically. Register the "
        "`d3bs-runtime` MCP server by appending `mcp.codex.toml` to "
        "`~/.codex/config.toml`, then run Codex in this directory "
        "(headless: `codex exec \"…\" < /dev/null` — codex reads stdin "
        "when it is not a tty).",
    ),
    "gemini": (
        "# GEMINI.md — {workflow}",
        "> `.gemini/settings.json` registers the `d3bs-runtime` MCP "
        "server for this directory. Run the Gemini CLI here and trust "
        "the folder when prompted (headless: `--skip-trust`); this file "
        "is auto-loaded as context.",
    ),
}


def build_agents_doc(
    doc: WorkflowDoc,
    runbook: str,
    cards: dict[str, str],
    *,
    flavor: str,
) -> str:
    """One self-contained operating doc: flavor header + MCP pointer,
    the runbook (shifted +1 under ## Runbook), and each agent card
    (shifted +2 under ## Agent cards)."""
    title, pointer = _FLAVOR[flavor]
    parts = [title.format(workflow=doc.workflow), "", pointer, "", "## Runbook", ""]
    parts.append(shift_headings(runbook, 1))
    if cards:
        parts += ["", "## Agent cards", ""]
        for name in sorted(cards):
            parts.append(shift_headings(cards[name], 2))
            parts.append("")
    return "\n".join(parts).rstrip() + "\n"
