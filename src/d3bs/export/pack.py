"""Pack assembly: write the complete export directory."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ..core.agent_loader import load_agent_raw
from ..core.workflow.schema import WorkflowDoc
from .agent_cards import build_agent_card
from .mcp_config import build_claude_mcp_config, build_generic_mcp_config
from .readme import build_readme
from .runbook import build_runbook


def export_pack(
    doc: WorkflowDoc,
    out_dir: str | Path,
    *,
    formats: set[str] | None = None,
    overrides_dir: Path | None = None,
) -> list[Path]:
    """Write the pack for `doc` into `out_dir`; returns the written paths.

    `formats`: subset of SUPPORTED_FORMATS — {"claude", "generic",
    "codex", "gemini"} (default: claude + generic). The pack
    itself is neutral; the formats only select which MCP-config rendering
    ships. NO credentials are ever written — env-var names only.
    """
    from . import DEFAULT_FORMATS

    formats = formats or set(DEFAULT_FORMATS)
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    def _write(rel: str, content: str) -> None:
        path = out / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        written.append(path)

    _write("runbook.md", build_runbook(doc))

    agent_names = sorted(
        {n.agent for n in doc.nodes if n.type == "agent" and n.agent is not None}
    )
    cards: dict[str, str] = {}
    for agent_name in agent_names:
        node = next(n for n in doc.nodes if n.agent == agent_name)
        overlay = (
            overrides_dir / "agents" / f"{agent_name}.yaml"
            if overrides_dir is not None
            else None
        )
        raw = load_agent_raw(
            agent_name,
            override_yaml=overlay if overlay is not None and overlay.exists() else None,
        )
        card = build_agent_card(node, raw)
        cards[agent_name] = card
        _write(f"agents/{agent_name}.md", card)

    doc_json: dict[str, Any] = json.loads(doc.model_dump_json(by_alias=True))
    _write("workflow.json", json.dumps(doc_json, indent=1) + "\n")

    runbook = build_runbook(doc)  # reuse for the inline single-file docs
    if "claude" in formats:
        _write(".mcp.json", build_claude_mcp_config())
    if "generic" in formats:
        _write("mcp.generic.json", build_generic_mcp_config())
    if "codex" in formats:
        from .inline_doc import build_agents_doc
        from .mcp_config import build_codex_mcp_toml

        _write("AGENTS.md", build_agents_doc(doc, runbook, cards, flavor="codex"))
        _write("mcp.codex.toml", build_codex_mcp_toml())
    if "gemini" in formats:
        from .inline_doc import build_agents_doc
        from .mcp_config import build_gemini_extension

        _write("GEMINI.md", build_agents_doc(doc, runbook, cards, flavor="gemini"))
        _write("gemini-extension.json", build_gemini_extension())

    _write("README.md", build_readme(doc, formats=formats))
    return written
