"""MCP configuration renderings for the pack.

The claude-format `.mcp.json` is a thin RENDERING for one harness, not a
dependency; `mcp.generic.json` states the same launch contract for any
MCP-capable harness. `env` stays empty by design — the sidecar inherits
the harness environment, and packs must never contain credentials.
"""

from __future__ import annotations

import json

_SERVER_ENTRY = {
    "command": "d3bs-runtime",
    "args": ["--state-file", ".d3bs-run.json", "--workflow", "workflow.json"],
    "env": {},
}


def build_claude_mcp_config() -> str:
    return json.dumps({"mcpServers": {"d3bs": dict(_SERVER_ENTRY)}}, indent=1) + "\n"


def build_codex_mcp_toml() -> str:
    """Codex reads ``~/.codex/config.toml``; ship the server entry as a
    TOML snippet to append. ``env`` is intentionally omitted — the
    sidecar inherits the harness environment, and packs carry no
    credentials."""
    args = ", ".join(f'"{a}"' for a in _SERVER_ENTRY["args"])
    return (
        "# Append to ~/.codex/config.toml — d3bs-runtime MCP sidecar.\n"
        "# No env block by design: the pack contains no credentials.\n"
        "[mcp_servers.d3bs]\n"
        f'command = "{_SERVER_ENTRY["command"]}"\n'
        f"args = [{args}]\n"
    )


def build_gemini_settings() -> str:
    """Project-scoped ``.gemini/settings.json`` — VERIFIED live: this is
    what actually registers the sidecar (a ``gemini-extension.json`` at
    the pack root registers nothing; extensions install through a
    separate ``gemini extensions`` flow)."""
    return (
        json.dumps({"mcpServers": {"d3bs": dict(_SERVER_ENTRY)}}, indent=1) + "\n"
    )


def build_generic_mcp_config() -> str:
    return (
        json.dumps(
            {
                "servers": [
                    {"name": "d3bs", "transport": "stdio", **_SERVER_ENTRY}
                ],
                "note": (
                    "Launch this stdio MCP server from the pack directory in "
                    "any MCP-capable harness; see README.md."
                ),
            },
            indent=1,
        )
        + "\n"
    )
