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
    "args": ["--state-file", ".d3bs-run.json"],
    "env": {},
}


def build_claude_mcp_config() -> str:
    return json.dumps({"mcpServers": {"d3bs": dict(_SERVER_ENTRY)}}, indent=1) + "\n"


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
