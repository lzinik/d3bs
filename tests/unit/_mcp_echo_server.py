"""A real, minimal MCP server used only by `test_workflow_generic_actions.py`
to exercise `mcp.call`'s stdio transport end to end (not a mock — a second
process actually speaks the MCP protocol over its stdin/stdout).

Two tools:

- `echo(text)` — returns `text` back, plus the sorted list of this
  process's own environment variable names. The test uses the latter to
  assert the child's environment is *exactly* the `MCPServerConfig.env`
  allowlist the action passed it — nothing inherited from the launching
  (pytest) process.
- `boom(message)` — always raises `ToolError`, which the MCP SDK turns
  into a `CallToolResult(is_error=True, content=[...message...])`: the
  shape `mcp.call` must turn into an `ActionError`.

Launched with `sys.executable -m` (or by path) from the test — never
imported directly, since `MCPServer.run(transport="stdio")` takes over
the process's stdio.
"""

from __future__ import annotations

import os
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

server = MCPServer(name="d3bs-test-echo")


@server.tool()
def echo(text: str = "") -> dict[str, Any]:
    return {"echo": text, "env_keys": sorted(os.environ.keys())}


@server.tool()
def boom(message: str = "boom") -> str:
    raise ToolError(message)


if __name__ == "__main__":
    server.run(transport="stdio")
