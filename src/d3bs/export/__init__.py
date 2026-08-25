"""Workflow export — compile a doc into a harness-portable pack.

The pack = runbook.md (instructed control flow) + agents/*.md (prompt
templates + export-mode output contract) + machine artifacts
(workflow.json, MCP configs, README). Anchored by the d3bs-runtime MCP
sidecar; contains NO credentials — env-var references only. Must stay
free of claude_agent_sdk (vendor-neutral by construction).
"""

from .pack import export_pack

SUPPORTED_FORMATS = {"claude", "generic", "codex", "gemini"}
DEFAULT_FORMATS = {"claude", "generic"}

__all__ = ["DEFAULT_FORMATS", "SUPPORTED_FORMATS", "export_pack"]
