"""Lazy access to the optional `claude-agent-sdk` (the `d3bs[claude]` extra)."""

from __future__ import annotations

from types import ModuleType

from ..config import ConfigError

_INSTALL_HINT = (
    "claude-agent-sdk is not installed. Install the extra: "
    "pip install 'd3bs[claude]' (or pipx install 'd3bs[claude] @ <source>') — "
    "or set D3BS_LLM_PROVIDER=openai-compatible to use the generic driver."
)


def require_claude_sdk() -> ModuleType:
    """Import and return `claude_agent_sdk`, or raise a clear install hint."""
    try:
        import claude_agent_sdk
    except ImportError as e:
        raise ConfigError(_INSTALL_HINT) from e
    return claude_agent_sdk
