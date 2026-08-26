"""LLM driver adapters.

The engine consumes the vendor-free ``StageRunner`` callable type
(`core.pipeline`); this package holds the concrete drivers behind it and
the provider dispatch. This module must stay importable without the
`d3bs[claude]` extra — the Claude driver is imported lazily inside the
factory branch that selects it.
"""

from __future__ import annotations

import os
from typing import Any

from ..config import DevflowConfig
from ..pipeline import StageRunner
from .openai_compat import OpenAICompatDriver

__all__ = ["OpenAICompatDriver", "build_driver"]

_DEFAULT_OPENAI_BASE_URL = "https://api.openai.com/v1"


def build_driver(
    config: DevflowConfig,
    *,
    known_secrets: list[str] | None = None,
    preferred_test_command: str = "",
    extra_tools: list[Any] | None = None,
    include_assistant_text: bool = False,
) -> StageRunner:
    """Build the LLM driver selected by ``config.llm.provider``.

    ``anthropic`` -> the Claude-Agent-SDK driver (requires `d3bs[claude]`;
    a missing extra raises the install-hint ConfigError at construction).
    ``openai-compatible`` -> :class:`OpenAICompatDriver` with resolution:
    api_key = config.llm.api_key -> $D3BS_API_KEY -> $OPENAI_API_KEY;
    base_url = config.llm.base_url -> $D3BS_LLM_BASE_URL -> the OpenAI
    default (Ollama: ``http://localhost:11434/v1``).
    """
    if config.llm.provider == "anthropic":
        from ..stage_runner import ClaudeSdkDriver

        return ClaudeSdkDriver(
            default_model=config.default_model,
            known_secrets=list(known_secrets or []),
            preferred_test_command=preferred_test_command,
            extra_tools=extra_tools,
            include_assistant_text=include_assistant_text,
        )
    api_key = (
        config.llm.api_key
        or os.environ.get("D3BS_API_KEY")
        or os.environ.get("OPENAI_API_KEY")
    )
    base_url = (
        config.llm.base_url
        or os.environ.get("D3BS_LLM_BASE_URL")
        or _DEFAULT_OPENAI_BASE_URL
    )
    return OpenAICompatDriver(
        base_url=base_url,
        api_key=api_key,
        default_model=config.llm.model,
        known_secrets=list(known_secrets or []),
        preferred_test_command=preferred_test_command,
        exec_timeout=config.sandbox.exec_timeout_seconds,
        extra_tools=extra_tools,
        include_assistant_text=include_assistant_text,
    )
