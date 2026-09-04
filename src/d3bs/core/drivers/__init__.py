"""LLM driver adapters.

The engine consumes the vendor-free ``StageRunner`` callable type
(`core.pipeline`); this package holds the concrete drivers behind it and
the provider dispatch. This module must stay importable without the
`d3bs[claude]` extra — the Claude driver is imported lazily inside the
factory branch that selects it.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from ..config import CLAUDE_CODE_PROVIDER_ALIASES, ConfigError, DevflowConfig
from ..pipeline import StageRunner
from ..urlpolicy import OutboundURLError, validate_outbound_url
from .anthropic_messages import AnthropicMessagesDriver
from .openai_compat import OpenAICompatDriver

__all__ = ["AnthropicMessagesDriver", "OpenAICompatDriver", "build_driver"]

_log = logging.getLogger(__name__)

_DEFAULT_OPENAI_BASE_URL = "https://api.openai.com/v1"
#: No ``/v1`` suffix here (unlike the OpenAI default) — the Anthropic
#: adapter's `request_path()` already returns ``v1/messages``.
_DEFAULT_ANTHROPIC_BASE_URL = "https://api.anthropic.com"


def _resolved_base_url(
    config: DevflowConfig, *, default: str, trusted_operator_config: bool, purpose: str
) -> str:
    """H4: resolve + validate a driver's base URL against the outbound
    URL policy. Shared by the openai-compatible and anthropic-messages
    branches of :func:`build_driver` so the trust computation (see the
    docstring below) never drifts between them.
    """
    from_config = config.llm.base_url is not None
    base_url = config.llm.base_url or os.environ.get("D3BS_LLM_BASE_URL") or default
    platform_base_url = os.environ.get("D3BS_PLATFORM_LLM_BASE_URL")
    trusted = (
        (
            trusted_operator_config
            or bool(getattr(config.llm, "_trusted_operator", False))
            or (platform_base_url is not None and config.llm.base_url == platform_base_url)
        )
        if from_config
        else True
    )
    try:
        return validate_outbound_url(
            base_url, purpose=purpose, trusted_operator_config=trusted
        )
    except OutboundURLError as exc:
        raise ConfigError(f"{purpose} rejected: {exc}") from exc


def build_driver(
    config: DevflowConfig,
    *,
    known_secrets: list[str] | None = None,
    preferred_test_command: str = "",
    extra_tools: list[Any] | None = None,
    include_assistant_text: bool = False,
    trusted_operator_config: bool = False,
) -> StageRunner:
    """Build the LLM driver selected by ``config.llm.provider``.

    Routing matrix (decision #11 / docs/adr/0003-driver-convergence.md):

    - ``claude-code`` -> the Claude-Agent-SDK harness (`core/stage_runner.py`,
      requires `d3bs[claude]`; a missing extra raises the install-hint
      ConfigError at construction). The opt-in, OAuth-backed agentic
      harness — never the reference runtime.
    - ``anthropic`` -> an ALIAS of ``claude-code`` (same class, same
      behaviour): this is THE USER'S LIVE SETUP today and its meaning
      does not change. One INFO line names the explicit alternative;
      never a warning (must not spam a healthy, working configuration).
    - ``anthropic-messages`` -> the generic loop (`core/drivers/loop.py`)
      + :class:`AnthropicMessagesDriver` — plain HTTP against the
      Anthropic Messages API, one provider of the vendor-neutral
      reference runtime like ``openai-compatible``.
    - ``openai-compatible`` -> the generic loop + :class:`OpenAICompatDriver`
      with resolution: api_key = config.llm.api_key -> $D3BS_API_KEY ->
      $OPENAI_API_KEY; base_url = config.llm.base_url ->
      $D3BS_LLM_BASE_URL -> the OpenAI default (Ollama:
      ``http://localhost:11434/v1``).
    - anything else -> :class:`~d3bs.core.config.ConfigError` (defensive;
      ``LLMConfig.provider``'s ``Literal`` type already rejects an
      unknown value at construction for every normal caller).

    H4: every HTTP driver's ``base_url`` is validated against the
    outbound URL policy before use (SSRF defence — see
    ``core/urlpolicy.py``, via :func:`_resolved_base_url`). When it came
    from ``config.llm.base_url`` the caller's trust is
    ``trusted_operator_config or config.llm._trusted_operator`` — the
    latter is set only by the operator-config builders in
    ``core/config.py`` (env/YAML), never by the per-tenant path
    (``tenant_runtime.py`` constructs ``LLMConfig`` directly and never
    sets it, so a tenant's OWN base_url always gets the strict,
    untrusted check regardless of this function's default). The one
    exception is the platform-managed fallback: when tenant_runtime.py
    has no tenant credential and falls back to
    ``D3BS_PLATFORM_LLM_BASE_URL``, the resulting ``config.llm.base_url``
    is byte-for-byte that env var's value — trusted the same as any
    other deployment env var (a tenant cannot set it). When
    ``base_url`` instead falls back to the ``D3BS_LLM_BASE_URL`` env var
    or the hardcoded provider default, it is always operator/deployment
    controlled too, so that path is validated as trusted unconditionally.
    """
    if config.llm.provider in CLAUDE_CODE_PROVIDER_ALIASES:
        if config.llm.provider != "claude-code":
            _log.info(
                "llm.provider=%r is an alias for 'claude-code' (the Claude "
                "Agent SDK harness); consider setting llm.provider=claude-code "
                "explicitly — behaviour is identical either way.",
                config.llm.provider,
            )
        from ..stage_runner import ClaudeSdkDriver

        return ClaudeSdkDriver(
            default_model=config.default_model,
            known_secrets=list(known_secrets or []),
            preferred_test_command=preferred_test_command,
            extra_tools=extra_tools,
            include_assistant_text=include_assistant_text,
            # M3/17: LLMConfig's call-budget defaults, so an operator
            # override in config.yaml/env reaches the driver instead of
            # only its own hardcoded fallback.
            default_max_turns=config.llm.default_max_iterations,
            default_timeout_seconds=config.llm.default_timeout_seconds,
            per_node_request_budget=config.llm.per_node_request_budget,
        )
    if config.llm.provider == "anthropic-messages":
        api_key = (
            config.llm.api_key
            or os.environ.get("ANTHROPIC_API_KEY")
            or os.environ.get("D3BS_API_KEY")
        )
        base_url = _resolved_base_url(
            config,
            default=_DEFAULT_ANTHROPIC_BASE_URL,
            trusted_operator_config=trusted_operator_config,
            purpose="llm.base_url",
        )
        return AnthropicMessagesDriver(
            base_url=base_url,
            api_key=api_key,
            default_model=config.llm.model,
            known_secrets=list(known_secrets or []),
            preferred_test_command=preferred_test_command,
            exec_timeout=config.sandbox.exec_timeout_seconds,
            extra_tools=extra_tools,
            include_assistant_text=include_assistant_text,
            default_max_turns=config.llm.default_max_iterations,
            default_timeout_seconds=config.llm.default_timeout_seconds,
            default_max_tokens=config.llm.default_max_tokens,
            per_node_request_budget=config.llm.per_node_request_budget,
            enable_prompt_caching=config.llm.anthropic_prompt_caching,
        )
    if config.llm.provider != "openai-compatible":
        raise ConfigError(
            f"unknown llm.provider {config.llm.provider!r}; expected one of "
            "'claude-code', 'anthropic' (alias), 'anthropic-messages', "
            "'openai-compatible'"
        )
    api_key = (
        config.llm.api_key
        or os.environ.get("D3BS_API_KEY")
        or os.environ.get("OPENAI_API_KEY")
    )
    base_url = _resolved_base_url(
        config,
        default=_DEFAULT_OPENAI_BASE_URL,
        trusted_operator_config=trusted_operator_config,
        purpose="llm.base_url",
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
        default_max_turns=config.llm.default_max_iterations,
        default_timeout_seconds=config.llm.default_timeout_seconds,
        default_max_tokens=config.llm.default_max_tokens,
        per_node_request_budget=config.llm.per_node_request_budget,
        strict_schemas=config.llm.openai_strict_schemas,
    )
