"""Global configuration loader.

Loads `config/config.yaml` from the project root (or a caller-supplied path),
expands `${ENV_VAR}` references in every string field, and validates the
result against Pydantic models. Missing env vars fail loudly *at load time*
so we never surface them as a mid-pipeline stage failure.

Design notes:
- `${VAR}` — required, raises `ConfigError` if unset.
- `${VAR:-default}` — optional with default. Default can be empty: `${VAR:-}`.
- No other shell features (no command substitution, no nested expansion).
"""

from __future__ import annotations

import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    ValidationError,
    field_validator,
    model_validator,
)

# ----------------------------------------------------------------------------
#  Errors
# ----------------------------------------------------------------------------


class ConfigError(RuntimeError):
    """Raised on any config loading / validation failure."""


# M3: cap the size of any YAML we load. 1 MB is a very generous ceiling for
# legitimate config / agent / pipeline YAMLs; anything larger is either a
# mistake or a DoS attempt. Applied in every YAML loader in the project.
MAX_YAML_BYTES = 1_000_000


def _read_yaml_bounded(path: Path) -> str:
    """Read a YAML file with a hard size cap.

    Raises `ConfigError` if the file exceeds `MAX_YAML_BYTES`. Uses UTF-8
    explicitly so behavior is cross-platform.
    """
    size = path.stat().st_size
    if size > MAX_YAML_BYTES:
        raise ConfigError(
            f"YAML file {path} is {size} bytes; max allowed is "
            f"{MAX_YAML_BYTES} bytes. Refusing to load."
        )
    return path.read_text(encoding="utf-8")


# ----------------------------------------------------------------------------
#  Env interpolation
# ----------------------------------------------------------------------------

_ENV_PATTERN = re.compile(
    r"""
    \$\{                # opening ${
    (?P<name>[A-Za-z_][A-Za-z0-9_]*)
    (?:
        :-              # :- introduces a default
        (?P<default>[^}]*)
    )?
    \}                  # closing }
    """,
    re.VERBOSE,
)


def _expand_env(value: str, env: dict[str, str]) -> str:
    """Expand `${VAR}` / `${VAR:-default}` references in `value`."""

    def _sub(match: re.Match[str]) -> str:
        name = match.group("name")
        default = match.group("default")
        if name in env:
            return env[name]
        if default is not None:
            return default
        raise ConfigError(
            f"Environment variable {name!r} is required but unset "
            f"(referenced as {match.group(0)!r})."
        )

    return _ENV_PATTERN.sub(_sub, value)


def _walk_and_expand(node: Any, env: dict[str, str]) -> Any:
    """Recursively walk a YAML tree, expanding env in every string leaf."""
    if isinstance(node, str):
        return _expand_env(node, env)
    if isinstance(node, dict):
        return {k: _walk_and_expand(v, env) for k, v in node.items()}
    if isinstance(node, list):
        return [_walk_and_expand(v, env) for v in node]
    return node


#: H5: workflow documents (web-mode API, stored/triggered over HTTP —
#: NOT this module's own `config.yaml`/agent/pipeline loading, which
#: stays a fully-trusted local file) may reference the server process
#: environment via ``${VAR}`` only under this prefix. Unprefixed names
#: are refused at PUT/validate/trigger — otherwise any stored document
#: could read (and, via the "unset variable" report, even enumerate)
#: arbitrary process env, an oracle over secrets it never held rights
#: to (see docs/web.md).
WF_ENV_PREFIX = "D3BS_WF_"


def _is_allowed_wf_env_name(name: str) -> bool:
    """Whether ``name`` (an ``${VAR}`` reference found in a stored
    workflow document) is inside the web-mode allowlist."""
    return name.startswith(WF_ENV_PREFIX)


# ----------------------------------------------------------------------------
#  Schema
# ----------------------------------------------------------------------------


class AuthConfig(BaseModel):
    """Auth block for a provider (Jira, GitLab, etc.).

    The `type` field selects which credential shape this provider expects
    and how the provider client should attach it to outgoing HTTP requests.

    Fields
    ------
    type:
        - ``"bearer"`` — ``Authorization: Bearer <token>`` header. Used by
          Jira Server/DC with a PAT, and by GitLab OAuth tokens.
        - ``"token"`` — provider-specific single-token auth. For GitLab
          this becomes ``PRIVATE-TOKEN: <token>``. Most common for
          self-hosted GitLab + personal access tokens.
        - ``"basic"`` — HTTP Basic auth with ``username`` + ``password``.
          Used by Jira Cloud (email + API token). Rejected by the GitLab
          client because GitLab does not support Basic for most endpoints.
    token:
        The secret for ``bearer`` / ``token`` types. For ``basic`` auth,
        put the API token in ``password`` (Jira Cloud treats the API
        token as the password).
    username, password:
        For ``basic`` auth only. Ignored for the other types.

    Every token that flows through this config is copied into the
    orchestrator's ``known_secrets`` list and handed to the
    ``scrub_secrets`` PostToolUse hook — see
    :mod:`d3bs.core.secret_scrubber`. A token accidentally written
    into a source file and read back via ``Read`` gets redacted before
    the next LLM turn.
    """

    type: Literal["bearer", "token", "basic"]
    token: str | None = None
    username: str | None = None
    password: str | None = None


class ProviderConfig(BaseModel):
    """One provider entry (e.g. ``providers.jira`` or ``providers.gitlab``).

    Each `DevflowConfig` carries a `providers` dict keyed by provider
    name (``jira``, ``gitlab``). The orchestrator picks them up to build
    the `JiraClient` / `GitLabClient` for the run. The
    `solve_ticket` function REQUIRES ``providers["gitlab"]`` (cannot
    open an MR without it) and REQUIRES ``providers["jira"]`` (cannot
    fetch the ticket without it).

    Fields
    ------
    url:
        Base URL for the provider's REST API root, e.g.
        ``https://yourcompany.atlassian.net`` or
        ``https://gitlab.yourcompany.com``. **Must be http:// or https://**
        — other schemes (``file://``, ``data://``, ``jar://``) are
        rejected at load time by ``_validate_url``. This is a defence
        against a malicious config pointing provider clients at a
        local-file URI or triggering SSRF via an HTTP library that
        honours non-http schemes.
    auth:
        The `AuthConfig` block describing how to authenticate.
    webhook_secret:
        Optional shared secret for verifying inbound webhook payloads.
        Consumed by the (planned) daemon/webhook ingress code path.
        None in CLI-only deployments.
    extras:
        Free-form dict for provider-specific tuning. No schema —
        provider clients read whatever keys they expect. Kept so YAML
        authors can thread project-specific knobs without needing a
        schema change in d3bs itself.

    Security notes
    --------------
    The S1 host-match check in ``orchestrator.solve_ticket`` compares
    the hostname extracted from this ``url`` to ``repo.host`` and
    refuses to proceed if they don't match. This prevents the token
    above from being leaked to an attacker-controlled host via a
    malicious ``RepoRef(host="evil.com", ...)`` argument.
    """

    url: str
    auth: AuthConfig
    webhook_secret: str | None = None
    # Free-form extras that provider-specific code can consume.
    extras: dict[str, Any] = Field(default_factory=dict)

    @field_validator("url")
    @classmethod
    def _validate_url(cls, v: str) -> str:
        """M2: reject non-http(s) schemes so a malicious config can't point
        provider clients at `file://`, `data://`, `jar://`, etc. — schemes
        some HTTP libraries (not httpx, but peer libs) honour and that could
        be coerced into local-file reads or SSRF.
        """
        if not isinstance(v, str) or not v:
            raise ValueError("url must be a non-empty string")
        v = v.strip()
        if not (v.startswith("http://") or v.startswith("https://")):
            raise ValueError(
                f"url scheme must be http:// or https://, got {v!r}"
            )
        return v


class SandboxConfig(BaseModel):
    """Controls the Docker sandbox d3bs spins up for each pipeline run.

    The sandbox is the security boundary: LLM-generated code edits, shell
    commands and test runs happen inside it, never on the host directly.
    See :mod:`d3bs.core.sandbox.docker` for the implementation,
    ``docs/threat-model.md`` for the full threat model, and
    :doc:`/ARCHITECTURE.md` §7 for the security invariants.

    All fields have sensible defaults for a developer workstation. The
    ones most commonly overridden in production are ``image``,
    ``image_digest``, and the resource ceilings.

    Fields
    ------
    image:
        Docker image the sandbox runs. Default ``python:3.12-slim``.
        Override via ``D3BS_SANDBOX_IMAGE`` env var or
        ``sandbox.image`` in config YAML. Picking an image that contains
        the project's language runtime + test runner avoids needing
        ``--skip-tests`` mode — a Node project benefits from a
        ``node:20-slim`` image, a Go project from ``golang:1.22``, and
        so on. The image is pulled on demand by Docker; if it lacks
        ``git``, the sandbox installs it at startup (apt/apk/microdnf).
    image_digest:
        Optional content-addressed digest in the form
        ``sha256:<64 hex chars>``. When set, the sandbox runs
        ``<image>@<digest>`` — Docker refuses to use a different image
        even if the tag moved on the registry. This is the supply-chain
        defence (pinning against a tag-squat or a compromised upstream
        rebuild). Format is regex-validated; invalid values fail at load
        time. **Leave None for dev ergonomics; strongly recommended for
        production.**
    run_root:
        Host directory in which to create the per-run scratch dir.
        Default ``/tmp``. The per-run directory is
        ``<run_root>/d3bs-run-<uuid>`` with mode ``0o700``, so
        neighbouring users on the host cannot read the cloned source
        or any tokens left on disk. Override when ``/tmp`` is
        noexec / too small / backed by tmpfs, or to point cache-aware
        runs at a persistent volume.
    exec_timeout_seconds:
        Default wall-clock timeout for a single ``sandbox.exec()`` call.
        Individual call sites can pass their own ``timeout=`` value
        (the validator and diff_capture runners do). 120 s is generous
        for most individual shell commands.
    memory_limit:
        Passed to ``docker run --memory``. Default ``"2g"``. Set to
        ``None`` to omit the flag entirely (useful for tests that need
        fine-grained control or for build sandboxes on massive projects).
        Docker's docs accept ``<number>[b|k|m|g]``.
    cpu_limit:
        Passed to ``docker run --cpus``. Default ``"2"`` (two CPU
        equivalents). ``None`` to omit. Accepts a fraction, e.g.
        ``"0.5"`` = half a CPU.
    pids_limit:
        Passed to ``docker run --pids-limit``. Default ``512``. Caps
        how many processes the container can spawn — a fork-bomb
        defence. ``None`` to omit.
    tmpfs_size:
        Size of the ``/tmp`` tmpfs mounted with ``rw,noexec,nosuid``
        inside the container (``docker run --tmpfs
        /tmp:rw,noexec,nosuid,size=<tmpfs_size>``). Default ``"512m"``.
        Always applied — ``/tmp`` never touches the container's writable
        layer or the host disk.
    readonly_rootfs:
        Passed to ``docker run --read-only``. Default ``False`` — the
        container's root filesystem stays writable. **Opt-in** because
        ``pip install`` / ``npm install`` / apt-installing ``git`` (see
        ``image`` above) write outside the bind-mounted workspace and
        would fail under a read-only rootfs. Turn this on only for images
        that pre-install every dependency (e.g. the bundled
        ``Dockerfile.sandbox`` image) and don't install anything at
        runtime. Override via ``D3BS_SANDBOX_READONLY_ROOTFS``.
    run_as_host_user:
        Passed to ``docker run --user <uid>:<gid>`` using the *host*
        process's uid/gid, so files the sandbox writes into the
        bind-mounted workspace are host-owned instead of root-owned.
        Default: ``True`` on Linux, ``False`` on macOS. Docker Desktop's
        macOS bind-mount layer (virtiofs/gRPC-FUSE) has not been
        empirically verified against a non-root container user in this
        codebase, so it stays off there pending that verification — see
        ``docker.py`` for the follow-up note. Override via
        ``D3BS_SANDBOX_RUN_AS_HOST_USER``. No-op (with a logged warning)
        on platforms without ``os.getuid()``.
    max_output_bytes:
        Cap, in bytes, on how much of a single command's stdout/stderr
        is captured into host memory (default 1 MiB **each**). Excess
        output is drained and discarded (not buffered) so a runaway
        command (``yes``, a huge test-failure dump) cannot balloon the
        host process; a truncation marker is appended to the captured
        text. Override via ``D3BS_SANDBOX_MAX_OUTPUT_BYTES``.
    orphan_max_age_hours:
        Age, in hours, a labelled (``d3bs-run=<id>``) sandbox container
        must reach before :func:`d3bs.core.sandbox.docker.gc_orphans`
        will remove it. Default ``6.0``. Containers younger than this
        are never touched — they may belong to a live process on the
        same host. Override via ``D3BS_SANDBOX_ORPHAN_MAX_AGE`` (hours).
    cache_root:
        Host filesystem path where d3bs persists its three cache
        tiers (warm clones, project profiles, per-ticket contexts).
        ``None`` (default) → resolved by :func:`d3bs.core.cache.cache_root`
        at first use, in this priority order:
        ``D3BS_CACHE_ROOT`` env var, ``$XDG_CACHE_HOME/d3bs``,
        ``~/.cache/d3bs``. Override explicitly when running on
        NFS / a multi-user host / a CI agent with a short-lived ``$HOME``,
        or in tests to isolate the cache. The directory and every
        subdirectory is created with mode ``0o700``.

    Notes on security defence layers
    --------------------------------
    Resource limits (``memory_limit``/``cpu_limit``/``pids_limit``) are
    bucket H4 in the internal threat-model log: they cap the blast
    radius of a runaway or hostile container. The sandbox also runs
    with ``--security-opt no-new-privileges`` (setuid binaries cannot
    escalate) and with a bind-mounted workspace — see
    :mod:`d3bs.core.sandbox.docker` for the full set of flags. The
    container is always ``--rm`` so it self-destructs on stop.

    Path mapping
    ------------
    The per-run workspace is bind-mounted 1:1: the host path
    ``/tmp/d3bs-run-<uuid>/workspace`` is mounted to the IDENTICAL
    path inside the container. This is what allows the SDK's native
    ``Read`` / ``Write`` / ``Edit`` tools to work without hook rewriting
    — the same path resolves on both sides of the boundary.
    """

    image: str = "python:3.12-slim"
    # Optional content-addressed digest. When set (e.g. "sha256:abc...64hex"),
    # the sandbox runs `<image>@<digest>` — Docker refuses to use a different
    # image even if the tag moved on the registry. This is the supply-chain
    # defence. Leave None for dev ergonomics; recommended for production.
    image_digest: str | None = None
    run_root: str = "/tmp"
    exec_timeout_seconds: float = 120.0
    # Resource ceilings for the container — prevent a runaway / malicious LLM
    # from DoS'ing the host. Set to None to skip the corresponding flag.
    memory_limit: str | None = "2g"
    cpu_limit: str | None = "2"  # passed to --cpus
    pids_limit: int | None = 512
    # Container network mode (passed to `docker run --network <mode>`):
    #   - "none" (default): NO network access at all. Closes the
    #     LLM-directed-curl exfiltration vector by default — a
    #     prompt-injected agent running Bash inside the sandbox cannot
    #     reach the network no matter what it's told to run. Requires an
    #     image with every dependency pre-installed (the bundled
    #     `Dockerfile.sandbox` image qualifies; see docker.py's
    #     `_ensure_git` for what happens when it doesn't).
    #   - "bridge": full outbound network. Opt-in — needed for repos that
    #     `npm install` / `pip install` during tests, or a bare
    #     `python:*-slim` image that has to apt-install `git` at startup.
    #   - any other string ("host", a named docker network, etc.) is passed
    #     through verbatim — escape hatch for advanced setups.
    # Override at runtime via `D3BS_SANDBOX_NETWORK` env var or YAML.
    network_mode: str = "none"
    # H14/L11 hardening — see docker.py `start()` for how each is applied.
    tmpfs_size: str = "512m"
    readonly_rootfs: bool = False
    run_as_host_user: bool = Field(default_factory=lambda: sys.platform == "linux")
    max_output_bytes: int = 1_048_576  # 1 MiB per stream
    orphan_max_age_hours: float = 6.0
    # None → defer to cache.cache_root()'s XDG / env / home-dir fallback
    # chain. An explicit path forces that exact directory (useful in tests
    # and on hosts where $HOME is not a sensible cache location).
    cache_root: str | None = None

    @field_validator("network_mode")
    @classmethod
    def _validate_network_mode(cls, v: str) -> str:
        # Reject obviously bogus inputs that could be mistaken for flags.
        if not v or v.startswith("-") or any(c.isspace() for c in v):
            raise ValueError(
                f"network_mode must be a docker network name (no leading '-' or whitespace), got {v!r}"
            )
        return v

    @field_validator("image_digest")
    @classmethod
    def _validate_digest(cls, v: str | None) -> str | None:
        if v is None:
            return None
        # Accept "sha256:<64 hex>" (the only algorithm Docker uses in practice).
        if not re.fullmatch(r"sha256:[a-f0-9]{64}", v):
            raise ValueError(
                f"image_digest must be 'sha256:<64 hex chars>', got {v!r}"
            )
        return v

    @field_validator("max_output_bytes")
    @classmethod
    def _validate_max_output_bytes(cls, v: int) -> int:
        if v <= 0:
            raise ValueError(f"max_output_bytes must be positive, got {v!r}")
        return v

    @field_validator("orphan_max_age_hours")
    @classmethod
    def _validate_orphan_max_age_hours(cls, v: float) -> float:
        if v < 0:
            raise ValueError(f"orphan_max_age_hours must be >= 0, got {v!r}")
        return v


#: M3/17 default LLM call budgets — see ``LLMConfig`` below for the full
#: accounting. Exposed at module level so the drivers (which must stay
#: importable without a ``DevflowConfig`` in hand, e.g. as constructor
#: defaults) share exactly one source of truth with ``LLMConfig()``'s
#: own unconfigured defaults.
DEFAULT_MAX_ITERATIONS = 40
DEFAULT_TIMEOUT_SECONDS = 1800.0
DEFAULT_MAX_TOKENS = 8192
DEFAULT_PER_NODE_REQUEST_BUDGET = 60

#: PR 3.4 / decision #11: ``claude-code`` is the explicit provider name
#: for the Claude Agent SDK harness (`core/stage_runner.py`); ``anthropic``
#: is kept as an ALIAS so the user's live setup (``llm.provider: anthropic``
#: riding Claude Code OAuth, no API key on this machine) does not change
#: meaning. Both route to the same driver class in
#: ``core/drivers/build_driver`` — see its docstring for the full matrix.
#: Exposed at module level (not just inside ``build_driver``) so every
#: other caller that needs to recognise "this is the SDK harness, not a
#: generic HTTP driver" — ``tenant_runtime.py``'s serve-mode refusal is
#: the other consumer today — shares one definition instead of repeating
#: the ``{"anthropic", "claude-code"}`` set and risking drift.
CLAUDE_CODE_PROVIDER_ALIASES = frozenset({"anthropic", "claude-code"})


class LLMConfig(BaseModel):
    """LLM backend configuration for d3bs.

    PR 3.4 (decision #11): the generic agent loop (`core/drivers/loop.py`)
    is the reference runtime; ``openai-compatible`` and
    ``anthropic-messages`` are both plain-HTTP providers of it. The
    Claude Agent SDK harness (``claude_agent_sdk``, OAuth-backed, its own
    native tools) stays available as an explicit opt-in provider,
    ``claude-code`` — ``anthropic`` is kept as an alias of it so nothing
    about an existing ``llm.provider: anthropic`` deployment changes
    meaning. Adding a new provider means implementing a new
    :class:`~d3bs.core.drivers.loop.WireAdapter` (for another HTTP
    backend) or, for a fundamentally different execution model, a new
    ``StageRunner`` — the interface is kept intentionally minimal so
    that the orchestration layer (pipeline, hooks, sandbox) stays
    provider-agnostic at the call-site level.

    Fields
    ------
    provider:
        Which LLM backend to use — ``"claude-code"`` (the SDK harness),
        ``"anthropic"`` (alias of ``"claude-code"``), ``"anthropic-messages"``
        (generic-loop HTTP driver over the Anthropic Messages API), or
        ``"openai-compatible"`` (generic-loop HTTP driver over any
        OpenAI-style ``/chat/completions`` endpoint — OpenAI, Ollama,
        DeepSeek, Azure, LiteLLM proxies, ...). Default ``"anthropic"``
        preserves existing deployments' behaviour unchanged.
    model:
        Model identifier passed to the backend. Serves as the global default
        for every agent stage that doesn't declare its own ``model:`` in YAML.
        Per-agent override: set ``model: <name>`` in the agent's YAML overlay.
    api_key:
        API key for the chosen provider. When ``None`` (the default) d3bs
        resolves the key in this order:
        1. ``ANTHROPIC_API_KEY`` / ``D3BS_API_KEY`` environment variable.
        2. The OS keyring value stored by ``d3bs auth login``.
        Never put a real key in a committed config file — use ``${D3BS_API_KEY}``
        with env-var expansion instead.
    base_url:
        Optional base URL override (for Azure OpenAI endpoints or OpenAI-compatible
        proxies). Leave ``None`` for direct Anthropic API access.
    """

    provider: Literal[
        "anthropic", "claude-code", "anthropic-messages", "openai-compatible"
    ] = "anthropic"
    model: str = "claude-sonnet-5"
    api_key: str | None = None
    base_url: str | None = None
    # PR 3.4: capability opt-ins, both OFF by default so an unconfigured
    # LLMConfig() reproduces exactly the pre-Phase-3 wire behaviour for
    # every provider (ARCHITECTURE.md Sec.12 vendor-neutrality: a provider
    # may USE a capability, the loop never DEPENDS on one being set).
    #
    # openai_strict_schemas: ask the openai-compatible adapter to send
    # OpenAI's `strict: true` structured-outputs tool defs. Off by
    # default because most OpenAI-compatible gateways (Ollama included)
    # either ignore or reject the field, and because it changes the
    # recorder tools' "every field optional, bounce a validation failure
    # back to the model" contract into "every field required in one
    # call" — see `core/drivers/openai_wire.py`.
    openai_strict_schemas: bool = False
    # anthropic_prompt_caching: ask the anthropic-messages adapter to
    # mark the static system prompt `cache_control: ephemeral`. Off by
    # default: not every model/account combination supports it, and this
    # PR ships with no Anthropic API key to verify it against the real
    # API (see `tests/live/test_anthropic_messages.py`, env-gated).
    anthropic_prompt_caching: bool = False
    # M3/17: per-agent-attempt LLM call budgets, applied by the drivers
    # when an AgentSpec omits its own max_iterations/timeout_seconds
    # (and by api/agents.py when a stored agent PUT omits them). See
    # ARCHITECTURE.md Sec.4 for the full accounting: max_llm_calls (the
    # engine's node-execution counter) bounds agent ATTEMPTS;
    # max_iterations/default_max_iterations bounds turns (roughly one
    # HTTP request each) per attempt; per_node_request_budget is a
    # harder ceiling on actual HTTP requests (including retries) across
    # a whole attempt, so the worst-case request count for a node is
    # max_llm_calls * per_node_request_budget. The module-level
    # DEFAULT_* constants below are the single source of truth — the
    # drivers import them directly so an unconfigured LLMConfig() and a
    # driver built with no explicit overrides always agree.
    default_max_iterations: int = DEFAULT_MAX_ITERATIONS
    default_timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS
    default_max_tokens: int = DEFAULT_MAX_TOKENS
    per_node_request_budget: int = DEFAULT_PER_NODE_REQUEST_BUDGET

    @field_validator(
        "default_max_iterations",
        "default_timeout_seconds",
        "default_max_tokens",
        "per_node_request_budget",
    )
    @classmethod
    def _validate_positive(cls, v: float, info: Any) -> float:
        if v <= 0:
            raise ValueError(f"{info.field_name} must be positive, got {v!r}")
        return v

    # H4: not a schema field (PrivateAttr — never populated by
    # model_validate()/**kwargs from input data), so nothing that
    # constructs an LLMConfig from an untrusted dict (tenant_runtime.py's
    # per-tenant resolution) can set this to True. Only the operator-config
    # builders in THIS module (`llm_config_from_env`, `load_config`) mark an
    # instance trusted, after construction, once they know it came from the
    # local process env or an explicit `--config` YAML file — never from a
    # tenant. `build_driver` reads it to decide whether `base_url` may be
    # http/loopback/private (see core/urlpolicy.py).
    _trusted_operator: bool = PrivateAttr(default=False)


#: Phase 5 / PR 5.3: caps on the `mcp.call` action — see `MCPServerConfig`
#: below. A per-call `timeout_seconds` argument is clamped to at most the
#: server's own `timeout_seconds`, which is itself clamped here to this
#: ceiling at config load time.
MCP_SERVER_TIMEOUT_SECONDS_CAP = 300.0


class MCPServerConfig(BaseModel):
    """One entry in ``DevflowConfig.mcp_servers`` — an operator-configured
    MCP server the `mcp.call` builtin action (``core/workflow/builtin_actions.py``)
    may connect to.

    This config is **operator-only**: it lives in ``config.yaml`` (or the
    process env, via the same ``${VAR}``/``${VAR:-default}`` expansion every
    other config field gets — see ``_walk_and_expand`` at the top of this
    module) next to ``providers``. A workflow document can *reference* a
    server by name (the `mcp.call` action's `server` argument) but can
    never define one — the set of servers a run may reach is fixed by
    whoever deployed d3bs, the same trust split ``ProviderConfig`` draws
    for Jira/GitLab credentials.

    Fields
    ------
    transport:
        ``"stdio"`` — spawn ``command`` as a child process and speak MCP
        over its stdin/stdout (``mcp.client.stdio.stdio_client``). The
        child's environment is exactly ``env`` below — it does **not**
        inherit this process's environment (no ambient credentials/PATH
        leak into a server an operator configured for a narrower purpose).
        ``"streamable-http"`` — connect to ``url`` over HTTP
        (``mcp.client.streamable_http.streamable_http_client``); ``url``
        is validated through ``core/urlpolicy.py`` the same way every
        other operator-controlled base URL is (``trusted_operator_config
        =True`` — see that module's docstring — the structural checks
        (absolute URL, http/https scheme, no userinfo, no query/fragment)
        still always apply).
    command, args:
        The child process to spawn for ``"stdio"``. Required (``command``)
        for that transport; ignored for ``"streamable-http"``.
    url:
        The server endpoint for ``"streamable-http"``. Required for that
        transport; ignored for ``"stdio"``.
    headers:
        Extra HTTP headers sent with every ``"streamable-http"`` request
        (e.g. ``{"Authorization": "Bearer ${secret:MCP_TOKEN}"}``). Expanded
        by the same operator-config ``${VAR}``/``${secret:...}``-shaped
        mechanism as ``AuthConfig.token`` — see the module docstring; this
        is plain env expansion (``_walk_and_expand``, at config-load time),
        distinct from the workflow engine's per-run ``${secret:KEY}`` bind
        (``core/workflow/engine.py``), since this config is never part of
        a stored workflow document.
    env:
        Environment variables added for the ``"stdio"`` child, on top of
        (and overriding, on name collision) the small fixed safe-inherit
        set the ``mcp`` SDK's own ``stdio_client`` always unions in —
        ``HOME``, ``LOGNAME``, ``PATH``, ``SHELL``, ``TERM``, ``USER``
        (``mcp.client.stdio.DEFAULT_INHERITED_ENV_VARS``; a handful of
        platform frameworks, e.g. macOS's ``__CF_USER_TEXT_ENCODING``,
        may add a couple more outside the SDK's control). This is a
        real, if narrower-than-ideal, isolation boundary: the *rest* of
        this process's environment — every ``D3BS_*``/provider-token
        env var included — never reaches the child regardless of what
        ``env`` contains, since the SDK builds the child's environment
        from that fixed safe list plus ``env`` only, never from
        ``os.environ`` wholesale. There is currently no SDK option to
        suppress the safe-inherit set entirely; an empty dict (the
        default) means the child gets exactly that fixed set and
        nothing else.
    timeout_seconds:
        Ceiling for one `mcp.call` invocation against this server
        (connect + initialize + list_tools + call_tool, wrapped in a
        single deadline). Default 60s, clamped to at most
        ``MCP_SERVER_TIMEOUT_SECONDS_CAP`` (300s) at load time. A
        per-call `timeout_seconds` action argument may only lower this,
        never raise it.
    max_output_bytes:
        Cap, in encoded-UTF-8 bytes, on the `mcp.call` action's `content`
        output — mirrors the sandbox's own `max_output_bytes` cap for the
        same reason (bound host memory / journal-row size against a
        misbehaving or hostile tool result). Default 256 KiB. Not
        overridable per call — only the operator who configured the
        server sets it.
    """

    transport: Literal["stdio", "streamable-http"]
    command: str | None = None
    args: list[str] = Field(default_factory=list)
    url: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    env: dict[str, str] = Field(default_factory=dict)
    timeout_seconds: float = 60.0
    max_output_bytes: int = 262_144  # 256 KiB

    @field_validator("timeout_seconds")
    @classmethod
    def _validate_timeout_seconds(cls, v: float) -> float:
        if v <= 0:
            raise ValueError(f"timeout_seconds must be positive, got {v!r}")
        return min(v, MCP_SERVER_TIMEOUT_SECONDS_CAP)

    @field_validator("max_output_bytes")
    @classmethod
    def _validate_mcp_max_output_bytes(cls, v: int) -> int:
        if v <= 0:
            raise ValueError(f"max_output_bytes must be positive, got {v!r}")
        return v

    @model_validator(mode="after")
    def _validate_transport_fields(self) -> MCPServerConfig:
        if self.transport == "stdio" and not self.command:
            raise ValueError("MCPServerConfig: transport 'stdio' requires 'command'")
        if self.transport == "streamable-http" and not self.url:
            raise ValueError(
                "MCPServerConfig: transport 'streamable-http' requires 'url'"
            )
        return self


class DevflowConfig(BaseModel):
    """Root configuration object for a d3bs run.

    Built by one of three cascading loaders — see ``resolve_config()``:

    1. **Explicit YAML** (``--config <path>``): ``load_config(path)``.
    2. **Environment variables** (CI-friendly): ``config_from_env()``.
    3. **OS keyring** (``d3bs auth login``): ``config_from_keyring()``.

    All three paths return an equivalent object; downstream code never
    cares which tier produced it.

    Fields
    ------
    llm:
        ``LLMConfig`` — which model to use, the API key, and optional base URL.
        Per-agent model override: set ``model: <name>`` in the agent YAML.
        The ``default_model`` property is a convenience alias for ``llm.model``
        so existing call-sites (orchestrator, agent_runner) need no changes.
    log_level:
        Process-wide Python logging level. One of
        DEBUG/INFO/WARNING/ERROR. ``-v`` on the CLI forces DEBUG.
    sandbox:
        ``SandboxConfig`` — the Docker sandbox defaults.
    providers:
        Dict of provider name → ``ProviderConfig``. Must include both
        ``"jira"`` and ``"gitlab"`` for ``d3bs solve`` to run.
    mcp_servers:
        Dict of server name → ``MCPServerConfig`` — operator-configured
        MCP servers the `mcp.call` builtin action may connect to. See
        ``MCPServerConfig`` for the field-level detail. Empty by default:
        `mcp.call` against an unconfigured server name fails with
        ``ActionError`` naming the servers that *are* configured.
    agents_dir, pipelines_dir, prompts_dir:
        Paths (resolved relative to the config file's directory) for
        user overlay YAMLs.

    Path resolution
    ---------------
    Use ``resolve(field_name)`` to get a concrete path — it prepends the
    loaded config file's directory when the field value is relative.
    """

    llm: LLMConfig = Field(default_factory=LLMConfig)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    sandbox: SandboxConfig = Field(default_factory=SandboxConfig)
    providers: dict[str, ProviderConfig] = Field(default_factory=dict)
    mcp_servers: dict[str, MCPServerConfig] = Field(default_factory=dict)
    # Paths are resolved relative to the config file's directory unless absolute.
    agents_dir: str = "config/agents"
    pipelines_dir: str = "config/pipelines"
    prompts_dir: str = "config/prompts"

    # Populated during load(); not part of the YAML schema.
    _base_dir: Path | None = None

    @property
    def default_model(self) -> str:
        """Convenience alias — downstream code reads config.default_model."""
        return self.llm.model

    def resolve(self, path_field: str) -> Path:
        """Resolve a path field against the config file's directory."""
        raw = getattr(self, path_field)
        p = Path(raw)
        if p.is_absolute() or self._base_dir is None:
            return p
        return self._base_dir / p


# ----------------------------------------------------------------------------
#  Load
# ----------------------------------------------------------------------------


def load_config(
    path: str | Path,
    *,
    env: dict[str, str] | None = None,
) -> DevflowConfig:
    """Load and validate `path` into a `DevflowConfig`.

    Parameters
    ----------
    path:
        Path to the YAML config file.
    env:
        Env mapping to use for `${VAR}` expansion. Defaults to `os.environ`.
    """
    cfg_path = Path(path).expanduser()
    if not cfg_path.is_file():
        raise ConfigError(f"Config file not found: {cfg_path}")

    effective_env = env if env is not None else dict(os.environ)

    try:
        raw = yaml.safe_load(_read_yaml_bounded(cfg_path)) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML at {cfg_path}: {e}") from e

    try:
        expanded = _walk_and_expand(raw, effective_env)
    except ConfigError:
        raise  # preserve original env error
    except Exception as e:  # pragma: no cover — defensive
        raise ConfigError(f"Env expansion failed at {cfg_path}: {e}") from e

    try:
        config = DevflowConfig.model_validate(expanded)
    except ValidationError as e:
        raise ConfigError(f"Config validation failed at {cfg_path}:\n{e}") from e

    # Pydantic v2 stores private attrs in __pydantic_private__
    object.__setattr__(config, "_base_dir", cfg_path.parent)
    # H4: an explicit `--config <path>` YAML file is, by definition, one
    # the operator running this process put on their own filesystem —
    # trusted the same as `D3BS_LLM_*` env vars (see llm_config_from_env).
    config.llm._trusted_operator = True
    return config


def _env_bool(e: Mapping[str, str], key: str, default: bool) -> bool:
    """Parse a `1`/`true`/`yes` (case-insensitive) boolean env var."""
    raw = e.get(key)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def config_from_env(
    *,
    env: dict[str, str] | None = None,
) -> DevflowConfig:
    """Build a `DevflowConfig` purely from environment variables.

    This is the zero-YAML startup path. Required env vars:
      - ``JIRA_URL``
      - ``JIRA_EMAIL`` and ``JIRA_TOKEN``  (Cloud, basic auth)
        OR ``JIRA_TOKEN`` alone            (Server/DC, bearer)
      - ``GITLAB_URL``
      - ``GITLAB_TOKEN``

    Optional:
      - ``D3BS_LLM_MODEL`` / ``D3BS_DEFAULT_MODEL`` — model for agents
        without their own ``model:`` override (old name accepted as alias)
      - ``D3BS_API_KEY`` / ``ANTHROPIC_API_KEY`` — LLM API key
        (``ANTHROPIC_API_KEY`` accepted as alias for the anthropic provider)
      - ``D3BS_LLM_PROVIDER``  — LLM backend (default: ``anthropic``)
      - ``D3BS_LLM_BASE_URL``  — optional base-URL override (Azure / proxies)
      - ``D3BS_LOG_LEVEL``     — DEBUG/INFO/WARNING/ERROR (default INFO)
      - ``D3BS_SANDBOX_IMAGE`` — Docker image for the sandbox
      - ``D3BS_SANDBOX_NETWORK`` — sandbox `--network` mode (default `none`)
      - ``D3BS_SANDBOX_READONLY_ROOTFS`` — `1`/`true` for `--read-only` (default off)
      - ``D3BS_SANDBOX_RUN_AS_HOST_USER`` — `1`/`true` for `--user <host uid:gid>`
      - ``D3BS_SANDBOX_MAX_OUTPUT_BYTES`` — per-stream exec output cap (default 1 MiB)
      - ``D3BS_SANDBOX_ORPHAN_MAX_AGE`` — orphan GC age threshold, hours (default 6)
    """
    e = env if env is not None else dict(os.environ)

    missing: list[str] = []
    jira_url = e.get("JIRA_URL")
    jira_token = e.get("JIRA_TOKEN")
    jira_email = e.get("JIRA_EMAIL")
    gitlab_url = e.get("GITLAB_URL")
    gitlab_token = e.get("GITLAB_TOKEN")

    if not jira_url:
        missing.append("JIRA_URL")
    if not jira_token:
        missing.append("JIRA_TOKEN")
    if not gitlab_url:
        missing.append("GITLAB_URL")
    if not gitlab_token:
        missing.append("GITLAB_TOKEN")
    if missing:
        raise ConfigError(
            f"Missing required environment variables: {', '.join(missing)}. "
            "Set them, or provide a config.yaml via load_config()."
        )
    # Narrow Optional[str] -> str for mypy. The `missing` check above already
    # guarantees these are non-None, but mypy can't see through the list-build.
    assert jira_url is not None and jira_token is not None
    assert gitlab_url is not None and gitlab_token is not None

    jira_auth: AuthConfig
    if jira_email:
        jira_auth = AuthConfig(type="basic", username=jira_email, password=jira_token)
    else:
        jira_auth = AuthConfig(type="bearer", token=jira_token)

    providers = {
        "jira": ProviderConfig(url=jira_url, auth=jira_auth),
        "gitlab": ProviderConfig(
            url=gitlab_url,
            auth=AuthConfig(type="token", token=gitlab_token),
        ),
    }

    # Optional GitHub provider (watcher workflows / CI babysitter). Jira +
    # GitLab stay required on this path — `d3bs workflow` commands have
    # their own lenient builder for github-only setups.
    github_token = e.get("GITHUB_TOKEN")
    if github_token:
        providers["github"] = ProviderConfig(
            url=e.get("GITHUB_URL") or "https://api.github.com",
            auth=AuthConfig(type="bearer", token=github_token),
        )

    sandbox_kwargs: dict[str, Any] = {
        "image": e.get("D3BS_SANDBOX_IMAGE", "python:3.12-slim"),
        "network_mode": e.get("D3BS_SANDBOX_NETWORK", "none"),
        "readonly_rootfs": _env_bool(e, "D3BS_SANDBOX_READONLY_ROOTFS", False),
    }
    if "D3BS_SANDBOX_RUN_AS_HOST_USER" in e:
        sandbox_kwargs["run_as_host_user"] = _env_bool(
            e, "D3BS_SANDBOX_RUN_AS_HOST_USER", sys.platform == "linux"
        )
    if e.get("D3BS_SANDBOX_MAX_OUTPUT_BYTES"):
        sandbox_kwargs["max_output_bytes"] = int(e["D3BS_SANDBOX_MAX_OUTPUT_BYTES"])
    if e.get("D3BS_SANDBOX_ORPHAN_MAX_AGE"):
        sandbox_kwargs["orphan_max_age_hours"] = float(e["D3BS_SANDBOX_ORPHAN_MAX_AGE"])

    return DevflowConfig(
        llm=llm_config_from_env(e),
        log_level=e.get("D3BS_LOG_LEVEL", "INFO"),  # type: ignore[arg-type]
        sandbox=SandboxConfig(**sandbox_kwargs),
        providers=providers,
    )


def llm_config_from_env(e: Mapping[str, str]) -> LLMConfig:
    """The LLM block from environment variables — shared by EVERY config
    tier. The documented priority (config file > env > keyring) must
    hold for the LLM regardless of which tier supplies the provider
    credentials; before this helper, the keyring and lenient tiers
    silently returned the default (anthropic) LLM even with
    ``D3BS_LLM_*`` set.

    ``D3BS_LLM_MODEL`` takes precedence over the old
    ``D3BS_DEFAULT_MODEL`` alias; ``D3BS_API_KEY`` is the generic key
    name with ``ANTHROPIC_API_KEY`` as the anthropic-convenience alias.
    """
    llm_model = (
        e.get("D3BS_LLM_MODEL")
        or e.get("D3BS_DEFAULT_MODEL")
        or "claude-sonnet-5"
    )
    llm_api_key = e.get("D3BS_API_KEY") or e.get("ANTHROPIC_API_KEY") or None
    try:
        cfg = LLMConfig(
            provider=e.get("D3BS_LLM_PROVIDER", "anthropic"),  # type: ignore[arg-type]
            model=llm_model,
            api_key=llm_api_key,
            base_url=e.get("D3BS_LLM_BASE_URL") or None,
        )
        # H4: this helper only ever reads the process's OWN environment
        # (never a tenant's stored credentials — tenant_runtime.py builds
        # LLMConfig directly, bypassing this function), so a base_url set
        # here is operator-controlled by construction.
        cfg._trusted_operator = True
        return cfg
    except ValidationError as exc:
        raise ConfigError(
            f"Invalid LLM configuration from environment: {exc}"
        ) from exc


def config_from_keyring() -> DevflowConfig:
    """Build a `DevflowConfig` from OS keyring credentials.

    This is the third tier in the ``resolve_config()`` cascade:
    YAML file > env vars > keyring > error.

    Side-effect: if an LLM API key is stored in the keyring and
    ``ANTHROPIC_API_KEY`` / ``D3BS_API_KEY`` is NOT already set in the
    process env, we inject it now so ``claude_agent_sdk`` picks it up
    automatically at call time. The LLM block itself is still built
    from the environment (``llm_config_from_env``) — the documented
    priority (env over keyring) holds for ``D3BS_LLM_*`` even when the
    provider credentials come from the keyring.
    """
    from .credentials import load_llm_key, load_provider_config

    jira_cfg = load_provider_config("jira")
    gitlab_cfg = load_provider_config("gitlab")
    providers: dict[str, ProviderConfig] = {}
    if jira_cfg:
        providers["jira"] = jira_cfg
    if gitlab_cfg:
        providers["gitlab"] = gitlab_cfg

    if not providers:
        raise ConfigError(
            "No credentials found. Run `d3bs auth login` or set env vars "
            "(JIRA_URL, JIRA_TOKEN, GITLAB_URL, GITLAB_TOKEN)."
        )

    # Inject the LLM key into env if stored and not already present.
    # ANTHROPIC_API_KEY is the env var claude_agent_sdk looks for — so this
    # Claude-Code/anthropic-alias hack (PR 3.4:
    # CLAUDE_CODE_PROVIDER_ALIASES = {"anthropic", "claude-code"}) only
    # applies when the SDK harness is in play; a generic-driver setup
    # (openai-compatible, anthropic-messages) reads config/env directly and
    # must not have an unrelated keyring key planted into its environment.
    llm_key = load_llm_key()
    if (
        llm_key
        and os.environ.get("D3BS_LLM_PROVIDER", "anthropic") in CLAUDE_CODE_PROVIDER_ALIASES
        and not os.environ.get("ANTHROPIC_API_KEY")
        and not os.environ.get("D3BS_API_KEY")
    ):
        os.environ["ANTHROPIC_API_KEY"] = llm_key

    # The LLM block still honors the environment on this tier — the
    # keyring only supplies provider credentials (and, above, the
    # anthropic key alias). Built AFTER the injection so a stored key
    # is visible to the helper.
    return DevflowConfig(llm=llm_config_from_env(os.environ), providers=providers)


def _resolve_config_strict(
    *,
    config_path: Path | None = None,
    env: dict[str, str] | None = None,
) -> DevflowConfig:
    """The three-tier cascade shared by both `resolve_config()` modes:

    1. Explicit YAML file (``--config``)
    2. Environment variables (CI/Docker path)
    3. OS keyring (``d3bs auth login`` path)

    Raises `ConfigError` if all three tiers fail.
    """
    # Tier 1: explicit YAML
    if config_path is not None:
        return load_config(config_path, env=env)

    # Tier 2: env vars
    try:
        return config_from_env(env=env)
    except ConfigError:
        pass

    # Tier 3: keyring
    try:
        return config_from_keyring()
    except ConfigError:
        pass

    raise ConfigError(
        "No config found. Options:\n"
        "  1. d3bs auth login       (interactive — stores in OS keyring)\n"
        "  2. Set env vars             (JIRA_URL, JIRA_TOKEN, GITLAB_URL, GITLAB_TOKEN)\n"
        "  3. d3bs solve --config   (explicit YAML file)"
    )


def _lenient_fallback_config() -> DevflowConfig:
    """Build a `DevflowConfig` from whichever provider env vars are
    present, with none required — the fallback `resolve_config(...,
    lenient=True)` uses when the strict cascade fails entirely.

    Watcher workflows may legitimately run with only a GitHub token —
    no Jira, no GitLab (the strict/default resolution stays untouched
    for `d3bs solve`). An action needing a missing provider fails at
    bind time with a clear message. Always reads ``os.environ``
    directly (this is a last-resort fallback, not parameterized by the
    caller's own ``env`` override).
    """
    env = dict(os.environ)
    providers: dict[str, ProviderConfig] = {}
    if env.get("JIRA_URL") and env.get("JIRA_TOKEN"):
        email = env.get("JIRA_EMAIL")
        auth = (
            AuthConfig(type="basic", username=email, password=env["JIRA_TOKEN"])
            if email
            else AuthConfig(type="bearer", token=env["JIRA_TOKEN"])
        )
        providers["jira"] = ProviderConfig(url=env["JIRA_URL"], auth=auth)
    if env.get("GITLAB_URL") and env.get("GITLAB_TOKEN"):
        providers["gitlab"] = ProviderConfig(
            url=env["GITLAB_URL"],
            auth=AuthConfig(type="token", token=env["GITLAB_TOKEN"]),
        )
    if env.get("GITHUB_TOKEN"):
        providers["github"] = ProviderConfig(
            url=env.get("GITHUB_URL") or "https://api.github.com",
            auth=AuthConfig(type="bearer", token=env["GITHUB_TOKEN"]),
        )
    # Same rule as every tier: the LLM block honors D3BS_LLM_* env
    # (this is the path `d3bs web` and the builder endpoints run on).
    return DevflowConfig(llm=llm_config_from_env(env), providers=providers)


def resolve_config(
    *,
    config_path: Path | None = None,
    env: dict[str, str] | None = None,
    lenient: bool = False,
) -> DevflowConfig:
    """Load config using the three-tier cascade (YAML > env > keyring).

    ``lenient=False`` (default — `d3bs solve`/`comments`/the legacy
    pipeline): raises `ConfigError` if all three tiers fail.

    ``lenient=True`` (`d3bs workflow` commands, `d3bs web`, `api/app.py`
    — see `resolve_config_lenient` below): a GitHub-only or
    no-provider environment works too. On a `ConfigError` from the
    strict cascade, falls back to building a config from whichever of
    ``JIRA_URL``/``JIRA_TOKEN``, ``GITLAB_URL``/``GITLAB_TOKEN``, or
    ``GITHUB_TOKEN`` are set in the process environment (see
    `_lenient_fallback_config`).
    """
    if not lenient:
        return _resolve_config_strict(config_path=config_path, env=env)
    try:
        return _resolve_config_strict(config_path=config_path, env=env)
    except ConfigError:
        return _lenient_fallback_config()


def resolve_config_lenient(*, config_path: Path | None = None) -> DevflowConfig:
    """Thin alias for ``resolve_config(config_path=config_path,
    lenient=True)`` — kept as a separate name for call-site clarity at
    every `d3bs workflow` / `d3bs web` / hosted-`serve` entry point.
    `workflow_runtime.resolve_config_lenient` re-exports this same
    function for one release (PR 3.2 collapsed what used to be two
    independent implementations into this single one)."""
    return resolve_config(config_path=config_path, lenient=True)


# ----------------------------------------------------------------------------
#  Hosted-mode credential-encryption master keys (Fernet rotation)
# ----------------------------------------------------------------------------


def resolve_master_keys(env: Mapping[str, str] | None = None) -> list[str]:
    """Ordered Fernet key material for hosted tenant-credential
    encryption, newest first.

    ``D3BS_MASTER_KEYS`` (comma-separated) takes precedence when set —
    this is the rotation seam: prepend a new key, deploy, run
    ``d3bs tenant reencrypt``, then drop the old key from the list.
    ``D3BS_MASTER_KEY`` (a single key) is still accepted for
    single-key deployments and is exactly the one-element case.

    Returns ``[]`` if neither is set — callers decide whether that's
    fatal (hosted `serve`/`worker` require at least one; a read-only
    CLI helper might not).
    """
    e = os.environ if env is None else env
    multi = e.get("D3BS_MASTER_KEYS")
    if multi:
        keys = [k.strip() for k in multi.split(",") if k.strip()]
        if keys:
            return keys
    single = e.get("D3BS_MASTER_KEY")
    return [single] if single else []


# ----------------------------------------------------------------------------
#  Phase 4 operational knobs: API rate limiting + per-tenant concurrency cap
# ----------------------------------------------------------------------------


@dataclass(frozen=True)
class RateLimitConfig:
    """``api/ratelimit.py``'s token-bucket knobs (plan §5 Phase 4, §5
    "rate limiting ... on serve"). Per-process, in-memory — see that
    module's docstring for what that does and doesn't cover.

    ``rpm``/``burst`` govern the default ``/api/*`` bucket; ``builder_rpm``/
    ``builder_burst`` govern the tighter bucket for LLM-backed /
    side-effecting routes (``/api/builder/*``, ``/api/workflows/*/trigger``).
    ``enabled=False`` (``D3BS_RATE_LIMIT_ENABLED=0``) disables the
    middleware outright — an emergency escape hatch, not a supported
    steady state.
    """

    enabled: bool = True
    rpm: float = 600.0
    burst: float = 120.0
    builder_rpm: float = 60.0
    builder_burst: float = 20.0


def resolve_rate_limit_config(env: Mapping[str, str] | None = None) -> RateLimitConfig:
    """``D3BS_RATE_LIMIT_ENABLED`` (default ``1``), ``D3BS_RATE_LIMIT_RPM``
    (600), ``D3BS_RATE_LIMIT_BURST`` (120), ``D3BS_RATE_LIMIT_BUILDER_RPM``
    (60), ``D3BS_RATE_LIMIT_BUILDER_BURST`` (20)."""
    e = os.environ if env is None else env
    return RateLimitConfig(
        enabled=_env_bool(e, "D3BS_RATE_LIMIT_ENABLED", True),
        rpm=float(e.get("D3BS_RATE_LIMIT_RPM", RateLimitConfig.rpm)),
        burst=float(e.get("D3BS_RATE_LIMIT_BURST", RateLimitConfig.burst)),
        builder_rpm=float(
            e.get("D3BS_RATE_LIMIT_BUILDER_RPM", RateLimitConfig.builder_rpm)
        ),
        builder_burst=float(
            e.get("D3BS_RATE_LIMIT_BUILDER_BURST", RateLimitConfig.builder_burst)
        ),
    )


#: Default per-tenant cap on concurrently-driven runs (plan §5 Phase 4,
#: §3 item 10 "per-tenant concurrency caps on serve") — the worker's
#: claim predicate skips a tenant already at this many running/leased
#: runs. ``NULL`` in ``tenants.max_concurrent_runs`` (the default for
#: every row — see ``hosted/migrations/_0005_tenant_limits.py``, whose
#: own docstring flags a numbering caveat around PR "4.6") means
#: "use this default", NOT
#: "unlimited": unlike ``managed_token_quota``'s NULL-is-unlimited
#: convention, a brand-new tenant silently getting uncapped concurrency
#: on a shared worker pool is the wrong failure mode. An operator who
#: wants a tenant genuinely uncapped sets an explicit large number via
#: ``d3bs tenant quota-set --max-concurrent-runs``; ``0`` or negative
#: is rejected there (a tenant that can never run anything is never a
#: useful setting, only a confusing footgun).
DEFAULT_TENANT_MAX_CONCURRENT_RUNS = int(
    os.environ.get("D3BS_TENANT_MAX_CONCURRENT_RUNS", "4")
)


def resolve_tenant_max_concurrent_runs(env: Mapping[str, str] | None = None) -> int:
    """``D3BS_TENANT_MAX_CONCURRENT_RUNS`` (default 4) — the fallback
    applied to a tenant whose own ``max_concurrent_runs`` column is
    NULL. Read fresh (not module-level) so tests can override it via
    ``env`` without reimporting this module."""
    e = os.environ if env is None else env
    return int(e.get("D3BS_TENANT_MAX_CONCURRENT_RUNS", "4"))
