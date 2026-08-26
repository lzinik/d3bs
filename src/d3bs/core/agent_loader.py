"""Load agent YAMLs into `AgentSpec` objects.

An `AgentSpec` is the parsed-and-rendered form of an agent YAML. It is what
the pipeline orchestrator consumes. The loader's job is purely declarative:
read YAML, expand env, render the prompt template, validate. It does NOT
construct `AgentDefinition`, `HookMatcher`, or any callable — that's the
pipeline's job, because hooks need to close over a live `Sandbox`.

Separating these concerns means:
  - The loader is pure-functional and easy to test (no Docker needed).
  - The pipeline keeps full control over hook wiring (including a security
    whitelist that rejects unknown handler names at bind time).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from jinja2 import StrictUndefined, TemplateError
from jinja2.sandbox import SandboxedEnvironment
from pydantic import BaseModel, Field, ValidationError, model_validator

from .config import ConfigError, _read_yaml_bounded, _walk_and_expand

# ----------------------------------------------------------------------------
#  Schema
# ----------------------------------------------------------------------------


class HookRef(BaseModel):
    """A reference to a hook by handler name — callable wiring deferred."""

    match: str  # regex-ish matcher, e.g. "Bash" or "Write|Edit"
    handler: str  # handler name (resolved against pipeline registry at bind time)
    timeout_seconds: float | None = None


HookEvent = Literal[
    "PreToolUse",
    "PostToolUse",
    "PostToolUseFailure",
    "UserPromptSubmit",
    "Stop",
    "SubagentStart",
    "SubagentStop",
    "PreCompact",
    "Notification",
    "PermissionRequest",
]


class AgentSpec(BaseModel):
    """Parsed + rendered form of an agent YAML.

    `prompt` is the rendered form (post-Jinja2) using whatever parameters the
    caller supplied to `load_agent`. `prompt_template` is the raw template
    source — kept so later code (notably `DefaultStageRunner`) can re-render
    with live per-stage inputs (e.g. when upstream stage outputs arrive).
    """

    name: str
    description: str
    # `None` means inherit the parent run's default model.
    model: str | None = None
    # The rendered system prompt (after Jinja2 substitution).
    prompt: str
    # Raw Jinja2 template used to produce `prompt`. Populated by `load_agent`
    # so the stage runner can re-render per-stage with live inputs.
    prompt_template: str | None = None
    # Whitelist of tool names the agent may call (native + custom SDK tools).
    tools: list[str] = Field(default_factory=list)
    max_iterations: int | None = None
    timeout_seconds: float | None = None
    # Parameter names the prompt expected — used for input validation at bind time.
    parameters: list[str] = Field(default_factory=list)
    # Hook references grouped by event.
    hooks: dict[HookEvent, list[HookRef]] = Field(default_factory=dict)

    def render_with(self, parameters: dict[str, Any]) -> AgentSpec:
        """Return a copy of this spec with `prompt` re-rendered from
        `prompt_template` using the given parameters.

        If `prompt_template` is None (shouldn't happen for specs produced by
        `load_agent`), the spec is returned unchanged — the caller's
        stage-input data gets ignored, which is a visible fallback.
        """
        if self.prompt_template is None:
            return self
        new_prompt = _render_prompt(self.prompt_template, parameters)
        return self.model_copy(update={"prompt": new_prompt})

    @model_validator(mode="after")
    def _non_empty_tools(self) -> AgentSpec:
        return self


# ----------------------------------------------------------------------------
#  Loader
# ----------------------------------------------------------------------------


def _truncate_diff(text: str, max_chars: int = 4000) -> str:
    """Jinja2 filter: keep the diff under `max_chars`.

    A diff that fits fully is returned unchanged. Otherwise we keep the first
    ~60% and last ~40% (the start shows which files changed + the tail shows
    the most recently-edited hunks), and stamp a visible marker in the middle
    so the LLM knows content was elided.
    """
    if not isinstance(text, str):
        text = str(text)
    if len(text) <= max_chars:
        return text
    head_n = int(max_chars * 0.6)
    tail_n = max_chars - head_n
    head = text[:head_n]
    tail = text[-tail_n:]
    # Extract a quick stat for the marker.
    file_markers = text.count("\ndiff --git ")
    return (
        f"{head}\n"
        f"\n... [diff truncated: total {len(text)} chars, {file_markers + 1} file(s) "
        f"— {len(text) - max_chars} chars elided] ...\n\n"
        f"{tail}"
    )


#: Module-level Jinja2 environment reused across every prompt render.
#  SandboxedEnvironment blocks attribute access that starts with `_` or `__`
#  and disallows unsafe builtins — defense-in-depth against an attacker-
#  controlled prompt template or override YAML trying to introspect objects
#  we pass as parameters.
_PROMPT_ENV = SandboxedEnvironment(
    undefined=StrictUndefined,
    autoescape=False,
    keep_trailing_newline=True,
)
_PROMPT_ENV.filters["truncate_diff"] = _truncate_diff


def _render_prompt(template_text: str, parameters: dict[str, Any]) -> str:
    """Render a Jinja2 template with `StrictUndefined` (missing var = error).

    Uses a sandboxed Jinja2 environment (`SandboxedEnvironment`) which rejects
    access to underscore-prefixed attributes, `__class__`, `__globals__`, etc.
    This keeps a malicious prompt override from escaping into Python internals.
    """
    try:
        return _PROMPT_ENV.from_string(template_text).render(**parameters)
    except TemplateError as e:
        raise ConfigError(f"Prompt template rendering failed: {e}") from e


def load_agent_spec(
    path: str | Path,
    *,
    parameters: dict[str, Any],
    env: dict[str, str] | None = None,
    base_dir: Path | None = None,
) -> AgentSpec:
    """Load an agent YAML and produce an `AgentSpec`.

    Parameters
    ----------
    path:
        Path to the agent YAML.
    parameters:
        Values for the Jinja2 template (e.g. `{"ticket": Ticket(...)}`).
        Any var referenced in the template that isn't supplied raises
        `ConfigError` (StrictUndefined).
    env:
        Env mapping for `${VAR}` expansion in non-prompt fields. Defaults to
        `os.environ` via `config._walk_and_expand`.
    base_dir:
        Directory used to resolve relative `prompt_file` paths. Defaults to
        the YAML file's directory.
    """
    import os as _os

    agent_path = Path(path).expanduser()
    if not agent_path.is_file():
        raise ConfigError(f"Agent YAML not found: {agent_path}")

    base = base_dir if base_dir is not None else agent_path.parent
    effective_env = dict(_os.environ) if env is None else env

    try:
        raw = yaml.safe_load(_read_yaml_bounded(agent_path)) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML at {agent_path}: {e}") from e

    # Expand ${VAR} in non-prompt fields before schema validation.
    expanded = _walk_and_expand(raw, effective_env)

    # Resolve prompt text: either inline `prompt:` or from `prompt_file:`.
    inline_prompt = expanded.pop("prompt", None)
    prompt_file_rel = expanded.pop("prompt_file", None)
    if inline_prompt is not None and prompt_file_rel is not None:
        raise ConfigError(
            f"Agent {agent_path} declares both `prompt` and `prompt_file`; "
            "choose one."
        )
    if inline_prompt is None and prompt_file_rel is None:
        raise ConfigError(
            f"Agent {agent_path} must declare `prompt` or `prompt_file`."
        )

    if prompt_file_rel is not None:
        prompt_path = Path(prompt_file_rel)
        if not prompt_path.is_absolute():
            prompt_path = base / prompt_path
        if not prompt_path.is_file():
            raise ConfigError(
                f"Agent {agent_path} references missing prompt file: {prompt_path}"
            )
        template_text = prompt_path.read_text(encoding="utf-8")
    else:
        template_text = inline_prompt

    rendered = _render_prompt(template_text, parameters)
    expanded["prompt"] = rendered
    expanded["prompt_template"] = template_text  # preserve for later re-render

    try:
        return AgentSpec.model_validate(expanded)
    except ValidationError as e:
        raise ConfigError(f"Agent validation failed at {agent_path}:\n{e}") from e


def load_agent_dir(
    agents_dir: str | Path,
    *,
    parameters: dict[str, Any],
    env: dict[str, str] | None = None,
) -> dict[str, AgentSpec]:
    """Load every `*.yaml` in `agents_dir`, keyed by agent name."""
    d = Path(agents_dir).expanduser()
    if not d.is_dir():
        raise ConfigError(f"Agents directory not found: {d}")
    specs: dict[str, AgentSpec] = {}
    for yml in sorted(d.glob("*.yaml")):
        spec = load_agent_spec(yml, parameters=parameters, env=env, base_dir=d)
        if spec.name in specs:
            raise ConfigError(
                f"Duplicate agent name {spec.name!r} in {yml} and a prior file."
            )
        specs[spec.name] = spec
    return specs


# ----------------------------------------------------------------------------
#  Built-in agent loader (default Python defs + optional YAML overlay)
# ----------------------------------------------------------------------------


def _overlay(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Top-level overlay: keys in `override` replace keys in `base`.

    Deliberately non-recursive. If a user wants to change part of a list or
    dict, they write out the whole replacement — explicit beats surprising.
    The one exception is `hooks`, which merges per-event: if the override
    declares `PreToolUse: [...]` the override wins for PreToolUse only,
    other events from `base` are retained.
    """
    result = dict(base)
    for k, v in override.items():
        if k == "hooks" and isinstance(v, dict) and isinstance(result.get("hooks"), dict):
            merged_hooks = dict(result["hooks"])
            merged_hooks.update(v)
            result[k] = merged_hooks
        else:
            result[k] = v
    return result


def load_agent_raw(
    name: str,
    *,
    env: dict[str, str] | None = None,
    override_yaml: str | Path | None = None,
) -> dict[str, Any]:
    """The merged (builtin + overlay) agent dict, with the prompt UNRENDERED.

    The dict's ``prompt`` key holds the raw Jinja template. Used by
    `load_agent` (which renders it) and by the exporter (which must ship
    the template verbatim — rendering with empty parameters would explode
    on StrictUndefined).
    """
    # Local import avoids a cycle: d3bs.agents imports AgentSpec from here.
    import os as _os

    from ..agents import BUILTIN_AGENTS

    if name not in BUILTIN_AGENTS:
        raise ConfigError(
            f"No built-in agent named {name!r}. "
            f"Available: {sorted(BUILTIN_AGENTS)}"
        )

    base = dict(BUILTIN_AGENTS[name])  # copy; never mutate the registry

    effective_env = dict(_os.environ) if env is None else env
    override: dict[str, Any] = {}
    override_base_dir: Path | None = None

    if override_yaml is not None:
        p = Path(override_yaml).expanduser()
        if p.is_file():
            try:
                override_raw = yaml.safe_load(_read_yaml_bounded(p)) or {}
            except yaml.YAMLError as e:
                raise ConfigError(f"Invalid YAML at {p}: {e}") from e
            # Expand ${VAR} on the override (prompt is handled below separately).
            override = _walk_and_expand(override_raw, effective_env)
            override_base_dir = p.parent
        else:
            # M7: visibility on a typo vs. deliberate "canonical path may not
            # exist". Log at INFO so it surfaces during `d3bs solve -v`
            # without being noisy on every run of the happy zero-config path.
            import logging as _ll
            _ll.getLogger(__name__).info(
                "Agent %r override path %s not found; using built-in defaults.",
                name,
                p,
            )

    # Reject ambiguous overrides early.
    if "prompt" in override and "prompt_file" in override:
        raise ConfigError(
            f"Agent {name!r} override declares both `prompt` and `prompt_file`; "
            "choose one."
        )

    # Priority for prompt source: override prompt_file > override prompt > default prompt.
    if "prompt_file" in override:
        # H3: reject attempts to reach arbitrary host files. An override YAML
        # that says `prompt_file: /etc/passwd` would otherwise happily load
        # that file as the agent's system prompt — which is then sent to
        # Anthropic as conversation context. Require relative paths that
        # resolve under the override YAML's own directory.
        if override_base_dir is None:
            raise ConfigError(
                f"Agent {name!r} override uses `prompt_file` but no "
                "override_base_dir is known."
            )
        raw_pf = override["prompt_file"]
        if not isinstance(raw_pf, str):
            raise ConfigError(
                f"Agent {name!r} override `prompt_file` must be a string, "
                f"got {type(raw_pf).__name__}."
            )
        pf_path = Path(raw_pf)
        if pf_path.is_absolute():
            raise ConfigError(
                f"Agent {name!r} override `prompt_file` must be a relative "
                f"path; absolute paths are rejected (got {raw_pf!r})."
            )
        prompt_path = override_base_dir / pf_path
        base_resolved = Path(_os.path.realpath(override_base_dir))
        pp_resolved = Path(_os.path.realpath(prompt_path))
        try:
            pp_resolved.relative_to(base_resolved)
        except ValueError as e:
            raise ConfigError(
                f"Agent {name!r} override `prompt_file` escapes the override "
                f"directory ({raw_pf!r} → {pp_resolved}). Rejected."
            ) from e
        if not pp_resolved.is_file():
            raise ConfigError(
                f"Agent {name!r} override references missing prompt_file: {pp_resolved}"
            )
        # M6: explicit UTF-8 encoding (don't depend on locale).
        template_text = pp_resolved.read_text(encoding="utf-8")
    elif "prompt" in override:
        template_text = override["prompt"]
    else:
        base_prompt = base.get("prompt")
        if base_prompt is None:
            raise ConfigError(
                f"Agent {name!r} has no prompt after overlay — this is a bug "
                "in the built-in defaults."
            )
        template_text = base_prompt

    merged = _overlay(base, override)
    merged.pop("prompt_file", None)  # only `prompt` lives in the final AgentSpec
    merged["prompt"] = template_text  # UNRENDERED template
    return merged


def derive_parameters(template_text: str) -> list[str]:
    """The variable names a Jinja2 prompt template references, sorted.

    This is the node-`inputs` contract for an agent: every derived name
    must be supplied by the referencing node (StrictUndefined makes a
    miss a hard error at render time). Parse errors raise ConfigError
    with Jinja's line info.
    """
    from jinja2 import meta

    try:
        ast = _PROMPT_ENV.parse(template_text)
    except TemplateError as e:
        raise ConfigError(f"Prompt template parse failed: {e}") from e
    return sorted(meta.find_undeclared_variables(ast))


def agent_dict_from_row(row: Any) -> dict[str, Any]:
    """A BUILTIN_AGENTS-shaped dict from a stored agent row.

    ``row`` is an ``AgentRow`` (typed ``Any`` to keep this module free
    of store imports). The prompt template is carried verbatim —
    stored templates are deliberately NEVER env-expanded (no ``${VAR}``
    channel into prompts); ``parameters`` are derived, never stored.
    """
    return {
        "name": row.name,
        "description": row.description,
        "model": row.model,
        "prompt": row.prompt_template,  # UNRENDERED template
        "tools": list(row.tools),
        "max_iterations": row.max_iterations,
        "timeout_seconds": row.timeout_seconds,
        "parameters": derive_parameters(row.prompt_template),
        "hooks": row.hooks,
    }


def load_agent_from_dict(
    agent_dict: dict[str, Any], *, parameters: dict[str, Any]
) -> AgentSpec:
    """Render + validate a BUILTIN_AGENTS-shaped dict into an AgentSpec.

    The dict's ``prompt`` key holds the raw Jinja template (the
    ``load_agent_raw`` / ``agent_dict_from_row`` contract)."""
    merged = dict(agent_dict)
    template_text = merged["prompt"]
    merged["prompt"] = _render_prompt(template_text, parameters)
    merged["prompt_template"] = template_text
    try:
        return AgentSpec.model_validate(merged)
    except ValidationError as e:
        raise ConfigError(
            f"Agent {merged.get('name')!r} validation failed:\n{e}"
        ) from e


def load_agent(
    name: str,
    *,
    parameters: dict[str, Any],
    env: dict[str, str] | None = None,
    override_yaml: str | Path | None = None,
) -> AgentSpec:
    """Return an `AgentSpec` for the built-in agent `name`, optionally overlaid.

    Zero-config path: `load_agent("implementer", parameters={...})` returns the
    built-in implementer using the bundled default prompt/tools/hooks.

    Override path: pass `override_yaml=Path("./config/agents/implementer.yaml")`.
    The YAML's top-level keys replace the built-in's corresponding keys.
    Any key not present in the YAML inherits the built-in value.

    Both `prompt` (inline) and `prompt_file` are supported in the YAML; if
    neither is given, the built-in prompt stays.
    """
    merged = load_agent_raw(name, env=env, override_yaml=override_yaml)
    template_text = merged["prompt"]
    merged["prompt"] = _render_prompt(template_text, parameters)
    merged["prompt_template"] = template_text  # preserve for later re-render

    try:
        return AgentSpec.model_validate(merged)
    except ValidationError as e:
        raise ConfigError(f"Agent {name!r} validation failed after overlay:\n{e}") from e
