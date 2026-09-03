"""Agents API: first-class, editable agent definitions.

Agents are named, reusable LLM workers referenced by workflow nodes.
Builtins ship in ``d3bs.agents``; stored rows (per-tenant in serve
mode) **shadow** a builtin of the same name — DELETE reverts to the
builtin. Stored rows are complete specs, not sparse overlays.

Mode-awareness comes entirely from :func:`~.runs.store_for` (web = the
runtime's single-tenant store, serve = the request's tenant-scoped
store), so this module imports nothing from ``d3bs.hosted`` — the
vendor-neutrality AST gate holds by construction.

Validation is structural and 422s with the same
``{errors, errors_structured}`` shape the workflows API uses. The
prompt template is parsed (never rendered) at PUT time; ``parameters``
are always derived from the template, never stored.
"""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

from ..agents import BUILTIN_AGENTS
from ..core.agent_loader import HookEvent, HookRef, derive_parameters, render_smoke_test
from ..core.config import ConfigError, LLMConfig
from ..core.drivers.native_tools import NATIVE_TOOL_NAMES
from ..core.handler_registry import HANDLER_REGISTRY
from ..core.toolcore import RECORDER_BEHAVIOR, TOOL_DESCRIPTIONS, TOOL_MODELS
from ..core.workflow.store_protocol import AgentRow
from .auth import require_token
from .runs import store_for

router = APIRouter(dependencies=[Depends(require_token)])

AGENT_NAME_RE = r"^[a-z][a-z0-9_]{0,63}$"

#: Short blurbs for the native (file/shell) tools; recorders and
#: run_tests take theirs from toolcore's TOOL_DESCRIPTIONS.
#: Every one of these requires a workspace sandbox — the driver refuses to
#: start the run otherwise — and is guard-hooked to the workspace
#: automatically whenever it's whitelisted; that guarding is structural
#: (computed from the tool list itself), not something the agent's own
#: `hooks:` block has to declare.
_NATIVE_TOOL_BLURBS: dict[str, str] = {
    "Read": "Read files in the workspace (requires a sandbox).",
    "Write": "Create/overwrite files in the workspace (requires a sandbox).",
    "Edit": "Targeted string edits in workspace files (requires a sandbox).",
    "Glob": "Find files by pattern (requires a sandbox).",
    "Grep": "Search file contents (requires a sandbox).",
    "Bash": (
        "Run shell commands — automatically routed into the sandbox "
        "container (requires a sandbox)."
    ),
}


def _known_tools() -> set[str]:
    return set(NATIVE_TOOL_NAMES) | set(TOOL_MODELS)


class PutAgentRequest(BaseModel):
    description: str = ""
    prompt_template: str = Field(min_length=1)
    model: str | None = None
    tools: list[str] = Field(default_factory=list)
    max_iterations: int | None = Field(default=None, ge=1)
    timeout_seconds: float | None = Field(default=None, gt=0)
    # Hooks are carried verbatim on customized builtins (so implementer
    # forks keep route_bash_to_sandbox/scrub_secrets); the UI never
    # sends them, but the shape + handler names are validated here.
    hooks: dict[HookEvent, list[HookRef]] = Field(default_factory=dict)


def _err(field: str, msg: str) -> dict[str, Any]:
    return {"field": field, "msg": msg}


def _validate_put(name: str, body: PutAgentRequest) -> list[dict[str, Any]]:
    import re

    errors: list[dict[str, Any]] = []
    if not re.match(AGENT_NAME_RE, name):
        errors.append(_err("name", f"agent name {name!r} must match {AGENT_NAME_RE}"))
    try:
        derive_parameters(body.prompt_template)
    except ConfigError as exc:
        errors.append(_err("prompt_template", str(exc)))
    else:
        # M1: catch a pathological template (unbounded loop, huge `**`/
        # `*`) at authoring time — render once with permissive
        # placeholders rather than waiting for the first real run to
        # discover it pins a worker. Only attempted once parsing already
        # succeeded (`derive_parameters` above), since a smoke-test
        # failure message on top of a syntax error is just noise.
        try:
            render_smoke_test(body.prompt_template)
        except ConfigError as exc:
            errors.append(_err("prompt_template", f"render smoke-test failed: {exc}"))
    unknown = sorted(set(body.tools) - _known_tools())
    if unknown:
        errors.append(
            _err(
                "tools",
                f"unknown tools: {unknown}; available: {sorted(_known_tools())}",
            )
        )
    for event, refs in body.hooks.items():
        for ref in refs:
            if ref.handler not in HANDLER_REGISTRY:
                errors.append(
                    _err(
                        "hooks",
                        f"unknown hook handler {ref.handler!r} for {event}; "
                        f"known: {sorted(HANDLER_REGISTRY)}",
                    )
                )
    return errors


def _builtin_detail(name: str) -> dict[str, Any]:
    b = BUILTIN_AGENTS[name]
    return {
        "name": name,
        "source": "builtin",
        "overridden": False,
        "description": b["description"],
        "model": b["model"],
        "tools": list(b["tools"]),
        "max_iterations": b["max_iterations"],
        "timeout_seconds": b["timeout_seconds"],
        "prompt_template": b["prompt"],
        # Builtins declare their contract explicitly (the tested list);
        # stored agents derive theirs from the template.
        "parameters": list(b["parameters"]),
        "hooks": b.get("hooks", {}),
        "updated_at": None,
    }


def _stored_detail(row: AgentRow, *, overrides_builtin: bool) -> dict[str, Any]:
    return {
        "name": row.name,
        "source": "stored",
        "overridden": overrides_builtin,
        "description": row.description,
        "model": row.model,
        "tools": list(row.tools),
        "max_iterations": row.max_iterations,
        "timeout_seconds": row.timeout_seconds,
        "prompt_template": row.prompt_template,
        "parameters": derive_parameters(row.prompt_template),
        "hooks": row.hooks,
        "updated_at": row.updated_at.isoformat(),
    }


# Declared before /agents/{name} so "catalog" never matches as a name.
@router.get("/agents/catalog")
async def agents_catalog() -> dict[str, Any]:
    """Valid tool + hook-handler names for the agent editor."""

    def _kind(full_name: str) -> Literal["recorder", "tool"]:
        return "recorder" if full_name in RECORDER_BEHAVIOR else "tool"

    tools = [
        {"name": n, "kind": "native", "description": _NATIVE_TOOL_BLURBS.get(n, "")}
        for n in sorted(NATIVE_TOOL_NAMES)
    ] + [
        {"name": n, "kind": _kind(n), "description": TOOL_DESCRIPTIONS.get(n, "")}
        for n in sorted(TOOL_MODELS)
    ]
    return {"tools": tools, "handlers": sorted(HANDLER_REGISTRY)}


@router.get("/actions")
async def list_actions(request: Request) -> dict[str, Any]:
    """The action catalog for the workflow editor's action picker."""
    if request.app.state.mode == "serve":
        from ..core.workflow.actions import ActionRegistry
        from ..core.workflow.builtin_actions import register_builtin_actions

        registry = ActionRegistry()
        register_builtin_actions(registry)
    else:
        registry = request.app.state.runtime.registry
    return {
        "actions": [
            {
                "name": n,
                "description": registry.get(n).description,
                "idempotent": registry.get(n).idempotent,
            }
            for n in registry.names()
        ]
    }


@router.get("/agents")
async def list_agents(request: Request) -> dict[str, Any]:
    store = store_for(request)
    stored = {row.name: row for row in await store.list_agents()}
    agents: list[dict[str, Any]] = []
    for name, row in stored.items():
        agents.append(
            {
                "name": name,
                "source": "stored",
                "overridden": name in BUILTIN_AGENTS,
                "description": row.description,
                "model": row.model,
                "tools": list(row.tools),
                "updated_at": row.updated_at.isoformat(),
            }
        )
    for name, b in BUILTIN_AGENTS.items():
        if name in stored:
            continue
        agents.append(
            {
                "name": name,
                "source": "builtin",
                "overridden": False,
                "description": b["description"],
                "model": b["model"],
                "tools": list(b["tools"]),
                "updated_at": None,
            }
        )
    agents.sort(key=lambda a: a["name"])
    return {"agents": agents}


@router.get("/agents/{name}")
async def get_agent(request: Request, name: str) -> dict[str, Any]:
    row = await store_for(request).get_agent(name)
    if row is not None:
        return _stored_detail(row, overrides_builtin=name in BUILTIN_AGENTS)
    if name in BUILTIN_AGENTS:
        return _builtin_detail(name)
    raise HTTPException(status_code=404, detail=f"unknown agent {name!r}")


def _llm_defaults(request: Request) -> LLMConfig:
    """The operator's configured LLM call-budget defaults where a
    config object is reachable (web mode); otherwise an unconfigured
    ``LLMConfig()`` — serve mode builds a fresh per-tenant config per
    request/run, so there is no single one to read here."""
    runtime = getattr(request.app.state, "runtime", None)
    config = getattr(runtime, "config", None)
    return config.llm if config is not None else LLMConfig()


@router.put("/agents/{name}")
async def put_agent(request: Request, name: str, body: PutAgentRequest) -> dict[str, Any]:
    """Upsert a custom agent, or customize a builtin in place (the
    stored row shadows it; DELETE reverts)."""
    errors = _validate_put(name, body)
    if errors:
        raise HTTPException(
            status_code=422,
            detail={
                "errors": [f"{e['field']}: {e['msg']}" for e in errors],
                "errors_structured": errors,
            },
        )
    store = store_for(request)
    # M3: never persist an omitted cap as NULL — a stored agent with no
    # max_iterations/timeout_seconds used to reach the drivers as an
    # unbounded stage (SDK max_turns=None) or fall on whatever
    # constructor default happened to be wired in. Filling the operator
    # default in explicitly here means the stored row is always the
    # complete, authoritative spec agent_dict_from_row/AgentSpec expect.
    llm_defaults = _llm_defaults(request)
    await store.put_agent(
        name,
        description=body.description,
        prompt_template=body.prompt_template,
        model=body.model,
        tools=body.tools,
        max_iterations=(
            body.max_iterations
            if body.max_iterations is not None
            else llm_defaults.default_max_iterations
        ),
        timeout_seconds=(
            body.timeout_seconds
            if body.timeout_seconds is not None
            else llm_defaults.default_timeout_seconds
        ),
        hooks={
            event: [ref.model_dump(exclude_none=True) for ref in refs]
            for event, refs in body.hooks.items()
        },
    )
    row = await store.get_agent(name)
    assert row is not None  # just written
    return _stored_detail(row, overrides_builtin=name in BUILTIN_AGENTS)


@router.delete("/agents/{name}", status_code=204)
async def delete_agent(request: Request, name: str) -> Response:
    """Delete a stored agent. Deleting the stored shadow of a builtin
    reverts to the builtin; pure builtins cannot be deleted."""
    deleted = await store_for(request).delete_agent(name)
    if deleted:
        return Response(status_code=204)
    if name in BUILTIN_AGENTS:
        raise HTTPException(
            status_code=403,
            detail=f"{name!r} is a builtin — customize it (PUT) or fork it; "
            "builtins cannot be deleted",
        )
    raise HTTPException(status_code=404, detail=f"unknown agent {name!r}")
