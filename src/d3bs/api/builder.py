"""Builder API: describe → plan → generate a workflow; draft agent
instructions.

The builder runs on whatever LLM the caller's mode resolves to — the
web runtime's configured driver, or (serve) the tenant's BYO
credential with the platform-managed fallback — through the exact
StageRunner seam agent nodes use. A test seam
(``app.state.builder_stage_runner``) injects a scripted runner in CI.

Vendor-neutrality: this module imports ``d3bs.workflow_runtime`` and
``d3bs.tenant_runtime`` (both SDK-free and hosted-free at module
level — drivers and hosted imports are lazy inside functions) and
nothing from ``d3bs.hosted`` — the AST gate holds.

Metering v1: every builder LLM call emits a structured
``builder.llm_complete`` log event (purpose, llm_managed, token
counts). It deliberately does NOT write usage rows — ``usage_summary``
is derived from run executions, and builder calls have no run.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import AsyncIterator
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from ..agents import BUILTIN_AGENTS
from ..core.agent_loader import derive_parameters
from ..core.builder import BuilderContext, BuilderError, BuilderService
from ..core.builder_chat import chat_turn
from ..core.log import log_event
from ..core.toolcore import SessionTool
from ..workflows import list_templates
from .auth import require_token
from .runs import store_for

_log = logging.getLogger(__name__)

router = APIRouter(dependencies=[Depends(require_token)])

_FEWSHOT_TEMPLATES = ("pr_triage_hook", "ci_watch_diagnose")


class PlanRequest(BaseModel):
    description: str = Field(min_length=1, max_length=20_000)


class GenerateRequest(BaseModel):
    description: str = Field(min_length=1, max_length=20_000)
    plan: dict[str, Any] | None = None


class InstructionsAgentContext(BaseModel):
    name: str | None = None
    parameters: list[str] = Field(default_factory=list)
    tools: list[str] = Field(default_factory=list)
    current_instructions: str | None = None


class ChatMessage(BaseModel):
    role: str = Field(pattern="^(user|assistant)$")
    content: str = Field(max_length=20_000)


class ChatRequest(BaseModel):
    messages: list[ChatMessage] = Field(min_length=1, max_length=40)
    doc: dict[str, Any]


class InstructionsRequest(BaseModel):
    description: str = Field(min_length=1, max_length=20_000)
    agent: InstructionsAgentContext = Field(default_factory=InstructionsAgentContext)


async def _stage_runner_for(request: Request) -> tuple[Any, bool]:
    """(stage_runner, llm_managed) for this request's mode."""
    seam = getattr(request.app.state, "builder_stage_runner", None)
    if seam is not None:
        return seam, False
    from ..workflow_runtime import build_stage_runner

    if request.app.state.mode == "serve":
        from ..tenant_runtime import resolve_tenant_config

        principal = request.state.principal
        config, llm_managed = await resolve_tenant_config(
            principal.tenant_id,
            request.app.state.cred_store,
            accessor="serve:builder",
        )
        if llm_managed:
            await _refuse_if_quota_exhausted(request, str(principal.tenant_id))
        return build_stage_runner(config), llm_managed
    return build_stage_runner(request.app.state.runtime.config), False


async def _context_for(request: Request) -> BuilderContext:
    """The generation grounding: merged agents, actions, few-shots."""
    store = store_for(request)
    stored = {row.name: row for row in await store.list_agents()}
    agents: list[dict[str, Any]] = []
    for name, row in stored.items():
        agents.append(
            {
                "name": name,
                "description": row.description,
                "parameters": derive_parameters(row.prompt_template),
                "tools": list(row.tools),
            }
        )
    for name, b in BUILTIN_AGENTS.items():
        if name in stored:
            continue
        agents.append(
            {
                "name": name,
                "description": b["description"],
                "parameters": list(b["parameters"]),
                "tools": list(b["tools"]),
            }
        )

    if request.app.state.mode == "serve":
        from ..core.workflow.actions import ActionRegistry
        from ..core.workflow.builtin_actions import register_builtin_actions

        registry = ActionRegistry()
        register_builtin_actions(registry)
    else:
        registry = request.app.state.runtime.registry
    actions = [
        {
            "name": n,
            "description": registry.get(n).description,
            "idempotent": registry.get(n).idempotent,
        }
        for n in registry.names()
    ]

    templates = [
        (t["name"], t["yaml"])
        for t in list_templates()
        if t["name"] in _FEWSHOT_TEMPLATES
    ]
    return BuilderContext(agents=agents, actions=actions, templates=templates)


async def _service_for(request: Request) -> tuple[BuilderService, bool]:
    stage_runner, llm_managed = await _stage_runner_for(request)

    async def context_provider() -> BuilderContext:
        return await _context_for(request)

    return BuilderService(stage_runner, context_provider), llm_managed


async def _refuse_if_quota_exhausted(request: Request, tenant_id: str) -> None:
    """402 BEFORE any LLM call when the managed monthly quota is spent
    (checked only for calls resolve_tenant_config flagged managed)."""
    billing = getattr(request.app.state, "billing", None)
    if billing is None:
        return
    detail = await billing.quota_error_if_exhausted(tenant_id)
    if detail is not None:
        raise HTTPException(status_code=402, detail=detail)


async def _record_usage(
    request: Request,
    purpose: str,
    llm_managed: bool,
    usage: dict[str, Any] | None,
    *,
    partial: bool = False,
) -> None:
    """Persist the call to the usage_events ledger (serve mode only;
    the log event from _meter is unchanged). Never fails the request.

    ``partial=True`` (M5) records whatever the driver's ``usage_sink``
    had accumulated when a streaming client disconnected mid-turn —
    still real tokens, just less than a completed turn would have
    produced; see ``builder_chat_stream``."""
    billing = getattr(request.app.state, "billing", None)
    if billing is None:
        return
    usage = usage or {}
    try:
        await billing.record_event(
            str(request.state.principal.tenant_id),
            source="builder",
            purpose=purpose,
            llm_managed=llm_managed,
            input_tokens=int(usage.get("input_tokens", 0) or 0),
            output_tokens=int(usage.get("output_tokens", 0) or 0),
            partial=partial,
        )
    except Exception:  # ledger write must never break the response
        _log.exception("usage_events write failed")


def _meter(purpose: str, llm_managed: bool, usage: dict[str, Any] | None) -> None:
    usage = usage or {}
    log_event(
        _log,
        logging.INFO,
        "builder.llm_complete",
        purpose=purpose,
        llm_managed=llm_managed,
        token_input=usage.get("input_tokens", 0),
        token_output=usage.get("output_tokens", 0),
    )


@router.post("/builder/plan")
async def builder_plan(request: Request, body: PlanRequest) -> dict[str, Any]:
    service, llm_managed = await _service_for(request)
    try:
        result = await service.plan(body.description)
    except BuilderError as exc:
        # H4: `exc` can carry an upstream LLM error body (attacker-
        # controlled when the driver's base_url is tenant-supplied /
        # SSRF'd) — never put it in a response detail. Full text goes to
        # the server log behind a correlation id the operator can grep.
        correlation_id = uuid.uuid4().hex[:12]
        _log.error("builder plan failed [ref %s]: %s", correlation_id, exc)
        raise HTTPException(
            status_code=502,
            detail=f"builder failed: upstream LLM error [ref {correlation_id}]",
        ) from exc
    _meter("plan", llm_managed, result.get("token_usage"))
    await _record_usage(request, "plan", llm_managed, result.get("token_usage"))
    return result


@router.post("/builder/generate")
async def builder_generate(request: Request, body: GenerateRequest) -> dict[str, Any]:
    service, llm_managed = await _service_for(request)
    try:
        result = await service.generate(body.description, body.plan)
    except BuilderError as exc:
        # H4: see builder_plan's comment above.
        correlation_id = uuid.uuid4().hex[:12]
        _log.error("builder generate failed [ref %s]: %s", correlation_id, exc)
        raise HTTPException(
            status_code=502,
            detail=f"builder failed: upstream LLM error [ref {correlation_id}]",
        ) from exc
    _meter("generate", llm_managed, result.get("token_usage"))
    await _record_usage(request, "generate", llm_managed, result.get("token_usage"))
    return result


@router.post("/builder/instructions")
async def builder_instructions(
    request: Request, body: InstructionsRequest
) -> dict[str, Any]:
    service, llm_managed = await _service_for(request)
    try:
        result = await service.instructions(
            body.description,
            agent_name=body.agent.name,
            parameters=body.agent.parameters,
            tools=body.agent.tools,
            current_instructions=body.agent.current_instructions,
        )
    except BuilderError as exc:
        # H4: see builder_plan's comment above.
        correlation_id = uuid.uuid4().hex[:12]
        _log.error("builder instructions failed [ref %s]: %s", correlation_id, exc)
        raise HTTPException(
            status_code=502,
            detail=f"builder failed: upstream LLM error [ref {correlation_id}]",
        ) from exc
    _meter("instructions", llm_managed, result.get("token_usage"))
    await _record_usage(request, "instructions", llm_managed, result.get("token_usage"))
    return result


async def _runner_factory_for(request: Request) -> tuple[Any, bool]:
    """(runner_factory(extra_tools) -> StageRunner, llm_managed).

    The copilot needs a runner constructed WITH its session tools and
    with assistant text included (the prose IS the reply) — hence a
    factory rather than the plain runner `_stage_runner_for` returns.
    Test seam: ``app.state.builder_runner_factory`` receives the
    session-tool list so scripted tests can drive the tools directly.
    """
    seam = getattr(request.app.state, "builder_runner_factory", None)
    if seam is not None:
        return seam, False
    from ..workflow_runtime import build_stage_runner

    if request.app.state.mode == "serve":
        from ..tenant_runtime import resolve_tenant_config

        principal = request.state.principal
        config, llm_managed = await resolve_tenant_config(
            principal.tenant_id,
            request.app.state.cred_store,
            accessor="serve:builder",
        )
        if llm_managed:
            await _refuse_if_quota_exhausted(request, str(principal.tenant_id))
    else:
        config, llm_managed = request.app.state.runtime.config, False

    def factory(extra_tools: list[SessionTool]) -> Any:
        return build_stage_runner(
            config, extra_tools=list(extra_tools), include_assistant_text=True
        )

    return factory, llm_managed


@router.post("/builder/chat")
async def builder_chat(request: Request, body: ChatRequest) -> dict[str, Any]:
    """One copilot turn over the CURRENT (possibly unsaved) document.

    Always 200 once the turn ran: driver failures / turn-budget
    exhaustion are normalized into `error`/`budget_exhausted` fields
    with any applied mutations preserved — the editor must never lose
    an applied edit."""
    factory, llm_managed = await _runner_factory_for(request)
    ctx = await _context_for(request)
    usage_sink: dict[str, Any] = {}
    try:
        result = await chat_turn(
            factory,
            ctx,
            body.doc,
            [m.model_dump() for m in body.messages],
            usage_sink=usage_sink,
        )
    except asyncio.CancelledError:
        # M5: the request was cancelled (client disconnect / server
        # timeout) mid-turn — bill whatever the driver had accumulated
        # so far, flagged partial, then let the cancellation propagate
        # (never swallow it — the task must actually stop).
        await _record_usage(request, "chat", llm_managed, usage_sink, partial=True)
        raise
    _meter("chat", llm_managed, result.get("token_usage"))
    await _record_usage(request, "chat", llm_managed, result.get("token_usage"))
    return result


_HEARTBEAT_SECONDS = 15.0  # module-level so tests can shrink it


def _sse_frame(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


@router.post("/builder/chat/stream")
async def builder_chat_stream(request: Request, body: ChatRequest) -> StreamingResponse:
    """The chat turn as SSE: ``mutation`` frames while the model edits,
    then one ``result`` frame carrying the exact non-streaming response
    body — or an ``error`` frame if the turn machinery itself crashed.
    Pre-stream failures (auth, config) still raise real status codes."""
    factory, llm_managed = await _runner_factory_for(request)
    ctx = await _context_for(request)
    queue: asyncio.Queue[tuple[str, dict[str, Any]]] = asyncio.Queue()

    async def run_turn() -> None:
        usage_sink: dict[str, Any] = {}
        try:
            out = await chat_turn(
                factory,
                ctx,
                body.doc,
                [m.model_dump() for m in body.messages],
                on_mutation=lambda m: queue.put_nowait(("mutation", m)),
                usage_sink=usage_sink,
            )
        except asyncio.CancelledError:
            # M5: gen()'s finally cancels this task on client disconnect
            # (or the SSE loop giving up) — bill whatever the driver's
            # usage_sink had accumulated before cancellation instead of
            # silently losing it, flagged partial, then propagate the
            # cancellation (never swallow it — the task must stop).
            await _record_usage(request, "chat", llm_managed, usage_sink, partial=True)
            raise
        except Exception as exc:  # chat_turn contract says never; belt+braces
            _log.exception("chat stream turn crashed")
            queue.put_nowait(("error", {"detail": str(exc)}))
            return
        # metered on completion even if the client vanished before the
        # frame flushed.
        _meter("chat", llm_managed, out.get("token_usage"))
        await _record_usage(request, "chat", llm_managed, out.get("token_usage"))
        queue.put_nowait(("result", out))

    async def gen() -> AsyncIterator[str]:
        # created here so an unconsumed response never starts an LLM turn
        task = asyncio.create_task(run_turn())
        try:
            while True:
                try:
                    kind, payload = await asyncio.wait_for(
                        queue.get(), _HEARTBEAT_SECONDS
                    )
                except TimeoutError:
                    yield ": hb\n\n"
                    continue
                yield _sse_frame(kind, payload)
                if kind in ("result", "error"):
                    return
        finally:
            task.cancel()  # disconnect stops the turn; no-op when done

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"},
    )
