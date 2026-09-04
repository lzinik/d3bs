"""The web API application factory.

One long-lived ``WorkflowRuntime`` per process, built in the lifespan;
the ``WakeScheduler`` runs as an in-process background task, which makes
this process the single writer of the workflow DB — do not run
``d3bs workflow watch`` (or a second ``d3bs web``) alongside it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import AsyncIterator, Callable, Coroutine
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Literal

from fastapi import Depends, FastAPI, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.middleware.body_limit import RequestBodyLimitMiddleware

from ..agents import BUILTIN_AGENTS
from ..core import telemetry
from ..core.log import log_event
from ..core.workflow.engine import RunHandle
from ..core.workflow.scheduler import WakeScheduler
from ..workflow_runtime import WorkflowRuntime, build_runtime, resolve_config_lenient
from . import (
    agents,
    billing,
    builder,
    connectors,
    context,
    revisions,
    runs,
    schedules,
    tokens,
    webhooks_tenant,
    workflows,
)
from .auth import Principal, load_or_create_token, require_token
from .events import EventBus, install_handler, remove_handler
from .ratelimit import RateLimitMiddleware
from .tokens import TokenStore

_log = logging.getLogger(__name__)

#: M7: `request.body()` had no cap anywhere — a POST with a
#: multi-gigabyte body was read fully into memory before any handler
#: (webhook signature check included) got a chance to reject it.
#: `/webhooks/*` is unauthenticated until the signature check passes,
#: so it gets the tighter cap; `/api/*` gets a larger, operator-tunable
#: default (workflow YAML documents can be sizeable). Both are enforced
#: BEFORE a route reads the body — via Content-Length up front, and by
#: counting bytes as they stream in for chunked/lying requests.
_DEFAULT_MAX_BODY_BYTES = int(os.environ.get("D3BS_MAX_BODY_BYTES", 4 * 1024 * 1024))
_WEBHOOK_MAX_BODY_BYTES = int(
    os.environ.get("D3BS_WEBHOOK_MAX_BODY_BYTES", 2 * 1024 * 1024)
)


class _PathAwareBodyLimitMiddleware:
    """Per-path-prefix body-size cap, built on Starlette's own
    ``RequestBodyLimitMiddleware``.

    FastAPI's constructor does not forward ``max_body_size`` to
    Starlette (it lands unused in ``self.extra``), and a single
    app-wide limit can't give ``/webhooks/*`` a tighter cap than
    ``/api/*`` anyway. This wraps the same inner ASGI app twice — once
    per limit — and picks by ``scope["path"]`` at request time. Each
    ``RequestBodyLimitMiddleware`` instance is stateless between calls
    (its per-request bookkeeping lives in a fresh internal responder),
    so reusing the two wrapped instances across concurrent requests is
    safe.
    """

    def __init__(
        self,
        app: Any,
        *,
        default_limit: int,
        path_limits: tuple[tuple[str, int], ...] = (),
    ) -> None:
        self._default = RequestBodyLimitMiddleware(app, max_body_size=default_limit)
        self._overrides = [
            (prefix, RequestBodyLimitMiddleware(app, max_body_size=limit))
            for prefix, limit in path_limits
        ]

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            path = scope.get("path", "")
            for prefix, wrapped in self._overrides:
                if path.startswith(prefix):
                    await wrapped(scope, receive, send)
                    return
        await self._default(scope, receive, send)


_MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


class ApiRequestAttributionMiddleware:
    """PR 5.6: one structured ``api.request`` log line per mutating
    ``/api/*`` request — ``method, path, status, key_id, duration_ms``.
    Never the token, never a request/response body.

    Raw ASGI (not ``BaseHTTPMiddleware``), same reasoning as
    ``RateLimitMiddleware`` next to it: this app also serves SSE, which
    ``BaseHTTPMiddleware`` buffers oddly.

    ``key_id`` is read from ``scope["state"]["principal"]`` AFTER the
    wrapped app returns — no second ``Request``, no re-verifying the
    token. This works because Starlette's ``Request.state`` is a thin
    wrapper over ``scope["state"]`` (a plain dict shared by *every*
    layer touching this ``scope``, middleware and router alike): when
    ``require_token`` (api/auth.py) does ``request.state.principal =
    principal`` deep inside route dependency resolution, it's mutating
    the SAME dict this middleware still holds a reference to. If auth
    fails (401) or the request never reaches a route at all (e.g.
    rejected earlier by ``RateLimitMiddleware`` or the body-size limit),
    ``state`` simply has no ``"principal"`` key yet and ``key_id`` comes
    back ``None`` — still logged, just unattributed.
    """

    def __init__(self, app: Any) -> None:
        self._app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if (
            scope["type"] != "http"
            or scope.get("method") not in _MUTATING_METHODS
            or not scope.get("path", "").startswith("/api/")
        ):
            await self._app(scope, receive, send)
            return

        status_box: dict[str, int] = {}

        async def _send(message: Any) -> None:
            if message["type"] == "http.response.start":
                status_box["status"] = message["status"]
            await send(message)

        start = time.monotonic()
        try:
            await self._app(scope, receive, _send)
        finally:
            state = scope.get("state") or {}
            principal = state.get("principal")
            log_event(
                _log,
                logging.INFO,
                "api.request",
                method=scope.get("method"),
                path=scope.get("path"),
                status=status_box.get("status"),
                key_id=getattr(principal, "key_id", None),
                duration_ms=round((time.monotonic() - start) * 1000, 2),
            )


def _version() -> str:
    try:
        return version("d3bs")
    except PackageNotFoundError:  # editable/odd installs
        return "unknown"


def create_app(
    *,
    config_path: Path | None = None,
    db_path: Path | None = None,
    overrides_dir: Path | None = None,
    runtime_builder: Callable[[], WorkflowRuntime] | None = None,
    token: str | None = None,
    mode: Literal["web", "serve"] = "web",
    db_url: str | None = None,
) -> FastAPI:
    """Build the app.

    ``mode="web"`` (default): the Phase-4 self-hosted contract — SQLite,
    in-process engine + WakeScheduler, single file token.
    ``mode="serve"`` (hosted): Postgres via ``db_url``, tenant API keys,
    per-request tenant-scoped stores; drives nothing (workers claim).
    ``runtime_builder`` stays the web-mode test seam.
    """

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if mode == "serve":
            async with _serve_lifespan(app):
                yield
            return
        if runtime_builder is not None:
            runtime = runtime_builder()
        else:
            config = resolve_config_lenient(config_path=config_path)
            runtime = build_runtime(
                config, db_path=db_path, overrides_dir=overrides_dir
            )
        app.state.runtime = runtime
        app.state.token = token if token is not None else load_or_create_token()
        # PR 5.6: named, revocable tokens over a SEPARATE 0600 sqlite
        # file (never the workflow DB) — see api/tokens.py. Built here,
        # not lazily on first use, so its constructor's file-permission
        # setup runs once at startup, same as `load_or_create_token()`
        # just above.
        app.state.token_store = TokenStore()
        app.state.run_tasks = {}
        from ..core.log import register_known_secrets
        from ..core.secret_scrubber import SecretRedactor
        from .auth import web_token_known_secrets

        # M8: every credential this process holds — provider tokens, the
        # LLM key, and the web bearer token itself — is a known literal.
        known = [
            secret
            for p in runtime.config.providers.values()
            if (secret := (p.auth.token or p.auth.password))
        ]
        if runtime.config.llm.api_key:
            known.append(runtime.config.llm.api_key)
        known.extend(web_token_known_secrets(app.state.token))
        app.state.redactor = SecretRedactor(known)
        register_known_secrets(known)
        bus = EventBus()
        app.state.bus = bus
        handler = install_handler(bus, asyncio.get_running_loop(), app.state.redactor)

        def _spawn_scheduler_resume(
            run_id: str, coro: Coroutine[Any, Any, RunHandle]
        ) -> asyncio.Task[RunHandle]:
            # H10: register the scheduler's resume task in the SAME
            # run_tasks registry `spawn_run_task` (api/events.py) uses for
            # UI-triggered resumes, so `_is_live` (api/runs.py) sees it —
            # a concurrent `POST /runs/{id}/resume` then correctly 409s
            # instead of racing a second driver onto the same run. Unlike
            # `spawn_run_task`, this does NOT swallow the coroutine's
            # result/exception: the scheduler awaits the returned task
            # directly and needs the real `RunHandle` (or a
            # `WorkflowEngineError`/`RunBusyError` to log distinctly).
            task = asyncio.create_task(coro)
            app.state.run_tasks[run_id] = task
            task.add_done_callback(lambda _t: app.state.run_tasks.pop(run_id, None))
            return task

        scheduler = WakeScheduler(
            store=runtime.store,
            engine=runtime.engine,
            run_task_spawner=_spawn_scheduler_resume,
        )
        app.state.scheduler = scheduler
        scheduler_task = asyncio.create_task(scheduler.run_forever())
        app.state.scheduler_task = scheduler_task

        # Rows left 'running' by a previous process have no driving task
        # here; they are resumable from the UI (the `live` flag is false).
        zombies = await runtime.store.list_runs(status="running", limit=100)
        if zombies:
            log_event(
                _log,
                logging.WARNING,
                "api.orphaned_running_runs",
                run_ids=[r.run_id for r in zombies],
            )
        try:
            yield
        finally:
            scheduler_task.cancel()
            run_tasks = list(app.state.run_tasks.values())
            for task in run_tasks:
                task.cancel()
            await asyncio.gather(
                scheduler_task, *run_tasks, return_exceptions=True
            )
            remove_handler(handler)
            await runtime.aclose()
            app.state.token_store.close()

    @contextlib.asynccontextmanager
    async def _serve_lifespan(app: FastAPI) -> AsyncIterator[None]:
        from ..core.config import resolve_master_keys
        from ..hosted.store import PostgresWorkflowStore

        master_keys = resolve_master_keys()
        if not master_keys:
            raise RuntimeError(
                "serve mode requires D3BS_MASTER_KEYS (or D3BS_MASTER_KEY) — a "
                "Fernet key; generate with `python -c 'from cryptography.fernet "
                "import Fernet; print(Fernet.generate_key().decode())'`"
            )
        assert db_url is not None, "serve mode requires db_url"
        base_store = PostgresWorkflowStore(db_url)
        await base_store.init()
        app.state.base_store = base_store
        # PR 3.5: `base_store` implements `TenantDirectory` AND
        # `ClaimableStore` alongside `WorkflowStore` (see
        # `core/workflow/store_protocol.py`) — a separate attribute
        # only because `TenantDirectory` is the unscoped-tenant-lookup
        # half of the surface (`api/auth.py`, `api/webhooks_tenant.py`).
        app.state.tenant_directory = base_store
        # Every service below shares base_store's ONE cached pooled
        # connection — these factories keep the driver-level connection
        # object itself inside `hosted/`; `api/` never touches it
        # directly (see `hosted/store.py`'s "hosted service factories"
        # section).
        app.state.cred_store = await base_store.credential_store(master_keys)
        app.state.queue = await base_store.work_queue()
        app.state.context_store = await base_store.context_store()
        from ..hosted.embeddings import resolve_tenant_embeddings

        async def _embedder_for(tenant_id: str) -> object | None:
            emb = await resolve_tenant_embeddings(
                tenant_id, app.state.cred_store, accessor="serve:context"
            )
            if emb is None:
                return None
            billing = app.state.billing
            if emb.llm_managed and await billing.quota_error_if_exhausted(tenant_id):
                return None  # managed embeds skip softly over quota

            async def _sink(purpose: str, tokens: int) -> None:
                await billing.record_event(
                    tenant_id,
                    source="embeddings",
                    purpose=purpose,
                    llm_managed=emb.llm_managed,
                    input_tokens=tokens,
                    output_tokens=0,
                )

            emb.set_usage_sink(_sink)
            return emb

        app.state.context_embedder_factory = _embedder_for
        app.state.billing = await base_store.billing_service()
        app.state.runtime = None  # no in-process engine: workers drive runs
        app.state.run_tasks = {}
        app.state.principal_cache = {}
        from ..core.log import register_known_secrets
        from ..core.secret_scrubber import SecretRedactor

        # M8: every Fernet master key is a process-held credential too —
        # register all of them (old + new, mid-rotation) even though
        # most secrets here are per-tenant. Per-tenant known-literal
        # scrubbing happens at write time in the worker (which resolves
        # the tenant's creds — see hosted/worker.py); `_redactor_for`
        # (api/runs.py) additionally builds a short-lived tenant-scoped
        # redactor for the read path (belt and braces), cached in
        # `tenant_redactor_cache` below.
        app.state.redactor = SecretRedactor(master_keys)
        app.state.tenant_redactor_cache = {}
        register_known_secrets(master_keys)
        bus = EventBus()
        app.state.bus = bus
        from ..hosted.notify import NotifyRelay

        # M15: `store=base_store` lets a LISTEN reconnect push fresh
        # snapshots to any run with a live local subscriber — see
        # NotifyRelay's docstring.
        relay = NotifyRelay(db_url, bus, store=base_store)
        app.state.relay = relay
        relay_task = asyncio.create_task(relay.run())
        try:
            yield
        finally:
            relay_task.cancel()
            await asyncio.gather(relay_task, return_exceptions=True)
            await base_store.close()

    # L5: OpenAPI/Swagger/ReDoc were unauthenticated in both modes. Serve
    # mode is the multi-tenant hosted one — the full route/schema map is
    # real reconnaissance value to an anonymous caller — so it's off
    # there by default. Web mode keeps docs on: it's single-tenant,
    # loopback-bound by default (`d3bs web`'s own contract), and the
    # docs are useful during local/self-hosted development; unlike
    # `serve`, disabling it would be a surprising regression for the
    # audience that actually uses them.
    docs_kwargs: dict[str, Any] = (
        {"docs_url": None, "redoc_url": None, "openapi_url": None}
        if mode == "serve"
        else {}
    )
    app = FastAPI(title="d3bs", version=_version(), lifespan=lifespan, **docs_kwargs)
    app.state.mode = mode

    allow_origin = os.environ.get("D3BS_WEB_ALLOW_ORIGIN")
    if allow_origin:
        # Normally unused: the Next.js dev server proxies /api same-origin.
        # Escape hatch for driving the API from another origin directly.
        from fastapi.middleware.cors import CORSMiddleware

        app.add_middleware(
            CORSMiddleware,
            allow_origins=[allow_origin],
            allow_methods=["*"],
            allow_headers=["Authorization", "Content-Type"],
        )

    # Added last so it wraps everything else (CORS included) — a
    # malicious body should never even reach a route or another
    # middleware's logic. Applies in both modes.
    app.add_middleware(
        _PathAwareBodyLimitMiddleware,
        default_limit=_DEFAULT_MAX_BODY_BYTES,
        path_limits=(("/webhooks/", _WEBHOOK_MAX_BODY_BYTES),),
    )
    # Phase 4 (plan §5, §3 item 10): token-bucket rate limiting on
    # /api/*, added LAST so it wraps everything else including the
    # body-limit middleware above — a rate-limited request is rejected
    # before this process spends any effort on it, body included. Both
    # modes get it; in `d3bs web` there is exactly one credential (the
    # file token) so it is effectively off — see ratelimit.py's docstring.
    app.add_middleware(RateLimitMiddleware)
    # PR 5.6: added LAST so it wraps everything above too — a request
    # rejected by the rate limiter or the body-size cap still gets an
    # `api.request` line (unattributed: `key_id` is None, since auth
    # never ran). See ApiRequestAttributionMiddleware's docstring.
    app.add_middleware(ApiRequestAttributionMiddleware)

    @app.get("/api/health")
    async def health(request: Request) -> dict[str, str]:
        if request.app.state.mode == "serve":
            relay = getattr(request.app.state, "relay", None)
            return {
                "status": "ok",
                "version": _version(),
                "mode": "serve",
                "relay": "connected" if relay is not None and relay.connected else "connecting",
            }
        task: asyncio.Task[None] | None = getattr(
            request.app.state, "scheduler_task", None
        )
        scheduler = "running" if task is not None and not task.done() else "stopped"
        return {"status": "ok", "version": _version(), "scheduler": scheduler}

    @app.get("/api/me")
    async def me(principal: Principal = Depends(require_token)) -> dict[str, object]:
        return {
            "ok": True,
            "tenant": {"id": principal.tenant_id, "name": principal.tenant_name},
        }

    @app.get("/api/stats", dependencies=[Depends(require_token)])
    async def stats(request: Request) -> dict[str, object]:
        store = runs.store_for(request)
        counts = await store.run_status_counts()
        stored = await store.list_agents()
        # roster semantics, matching /api/agents: stored ∪ builtins,
        # an overriding stored agent counted once.
        agents = len({row.name for row in stored} | set(BUILTIN_AGENTS))
        return {
            "runs_by_status": counts,
            "total": sum(counts.values()),
            "agents": agents,
        }

    @app.get("/api/usage", dependencies=[Depends(require_token)])
    async def usage(
        request: Request, since: str | None = None, until: str | None = None
    ) -> dict[str, object]:
        from datetime import UTC, datetime, timedelta

        from fastapi import HTTPException

        try:
            until_dt = (
                datetime.fromisoformat(until) if until else datetime.now(UTC)
            )
            since_dt = (
                datetime.fromisoformat(since)
                if since
                else until_dt - timedelta(days=30)
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422, detail=f"invalid timestamp: {exc}"
            ) from exc
        if since_dt.tzinfo is None or until_dt.tzinfo is None:
            raise HTTPException(
                status_code=422, detail="timestamps must carry a timezone"
            )
        if until_dt <= since_dt or (until_dt - since_dt).days > 366:
            raise HTTPException(
                status_code=422, detail="window must be positive and at most 366 days"
            )
        summary = await runs.store_for(request).usage_summary(
            since=since_dt, until=until_dt
        )
        return {
            "since": since_dt.isoformat(),
            "until": until_dt.isoformat(),
            **summary,
        }

    _metrics_bearer = HTTPBearer(auto_error=False)

    @app.get("/metrics")
    async def metrics(
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(_metrics_bearer),
    ) -> Response:
        """Phase 4 (plan §5, §3 item 9): Prometheus text exposition
        format via `prometheus_client` when installed, else 501 with a
        clear body. Bearer-protected by the SAME auth as `/api/*`
        (simplest option per the plan — an operator token/separate port
        would need more machinery) unless `D3BS_METRICS_PUBLIC=1`, for
        scraping from a private network with no credential to hand a
        scraper.
        """
        if os.environ.get("D3BS_METRICS_PUBLIC") != "1":
            await require_token(request, credentials)
        # Computed at scrape time from the SAME registry every route
        # already spawns/reaps run tasks in (`run_tasks` — see the
        # lifespan above and api/runs.py's `spawn_run_task`), so this
        # never needs its own increment/decrement bookkeeping to drift
        # out of sync. Always 0 in `serve` mode: that API process never
        # drives runs itself (workers do) — see `d3bs_worker_active_drives`.
        run_tasks = getattr(request.app.state, "run_tasks", None) or {}
        telemetry.gauge("d3bs_active_runs").set(len(run_tasks))
        rendered = telemetry.render_prometheus_metrics()
        if rendered is None:
            return Response(
                content=(
                    "prometheus_client is not installed on this process; "
                    "install the d3bs[metrics] extra to expose /metrics"
                ),
                status_code=501,
                media_type="text/plain",
            )
        body, content_type = rendered
        return Response(content=body, media_type=content_type)

    app.include_router(runs.router, prefix="/api")
    app.include_router(agents.router, prefix="/api")
    app.include_router(builder.router, prefix="/api")
    app.include_router(billing.router, prefix="/api")
    app.include_router(workflows.router, prefix="/api")
    app.include_router(revisions.router, prefix="/api")
    app.include_router(schedules.router, prefix="/api")
    app.include_router(connectors.router, prefix="/api")
    app.include_router(context.router, prefix="/api")
    if mode != "serve":
        # PR 5.6: named tokens are a `d3bs web` (self-hosted) concept —
        # serve mode has its own `d3bs tenant key-issue/key-revoke`
        # (hosted/tenants.py). Never registered at all in serve mode,
        # same pattern as `docs_kwargs` above for /docs and /openapi.json
        # — see api/tokens.py's own module comment for why (in short: a
        # route that doesn't exist 404s without a dependency needing to
        # say so, and stays invisible to
        # test_serve_security_matrix.py's route-discovery invariant).
        app.include_router(tokens.router, prefix="/api")
    # Webhook ingress authenticates by tenant token + signature, not by
    # API key — mounted un-prefixed (providers POST /webhooks/...).
    app.include_router(webhooks_tenant.router)
    return app
