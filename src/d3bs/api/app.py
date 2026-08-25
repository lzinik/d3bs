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
from collections.abc import AsyncIterator, Callable
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from fastapi import Depends, FastAPI, Request

from ..core.log import log_event
from ..core.workflow.scheduler import WakeScheduler
from ..workflow_runtime import WorkflowRuntime, build_runtime, resolve_config_lenient
from . import connectors, runs, workflows
from .auth import load_or_create_token, require_token
from .events import EventBus, install_handler, remove_handler

_log = logging.getLogger(__name__)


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
) -> FastAPI:
    """Build the app. ``runtime_builder`` is the test seam (mirrors the
    CLI's ``_build_workflow_runtime`` injection in the CLI tests)."""

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if runtime_builder is not None:
            runtime = runtime_builder()
        else:
            config = resolve_config_lenient(config_path=config_path)
            runtime = build_runtime(
                config, db_path=db_path, overrides_dir=overrides_dir
            )
        app.state.runtime = runtime
        app.state.token = token if token is not None else load_or_create_token()
        app.state.run_tasks = {}
        bus = EventBus()
        app.state.bus = bus
        handler = install_handler(bus, asyncio.get_running_loop())

        scheduler = WakeScheduler(store=runtime.store, engine=runtime.engine)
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

    app = FastAPI(title="d3bs", version=_version(), lifespan=lifespan)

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

    @app.get("/api/health")
    async def health(request: Request) -> dict[str, str]:
        task: asyncio.Task[None] | None = getattr(
            request.app.state, "scheduler_task", None
        )
        scheduler = "running" if task is not None and not task.done() else "stopped"
        return {"status": "ok", "version": _version(), "scheduler": scheduler}

    @app.get("/api/me", dependencies=[Depends(require_token)])
    async def me() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/api/stats", dependencies=[Depends(require_token)])
    async def stats(request: Request) -> dict[str, object]:
        counts = await request.app.state.runtime.store.run_status_counts()
        return {"runs_by_status": counts, "total": sum(counts.values())}

    app.include_router(runs.router, prefix="/api")
    app.include_router(workflows.router, prefix="/api")
    app.include_router(connectors.router, prefix="/api")
    return app
