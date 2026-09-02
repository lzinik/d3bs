"""d3bs daemon entry point.

Boots the FastAPI webhook server + asyncio worker pool, wires them together,
and handles SIGTERM/SIGINT for graceful shutdown.

Usage (from CLI or directly):
    await run_daemon(config, host="127.0.0.1", port=8080, workers=3)

`host` defaults to loopback-only. Accepting external webhooks needs either
a reverse proxy in front (see docs/deployment.md) or an explicit
`host="0.0.0.0"` from the caller.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import tempfile
from pathlib import Path

import uvicorn

from .core.config import DevflowConfig
from .core.idempotency import IdempotencyStore
from .core.queue import AsyncioEventQueue
from .core.session_store import SessionStore
from .core.webhooks.server import create_webhook_app
from .core.worker import WorkerPool

_log = logging.getLogger(__name__)


async def run_daemon(
    config: DevflowConfig,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    workers: int = 3,
    db_dir: Path | None = None,
) -> None:
    """Boot the webhook server + worker pool, handle SIGTERM/SIGINT.

    Parameters
    ----------
    config:
        Loaded DevflowConfig.
    host:
        Bind address for the HTTP server. Defaults to loopback-only; pass
        "0.0.0.0" (or front it with a reverse proxy) to accept external
        webhooks.
    port:
        TCP port for the HTTP server.
    workers:
        Number of concurrent pipeline workers.
    db_dir:
        Directory for SQLite databases. Defaults to a temp dir if None.
        In production, point at a persistent volume.
    """
    if db_dir is None:
        _tmp = tempfile.mkdtemp(prefix="d3bs-daemon-")
        db_dir = Path(_tmp)

    db_dir.mkdir(parents=True, exist_ok=True)

    idempotency = IdempotencyStore(db_dir / "idempotency.db")
    session_store = SessionStore(db_dir / "sessions.db")
    queue = AsyncioEventQueue(maxsize=1000)

    worker_pool = WorkerPool(
        queue=queue,
        config=config,
        concurrency=workers,
        session_store=session_store,
    )

    app = create_webhook_app(
        config=config,
        queue=queue,
        idempotency=idempotency,
        worker_pool=worker_pool,
    )

    uv_config = uvicorn.Config(
        app,
        host=host,
        port=port,
        log_level="info",
        lifespan="off",
    )
    server = uvicorn.Server(uv_config)

    # Suppress uvicorn's own signal handling — we manage shutdown ourselves.
    # install_signal_handlers exists at runtime on uvicorn.Server but is
    # missing from uvicorn's stubs in some versions.
    server.install_signal_handlers = lambda: None  # type: ignore[attr-defined]

    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def _signal_handler() -> None:
        _log.info("Shutdown signal received; initiating graceful stop...")
        shutdown_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _signal_handler)

    # Start workers
    await worker_pool.start()

    async def _run_server() -> None:
        await server.serve()

    server_task = asyncio.create_task(_run_server(), name="d3bs-uvicorn")
    _log.info("d3bs daemon started on %s:%d with %d workers", host, port, workers)

    # Wait for shutdown signal
    await shutdown_event.wait()

    _log.info("Graceful shutdown: stopping HTTP server...")
    server.should_exit = True

    # Drain queue + stop workers
    await worker_pool.stop()

    # Wait for the server task to finish
    try:
        await asyncio.wait_for(server_task, timeout=10.0)
    except (TimeoutError, asyncio.CancelledError):
        server_task.cancel()

    _log.info("d3bs daemon stopped.")
