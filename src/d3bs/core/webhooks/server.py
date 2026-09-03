"""FastAPI webhook server factory for d3bs daemon.

Creates a testable FastAPI app that:
  - POST /webhooks/jira  — parse, verify, dedup, enqueue
  - POST /webhooks/gitlab — same
  - GET  /health         — liveness probe
  - GET  /status         — queue depth + worker counts
"""

from __future__ import annotations

import hmac
import json
import logging
import os
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from ..config import DevflowConfig
from ..idempotency import IdempotencyStore
from ..queue import EventQueue
from . import PipelineEvent
from .gitlab_handler import (
    GitLabTokenError,
    GitLabWebhookError,
    parse_gitlab_webhook,
    verify_gitlab_token,
)
from .jira_handler import (
    JiraSignatureError,
    JiraWebhookError,
    parse_jira_webhook,
    verify_jira_signature,
)

_log = logging.getLogger(__name__)


class DaemonStartupError(RuntimeError):
    """Raised when the daemon cannot start safely (missing secret, etc.)."""


def _validate_webhook_secrets(config: DevflowConfig) -> None:
    """Refuse to start if a configured provider has an empty webhook_secret.

    With an empty Jira ``webhook_secret``, the HMAC verification computes
    ``HMAC(b"", payload)`` — which any attacker can also compute. That's a
    silent auth-bypass. Fail loudly instead.
    """
    for name in ("jira", "gitlab"):
        cfg = config.providers.get(name)
        if cfg is None:
            continue
        if not (getattr(cfg, "webhook_secret", "") or "").strip():
            raise DaemonStartupError(
                f"{name} provider is configured but webhook_secret is empty. "
                f"Set {name.upper()}_WEBHOOK_SECRET (or remove the provider) "
                f"before starting the daemon — empty secrets defeat the "
                f"signature/token check."
            )


def create_webhook_app(
    config: DevflowConfig,
    queue: EventQueue,
    idempotency: IdempotencyStore,
    *,
    worker_pool: Any = None,  # WorkerPool | None — avoid circular import
) -> FastAPI:
    """Build and return the FastAPI application.

    Parameters
    ----------
    config:
        Loaded DevflowConfig (used to read webhook_secret per provider).
    queue:
        Event queue to enqueue accepted events.
    idempotency:
        Dedup store.
    worker_pool:
        Optional WorkerPool reference for /status reporting.
    """
    # Fail-secure: never start with an empty webhook secret on a configured
    # provider — that's a silent auth bypass.
    _validate_webhook_secrets(config)

    app = FastAPI(title="d3bs daemon", version="0.0.1")

    # Attach state for access inside route handlers
    app.state.config = config
    app.state.queue = queue
    app.state.idempotency = idempotency
    app.state.worker_pool = worker_pool
    # Optional Bearer token guarding /status. Webhook endpoints are already
    # auth'd by per-provider HMAC/token. /health stays public so load
    # balancers and k8s probes can reach it without credentials.
    app.state.api_token = (os.environ.get("D3BS_DAEMON_API_TOKEN") or "").strip()

    # ----- /health -----------------------------------------------------------

    @app.get("/health")
    async def health(response: Response) -> dict:
        """Liveness + readiness combined.

        Returns 200 only when:
          - the HTTP server is up (implicit — we got here); AND
          - the worker pool has not been stopped; AND
          - all configured workers are still alive.

        Otherwise returns 503 with details so a load balancer / k8s probe
        rotates the instance out of service.
        """
        wp = app.state.worker_pool
        if wp is None:
            # No pool wired — used in unit tests. Treat as healthy.
            return {"status": "ok", "workers_live": 0, "workers_expected": 0}

        live = wp.live_workers() if hasattr(wp, "live_workers") else 0
        expected = wp.expected_workers if hasattr(wp, "expected_workers") else 0
        stopped = wp.stopped if hasattr(wp, "stopped") else False

        if stopped or live < expected:
            response.status_code = 503
            return {
                "status": "degraded",
                "workers_live": live,
                "workers_expected": expected,
                "stopped": stopped,
            }
        return {
            "status": "ok",
            "workers_live": live,
            "workers_expected": expected,
        }

    def _require_api_token(request: Request) -> Response | None:
        """Return a 401 Response if the request lacks a valid Bearer token.

        No-op when ``D3BS_DAEMON_API_TOKEN`` is unset — that's the dev /
        single-host operator default. Production deployments should set it
        and place the daemon behind a reverse proxy doing TLS termination.
        """
        expected = app.state.api_token
        if not expected:
            return None
        header = request.headers.get("Authorization", "")
        prefix = "Bearer "
        if not header.startswith(prefix) or not hmac.compare_digest(
            header[len(prefix):], expected
        ):
            return Response(
                content='{"error": "unauthorized"}',
                status_code=401,
                media_type="application/json",
            )
        return None

    # ----- /status -----------------------------------------------------------

    @app.get("/status")
    async def status(request: Request) -> Any:
        unauthorized = _require_api_token(request)
        if unauthorized is not None:
            return unauthorized
        q: EventQueue = app.state.queue
        wp = app.state.worker_pool
        counts: dict = {}
        if wp is not None and hasattr(wp, "status_counts"):
            counts = dict(wp.status_counts)
        workers = counts.get("running", 0)
        return {
            "queue_size": q.qsize(),
            "workers": workers,
            "completed": counts.get("completed", 0),
            "failed": counts.get("failed", 0),
        }

    # ----- /webhooks/jira ----------------------------------------------------

    @app.post("/webhooks/jira")
    async def webhook_jira(request: Request) -> Response:
        raw_body = await request.body()
        jira_cfg = app.state.config.providers.get("jira")
        secret = (jira_cfg.webhook_secret if jira_cfg else None) or ""
        signature_header = request.headers.get("X-Hub-Signature-256", "")

        # L4: verify the signature against the RAW bytes BEFORE parsing
        # any JSON out of an unauthenticated body — an attacker who
        # can't produce a valid signature should never learn anything
        # about how their payload was (mis)parsed.
        try:
            verify_jira_signature(raw_body, signature_header, secret)
        except JiraSignatureError as e:
            _log.warning("Jira signature error: %s", e)
            return JSONResponse(
                {"error": "unauthorized", "detail": str(e)}, status_code=401
            )

        try:
            payload: dict = json.loads(raw_body)
        except Exception:
            return JSONResponse({"error": "invalid JSON"}, status_code=400)

        # Derive repo info from gitlab config
        gitlab_cfg = app.state.config.providers.get("gitlab")
        repo_path = ""
        repo_host = ""
        if gitlab_cfg:
            from urllib.parse import urlparse
            parsed = urlparse(gitlab_cfg.url)
            repo_host = parsed.hostname or ""

        try:
            event = parse_jira_webhook(
                payload,
                webhook_secret=secret,
                signature_header=signature_header,
                payload_bytes=raw_body,
                event_id_header=request.headers.get("X-Atlassian-Webhook-Identifier"),
                repo_path=repo_path,
                repo_host=repo_host,
            )
        except JiraSignatureError as e:
            # Already verified above; kept for defense-in-depth only.
            _log.warning("Jira signature error: %s", e)
            return JSONResponse(
                {"error": "unauthorized", "detail": str(e)}, status_code=401
            )
        except JiraWebhookError as e:
            _log.info("Jira webhook parse/filter: %s", e)
            return JSONResponse(
                {"error": "bad_request", "detail": str(e)}, status_code=400
            )

        return await _dedup_and_enqueue(event, app.state.queue, app.state.idempotency)

    # ----- /webhooks/gitlab --------------------------------------------------

    @app.post("/webhooks/gitlab")
    async def webhook_gitlab(request: Request) -> Response:
        raw_body = await request.body()
        gitlab_cfg = app.state.config.providers.get("gitlab")
        secret = (gitlab_cfg.webhook_secret if gitlab_cfg else None) or ""
        token_header = request.headers.get("X-Gitlab-Token", "")

        # L4: verify BEFORE parsing JSON — same reasoning as Jira above.
        try:
            verify_gitlab_token(token_header, secret)
        except GitLabTokenError as e:
            _log.warning("GitLab token error: %s", e)
            return JSONResponse(
                {"error": "unauthorized", "detail": str(e)}, status_code=401
            )

        try:
            payload: dict = json.loads(raw_body)
        except Exception:
            return JSONResponse({"error": "invalid JSON"}, status_code=400)

        try:
            event = parse_gitlab_webhook(
                payload,
                webhook_secret=secret,
                token_header=token_header,
                event_id_header=request.headers.get("X-Gitlab-Event-UUID"),
            )
        except GitLabTokenError as e:
            # Already verified above; kept for defense-in-depth only.
            _log.warning("GitLab token error: %s", e)
            return JSONResponse(
                {"error": "unauthorized", "detail": str(e)}, status_code=401
            )
        except GitLabWebhookError as e:
            _log.info("GitLab webhook parse/filter: %s", e)
            return JSONResponse(
                {"error": "bad_request", "detail": str(e)}, status_code=400
            )

        return await _dedup_and_enqueue(event, app.state.queue, app.state.idempotency)

    return app


async def _dedup_and_enqueue(
    event: PipelineEvent,
    queue: EventQueue,
    idempotency: IdempotencyStore,
) -> Response:
    """Check idempotency, enqueue if new, return appropriate HTTP response."""
    is_new = await idempotency.check_and_mark(event.event_id)
    if not is_new:
        _log.info("Duplicate event %s; ignoring.", event.event_id)
        return JSONResponse(
            {"status": "duplicate", "event_id": event.event_id}, status_code=409
        )

    await queue.put(event)
    _log.info("Queued event %s (%s)", event.event_id, event.event_type)
    return JSONResponse({"status": "queued", "event_id": event.event_id}, status_code=200)
