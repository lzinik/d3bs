"""Per-tenant webhook ingress: ``POST /webhooks/{provider}/{tenant_token}``.

Order of operations (M6, M7 — tightened from the June doc's original
"resolve tenant, resolve secret audited, then verify"): the tenant is
resolved from the URL token first (cheap, indexed), a per-token failure
rate limit is checked, the body is read (capped by the global
body-size middleware in ``app.py`` — 2 MB for this route), the tenant's
secret is resolved WITHOUT writing an audit row (``audit=False`` — see
``hosted/secrets.py``), and only then is the signature checked. A
missing/empty stored secret → 401 **without ever computing an HMAC** —
the legacy fail-secure property, per tenant. An audit row is written
explicitly, once, only after a signature actually verifies
(``audit_verified``) — so ``credential_access_audit`` still proves
"this tenant's secret was used to accept a delivery", but an anonymous
POST storm against a guessed/leaked token URL no longer fills it for
free (M7), and each failure counts against that token's rate limit.

Verified deliveries are matched against the tenant's
``webhook_bindings`` projection and enqueued once per bound workflow.
The idempotency key is ``sha256(raw_body):{workflow_name}`` (M6) — the
provider's delivery-id header is unsigned (GitHub/Jira's HMAC covers
only the body; GitLab's token covers nothing at all) and previously
formed part of the key, so a captured valid delivery replayed with a
fresh header value created a new run every time. The header is now
stored as advisory metadata on the queued event only. Jira additionally
carries a body `timestamp` field the HMAC *does* cover; deliveries
older than a window are rejected as stale replays. GitHub and GitLab
send nothing equivalent — documented, not implemented, for those two.

github: ``X-Hub-Signature-256`` HMAC-SHA256 (same scheme as Jira's —
``verify_jira_signature`` is reused verbatim). gitlab:
``X-Gitlab-Token`` constant-time equality. jira: HMAC via the legacy
helper.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from typing import Any

from fastapi import APIRouter, FastAPI, HTTPException, Request

from ..core import telemetry
from ..core.log import log_event
from ..core.webhooks.gitlab_handler import GitLabTokenError, verify_gitlab_token
from ..core.webhooks.jira_handler import JiraSignatureError, verify_jira_signature
from ..core.workflow.work_queue import QueueEvent

_log = logging.getLogger(__name__)

router = APIRouter()

PROVIDERS = ("github", "gitlab", "jira")

#: Header carrying the provider's delivery id — advisory only now (M6);
#: never part of the idempotency key.
DELIVERY_HEADERS = {
    "github": "X-GitHub-Delivery",
    "gitlab": "X-Gitlab-Event-UUID",
    "jira": "X-Atlassian-Webhook-Identifier",
}

#: M7: failed-signature attempts per tenant_token, in-process only.
#: Documented as such rather than solved: a fleet of API pods each
#: enforce their own 30/min independently, so the effective ceiling
#: under `serve` scales with pod count. Closing that needs a shared
#: counter (Postgres/Redis) — out of scope here.
_RATE_LIMIT_MAX_FAILURES = int(os.environ.get("D3BS_WEBHOOK_RATE_LIMIT", 30))
_RATE_LIMIT_WINDOW_SECONDS = float(
    os.environ.get("D3BS_WEBHOOK_RATE_LIMIT_WINDOW_SECONDS", 60.0)
)

#: Jira sends a signed `timestamp` (epoch ms) in the body; GitHub and
#: GitLab send nothing the signature/token covers that could serve the
#: same purpose, so replay-by-age is Jira-only (documented above).
_JIRA_MAX_AGE_SECONDS = float(os.environ.get("D3BS_JIRA_WEBHOOK_MAX_AGE_SECONDS", 300))


class _TokenRateLimiter:
    """Sliding-window failure counter, keyed by the URL's tenant token.

    Not shared across processes/pods — see the module docstring and
    docs/hosted.md.
    """

    def __init__(
        self,
        *,
        limit: int = _RATE_LIMIT_MAX_FAILURES,
        window_seconds: float = _RATE_LIMIT_WINDOW_SECONDS,
    ) -> None:
        self._limit = limit
        self._window = window_seconds
        self._failures: dict[str, list[float]] = {}

    def _prune(self, token: str) -> list[float]:
        bucket = self._failures.get(token)
        if not bucket:
            return []
        cutoff = time.monotonic() - self._window
        while bucket and bucket[0] < cutoff:
            bucket.pop(0)
        if not bucket:
            self._failures.pop(token, None)
        return bucket

    def is_limited(self, token: str) -> bool:
        return len(self._prune(token)) >= self._limit

    def record_failure(self, token: str) -> None:
        bucket = self._failures.setdefault(token, [])
        bucket.append(time.monotonic())
        self._prune(token)

    def clear(self, token: str) -> None:
        self._failures.pop(token, None)


def _count(provider: str, outcome: str) -> None:
    telemetry.counter("d3bs_webhook_deliveries_total").add(1, provider=provider, outcome=outcome)


def _rate_limiter(app: FastAPI) -> _TokenRateLimiter:
    limiter = getattr(app.state, "webhook_rate_limiter", None)
    if limiter is None:
        # Read the env vars here, not via mutable default arguments —
        # those are evaluated once at import time, before an operator's
        # (or a test's) environment is necessarily in place.
        limiter = _TokenRateLimiter(
            limit=int(os.environ.get("D3BS_WEBHOOK_RATE_LIMIT", _RATE_LIMIT_MAX_FAILURES)),
            window_seconds=float(
                os.environ.get(
                    "D3BS_WEBHOOK_RATE_LIMIT_WINDOW_SECONDS", _RATE_LIMIT_WINDOW_SECONDS
                )
            ),
        )
        app.state.webhook_rate_limiter = limiter
    return limiter


def _event_type(provider: str, headers: Any, body: dict[str, Any]) -> str:
    if provider == "github":
        base = headers.get("X-GitHub-Event", "unknown")
        action = body.get("action")
        return f"{base}.{action}" if action else base
    if provider == "gitlab":
        return str(body.get("event_type") or body.get("object_kind") or "unknown")
    return str(body.get("webhookEvent", "unknown"))


def _verify(provider: str, request_headers: Any, raw: bytes, secret: str) -> None:
    try:
        if provider == "gitlab":
            verify_gitlab_token(request_headers.get("X-Gitlab-Token", ""), secret)
        else:  # github + jira share the sha256= HMAC scheme
            verify_jira_signature(
                raw, request_headers.get("X-Hub-Signature-256", ""), secret
            )
    except (JiraSignatureError, GitLabTokenError) as exc:
        raise HTTPException(status_code=401, detail="signature verification failed") from exc


def _check_jira_freshness(body: dict[str, Any]) -> None:
    """Reject a Jira delivery whose signed `timestamp` is older than
    the allowed window — closes the replay gap M6 left for Jira
    specifically (GitHub/GitLab carry no signed/body timestamp to
    check against; see the module docstring)."""
    ts = body.get("timestamp")
    if ts is None:
        return
    try:
        ts_seconds = float(ts) / 1000.0  # Jira sends epoch milliseconds
    except (TypeError, ValueError):
        return
    if time.time() - ts_seconds > _JIRA_MAX_AGE_SECONDS:
        raise HTTPException(
            status_code=400, detail="stale delivery: timestamp outside allowed window"
        )


@router.post("/webhooks/{provider}/{tenant_token}")
async def receive_webhook(
    request: Request, provider: str, tenant_token: str
) -> dict[str, Any]:
    if provider not in PROVIDERS:
        _count("unknown", "unknown_provider")
        raise HTTPException(status_code=404, detail="unknown provider")
    if request.app.state.mode != "serve":
        _count(provider, "not_hosted")
        raise HTTPException(status_code=404, detail="webhooks require hosted mode")

    limiter = _rate_limiter(request.app)
    if limiter.is_limited(tenant_token):
        _count(provider, "rate_limited")
        raise HTTPException(
            status_code=429, detail="too many failed signature attempts"
        )

    # 1. Tenant from the URL token (constant-shape 404 on miss).
    directory = request.app.state.tenant_directory
    lookup = await directory.get_tenant_by_webhook_token(tenant_token)
    if lookup is None or lookup.status != "active":
        _count(provider, "unknown_tenant")
        raise HTTPException(status_code=404, detail="unknown endpoint")
    tenant_id: str = lookup.tenant_id

    # 2. The tenant's secret — fail-secure: no secret, no HMAC, 401.
    #    audit=False: this runs on every unauthenticated POST, hit or
    #    miss; a real audit row is written below, only once the
    #    signature actually verifies (M7).
    secret = await request.app.state.cred_store.resolve(
        tenant_id, f"webhook.{provider}.secret", accessor="webhook", audit=False
    )
    if not secret:
        limiter.record_failure(tenant_token)
        _count(provider, "no_secret")
        raise HTTPException(
            status_code=401, detail="no webhook secret configured for this provider"
        )

    # 3. Verify BEFORE parsing anything from the body. The body itself
    #    is already capped by the global body-size middleware.
    raw = await request.body()
    try:
        _verify(provider, request.headers, raw, secret)
    except HTTPException:
        limiter.record_failure(tenant_token)
        _count(provider, "bad_signature")
        raise

    # Verified — this is the one credential-access row this route
    # writes, and it always represents a real, successful use.
    await request.app.state.cred_store.audit_verified(
        tenant_id, f"webhook.{provider}.secret", accessor="webhook"
    )
    limiter.clear(tenant_token)

    try:
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise ValueError("payload must be an object")
    except ValueError as exc:
        _count(provider, "invalid_json")
        raise HTTPException(status_code=400, detail="invalid JSON payload") from exc

    if provider == "jira":
        try:
            _check_jira_freshness(body)
        except HTTPException:
            _count(provider, "stale")
            raise

    # 4. Idempotency key: sha256(raw body), not the unsigned delivery
    #    header (M6). The header is kept as advisory metadata only.
    body_hash = hashlib.sha256(raw).hexdigest()
    delivery_id = request.headers.get(DELIVERY_HEADERS[provider])
    event_type = _event_type(provider, request.headers, body)

    # 5. Bindings → one queue event per matched workflow.
    bindings = await request.app.state.base_store.list_webhook_bindings(tenant_id, provider)
    matched = [
        b.workflow_name for b in bindings if not b.events or event_type in b.events
    ]
    if not matched:
        # 2xx so providers don't disable the hook on unbound events.
        _count(provider, "no_binding")
        return {"status": "no_binding", "event_type": event_type}

    queued: list[str] = []
    duplicates: list[str] = []
    for workflow_name in matched:
        fresh = await request.app.state.queue.put(
            QueueEvent(
                tenant_id=tenant_id,
                event_id=f"{body_hash}:{workflow_name}",
                payload={
                    "provider": provider,
                    "event_type": event_type,
                    "workflow_name": workflow_name,
                    "delivery_id": delivery_id,
                    "body": body,
                },
            )
        )
        (queued if fresh else duplicates).append(workflow_name)

    log_event(
        _log,
        logging.INFO,
        "webhook.received",
        tenant_id=tenant_id,
        provider=provider,
        event_type=event_type,
        queued=len(queued),
        duplicates=len(duplicates),
    )
    if not queued:
        _count(provider, "duplicate")
        raise HTTPException(status_code=409, detail="duplicate delivery")
    _count(provider, "queued")
    return {"status": "queued", "workflows": queued, "duplicates": duplicates}
