"""Per-tenant webhook ingress: ``POST /webhooks/{provider}/{tenant_token}``.

The June doc's load-bearing import (§7 bullet 5): the tenant is
resolved from the URL token FIRST, that tenant's secret selected from
the credential store (audited), and only then is the signature checked.
A missing/empty stored secret → 401 **without ever computing an HMAC**
— the legacy fail-secure property, per tenant. Verified deliveries are
matched against the tenant's ``webhook_bindings`` projection and
enqueued once per bound workflow (per-tenant idempotent on the
delivery id).

github: ``X-Hub-Signature-256`` HMAC-SHA256 (same scheme as Jira's —
``verify_jira_signature`` is reused verbatim). gitlab:
``X-Gitlab-Token`` constant-time equality. jira: HMAC via the legacy
helper.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from ..core.log import log_event
from ..core.webhooks.gitlab_handler import GitLabTokenError, verify_gitlab_token
from ..core.webhooks.jira_handler import JiraSignatureError, verify_jira_signature
from ..core.workflow.work_queue import QueueEvent

_log = logging.getLogger(__name__)

router = APIRouter()

PROVIDERS = ("github", "gitlab", "jira")

#: Header carrying the provider's delivery id (idempotency source).
DELIVERY_HEADERS = {
    "github": "X-GitHub-Delivery",
    "gitlab": "X-Gitlab-Event-UUID",
    "jira": "X-Atlassian-Webhook-Identifier",
}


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


@router.post("/webhooks/{provider}/{tenant_token}")
async def receive_webhook(
    request: Request, provider: str, tenant_token: str
) -> dict[str, Any]:
    if provider not in PROVIDERS:
        raise HTTPException(status_code=404, detail="unknown provider")
    if request.app.state.mode != "serve":
        raise HTTPException(status_code=404, detail="webhooks require hosted mode")

    # 1. Tenant from the URL token (constant-shape 404 on miss).
    pool = await request.app.state.base_store._pool()
    row = await pool.fetchrow(
        "SELECT tenant_id, status FROM tenants WHERE webhook_token = $1",
        tenant_token,
    )
    if row is None or row["status"] != "active":
        raise HTTPException(status_code=404, detail="unknown endpoint")
    tenant_id: str = row["tenant_id"]

    # 2. The tenant's secret — fail-secure: no secret, no HMAC, 401.
    secret = await request.app.state.cred_store.resolve(
        tenant_id, f"webhook.{provider}.secret", accessor="webhook"
    )
    if not secret:
        raise HTTPException(
            status_code=401, detail="no webhook secret configured for this provider"
        )

    # 3. Verify BEFORE parsing anything from the body.
    raw = await request.body()
    _verify(provider, request.headers, raw, secret)

    try:
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise ValueError("payload must be an object")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="invalid JSON payload") from exc

    # 4. Delivery id (header-first; body-hash fallback keeps dedup real
    #    instead of a uuid4 that would defeat it).
    delivery = request.headers.get(DELIVERY_HEADERS[provider]) or hashlib.sha256(
        raw
    ).hexdigest()
    event_type = _event_type(provider, request.headers, body)

    # 5. Bindings → one queue event per matched workflow.
    bindings = await pool.fetch(
        "SELECT workflow_name, events_json FROM webhook_bindings"
        " WHERE tenant_id = $1 AND provider = $2",
        tenant_id,
        provider,
    )
    matched = [
        b["workflow_name"]
        for b in bindings
        if not json.loads(b["events_json"]) or event_type in json.loads(b["events_json"])
    ]
    if not matched:
        # 2xx so providers don't disable the hook on unbound events.
        return {"status": "no_binding", "event_type": event_type}

    queued: list[str] = []
    duplicates: list[str] = []
    for workflow_name in matched:
        fresh = await request.app.state.queue.put(
            QueueEvent(
                tenant_id=tenant_id,
                event_id=f"{delivery}:{workflow_name}",
                payload={
                    "provider": provider,
                    "event_type": event_type,
                    "workflow_name": workflow_name,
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
        raise HTTPException(status_code=409, detail="duplicate delivery")
    return {"status": "queued", "workflows": queued, "duplicates": duplicates}
