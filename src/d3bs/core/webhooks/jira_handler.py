"""Jira webhook parser and verifier.

Verifies HMAC-SHA256 signature and parses issue events into PipelineEvent.

Expected headers:
  - X-Hub-Signature-256: sha256=<hex>
  - X-Atlassian-Webhook-Identifier: <uuid>
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import uuid

from . import PipelineEvent

_log = logging.getLogger(__name__)

# Jira event types we handle
_HANDLED_EVENTS = {"jira:issue_created", "jira:issue_updated", "jira:issue_assigned"}


class JiraWebhookError(Exception):
    """Raised on parse/validation errors."""


class JiraSignatureError(JiraWebhookError):
    """Raised when HMAC verification fails."""


def verify_jira_signature(payload_bytes: bytes, header: str, secret: str) -> None:
    """Verify X-Hub-Signature-256 header against the payload.

    Raises JiraSignatureError on mismatch.
    """
    if not header:
        raise JiraSignatureError("Missing X-Hub-Signature-256 header")
    if not header.startswith("sha256="):
        raise JiraSignatureError(
            f"Unexpected signature format: {header!r} (expected 'sha256=...')"
        )
    expected_hex = header[len("sha256="):]
    actual = hmac.new(secret.encode(), payload_bytes, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(actual, expected_hex):
        raise JiraSignatureError("HMAC-SHA256 signature mismatch")


def parse_jira_webhook(
    payload: dict,
    *,
    webhook_secret: str,
    signature_header: str,
    payload_bytes: bytes,
    event_id_header: str | None = None,
    label_filter: str = "d3bs",
    repo_path: str = "",
    repo_host: str = "",
) -> PipelineEvent:
    """Parse and verify a Jira webhook payload.

    Parameters
    ----------
    payload:
        Parsed JSON body.
    webhook_secret:
        Shared secret for HMAC verification.
    signature_header:
        Value of the X-Hub-Signature-256 header.
    payload_bytes:
        Raw request body bytes (used for signature verification).
    event_id_header:
        Value of X-Atlassian-Webhook-Identifier (used as idempotency key).
        Falls back to a generated UUID if absent.
    label_filter:
        Label that must appear in issue.fields.labels to trigger. Default "d3bs".
    repo_path:
        "namespace/name" for the target repo (from config).
    repo_host:
        GitLab host for the target repo (from config).

    Returns
    -------
    PipelineEvent

    Raises
    ------
    JiraSignatureError:
        HMAC mismatch.
    JiraWebhookError:
        Any other parse/filter failure.
    """
    verify_jira_signature(payload_bytes, signature_header, webhook_secret)

    # Idempotency key: header UUID or fall back to generated one
    event_id = (event_id_header or "").strip() or str(uuid.uuid4())

    webhook_event = payload.get("webhookEvent", "")
    if webhook_event not in _HANDLED_EVENTS:
        raise JiraWebhookError(
            f"Unhandled Jira event type: {webhook_event!r}. "
            f"Supported: {sorted(_HANDLED_EVENTS)}"
        )

    issue = payload.get("issue") or {}
    fields = issue.get("fields") or {}
    labels = fields.get("labels") or []

    if label_filter not in labels:
        raise JiraWebhookError(
            f"Issue does not have label {label_filter!r}; skipping. "
            f"Labels found: {labels}"
        )

    ticket_id = issue.get("key") or issue.get("id")
    if not ticket_id:
        raise JiraWebhookError("Could not extract ticket id from Jira payload")

    return PipelineEvent(
        event_id=event_id,
        event_type="jira.ticket_triggered",
        ticket_id=str(ticket_id),
        mr_id=None,
        repo_path=repo_path,
        repo_host=repo_host,
        payload=payload,
    )
