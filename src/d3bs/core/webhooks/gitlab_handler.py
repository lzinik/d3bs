"""GitLab webhook parser and verifier.

Verifies the X-Gitlab-Token header and parses Note Hook events into PipelineEvent.

Expected headers:
  - X-Gitlab-Token: <secret>
  - X-Gitlab-Event-UUID: <uuid>  (idempotency key)
"""

from __future__ import annotations

import logging
import uuid

from . import PipelineEvent

_log = logging.getLogger(__name__)


class GitLabWebhookError(Exception):
    """Raised on parse/validation errors."""


class GitLabTokenError(GitLabWebhookError):
    """Raised when the X-Gitlab-Token header doesn't match."""


def verify_gitlab_token(header: str, secret: str) -> None:
    """Verify X-Gitlab-Token header equals the configured secret.

    Uses hmac.compare_digest for constant-time comparison to prevent
    timing-based token enumeration.
    """
    import hmac

    if not header:
        raise GitLabTokenError("Missing X-Gitlab-Token header")
    if not hmac.compare_digest(header, secret):
        raise GitLabTokenError("X-Gitlab-Token mismatch")


def parse_gitlab_webhook(
    payload: dict,
    *,
    webhook_secret: str,
    token_header: str,
    event_id_header: str | None = None,
    mention: str = "@d3bs",
    label_filter: str = "d3bs",
) -> PipelineEvent:
    """Parse and verify a GitLab webhook payload.

    Handles Note Hook events where the note body contains `mention` or
    the MR has label `label_filter`.

    Parameters
    ----------
    payload:
        Parsed JSON body.
    webhook_secret:
        Secret to compare against X-Gitlab-Token.
    token_header:
        Value of X-Gitlab-Token header.
    event_id_header:
        Value of X-Gitlab-Event-UUID (idempotency key). Falls back to UUID.
    mention:
        String that must appear in the note body to trigger. Default "@d3bs".
    label_filter:
        MR label that triggers even without the mention. Default "d3bs".

    Returns
    -------
    PipelineEvent

    Raises
    ------
    GitLabTokenError:
        Token mismatch.
    GitLabWebhookError:
        Other parse/filter failure.
    """
    verify_gitlab_token(token_header, webhook_secret)

    event_id = (event_id_header or "").strip() or str(uuid.uuid4())

    event_type = payload.get("event_type") or payload.get("object_kind")
    if event_type != "note":
        raise GitLabWebhookError(
            f"Expected event_type='note', got {event_type!r}"
        )

    object_attrs = payload.get("object_attributes") or {}
    note_body = object_attrs.get("note") or object_attrs.get("body") or ""

    mr_info = payload.get("merge_request") or {}
    mr_labels = [
        lbl.get("title") if isinstance(lbl, dict) else str(lbl)
        for lbl in (mr_info.get("labels") or [])
    ]

    # Trigger if the note body mentions @d3bs OR the MR has the label
    body_triggers = mention in note_body
    label_triggers = label_filter in mr_labels

    if not body_triggers and not label_triggers:
        raise GitLabWebhookError(
            f"Note body does not contain {mention!r} and MR labels "
            f"{mr_labels} do not include {label_filter!r}; skipping."
        )

    mr_iid = mr_info.get("iid") or mr_info.get("id")
    if not mr_iid:
        raise GitLabWebhookError("Could not extract MR iid from GitLab payload")

    # Derive repo info from the project in the payload
    project = payload.get("project") or {}
    path_with_ns = project.get("path_with_namespace") or ""
    web_url = project.get("web_url") or ""

    # Parse host from web_url if available
    repo_host = ""
    repo_path = path_with_ns
    if web_url:
        try:
            from urllib.parse import urlparse
            parsed = urlparse(web_url)
            repo_host = parsed.hostname or ""
        except Exception:
            pass

    return PipelineEvent(
        event_id=event_id,
        event_type="gitlab.note_added",
        ticket_id=None,
        mr_id=str(mr_iid),
        repo_path=repo_path,
        repo_host=repo_host,
        payload=payload,
    )
