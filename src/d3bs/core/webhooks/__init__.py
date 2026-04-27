"""Webhook ingress models and handlers for the d3bs daemon."""

from __future__ import annotations

from pydantic import BaseModel


class PipelineEvent(BaseModel):
    """Normalized event produced by a webhook handler and enqueued for workers."""

    event_id: str          # idempotency key (from webhook header)
    event_type: str        # e.g. "jira.ticket_triggered", "gitlab.note_added"
    ticket_id: str | None  # for ticket-triggered events
    mr_id: str | None      # for MR-triggered events
    repo_path: str         # "namespace/name" as used in RepoRef
    repo_host: str         # e.g. "gitlab.example.com"
    payload: dict          # raw webhook body (for logging/debugging)


__all__ = ["PipelineEvent"]
