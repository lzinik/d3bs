"""Jira REST API client implementing `TicketProvider`.

Supports Jira Cloud (REST v3) and Jira Server/Data Center (v2). The client
picks the v3 endpoints by default; pass `api_version="2"` in `ProviderConfig.extras`
to force v2 for older deployments.

Auth modes (from `ProviderConfig.auth.type`):
  - `basic`: Jira Cloud — `username=email`, `password=api-token`.
  - `bearer`: Jira Server/DC PAT — `token=pat`.
  - `token`: alias for bearer.

The client accepts an optional pre-built `httpx.AsyncClient` so tests can
inject `MockTransport` without touching the network.
"""

from __future__ import annotations

import logging
import re
from typing import Any
from urllib.parse import quote

import httpx

from ..config import ProviderConfig
from ..http_retry import request_with_retry
from . import Ticket, TicketProvider

_log = logging.getLogger(__name__)


# Jira issue keys are conventionally `PROJECT-123`. Accept a slightly broader
# pattern (letters, digits, hyphen, underscore) to cover every real Jira
# variant but reject anything that could smuggle path traversal (`/`, `..`).
_JIRA_KEY_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]*-[0-9]+$")


def _auth_for(cfg: ProviderConfig) -> httpx.Auth | None:
    auth = cfg.auth
    if auth.type == "basic":
        if not auth.username or not auth.password:
            raise ValueError(
                "Jira basic auth requires username (email) and password (api token)."
            )
        return httpx.BasicAuth(auth.username, auth.password)
    if auth.type in ("bearer", "token"):
        if not auth.token:
            raise ValueError("Jira bearer auth requires a token.")
        return _BearerAuth(auth.token)
    raise ValueError(f"Unsupported Jira auth type: {auth.type}")


class _BearerAuth(httpx.Auth):
    def __init__(self, token: str) -> None:
        self._token = token

    def auth_flow(self, request: httpx.Request):  # noqa: ANN201
        request.headers["Authorization"] = f"Bearer {self._token}"
        yield request


class JiraClient(TicketProvider):
    """Minimal Jira client — fetch, comment, transition."""

    name = "jira"

    def __init__(
        self,
        config: ProviderConfig,
        *,
        client: httpx.AsyncClient | None = None,
        timeout: float = 15.0,
        include_raw: bool = False,
    ) -> None:
        self._config = config
        self._api_version = str(config.extras.get("api_version", "3"))
        self._base_url = config.url.rstrip("/")
        self._timeout = timeout
        self._client = client  # None → lazy-create per call
        self._auth = _auth_for(config)
        # T1: by default, do NOT stuff the entire Jira payload into
        # `Ticket.extras`. That payload is 10-50 KB per ticket and travels
        # through pipeline context, potentially into logs and snapshots.
        # Opt in with `include_raw=True` if a caller genuinely needs it.
        self._include_raw = include_raw
        # M8: per-project transitions cache. Issue transitions are a project
        # setting (rarely change during a pipeline run); repeatedly GETing
        # /transitions on every update_status wastes a round trip + respects
        # Jira rate limits on busy daemons.
        # Key: project_prefix (e.g. "PROJ" from "PROJ-123")
        # Value: list of transition dicts
        self._transitions_cache: dict[str, list[dict[str, Any]]] = {}

    # ------------------------------------------------------------- lifecycle

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                auth=self._auth,
                timeout=self._timeout,
                headers={"Accept": "application/json", "Content-Type": "application/json"},
            )
        return self._client

    def _issue_path(self, key: str) -> str:
        # S8: validate + URL-encode to prevent path traversal via a crafted
        # key like `PROJ-1/../admin/users`. Anything not matching the Jira
        # key pattern is rejected outright.
        if not _JIRA_KEY_PATTERN.match(key):
            raise ValueError(
                f"Invalid Jira issue key: {key!r} "
                "(expected pattern like PROJ-123)"
            )
        return f"/rest/api/{self._api_version}/issue/{quote(key, safe='')}"

    # ----------------------------------------------------------- TicketProvider

    async def fetch(self, ticket_id: str) -> Ticket:
        client = self._get_client()
        path = self._issue_path(ticket_id)
        resp = await request_with_retry(
            lambda: client.get(path),
            label=f"jira fetch {ticket_id}",
        )
        if resp.status_code == 404:
            raise KeyError(f"Jira ticket {ticket_id} not found")
        resp.raise_for_status()
        data = resp.json()
        fields: dict[str, Any] = data.get("fields", {})

        # Description shape differs between v2 (plain text) and v3 (ADF doc).
        body_raw = fields.get("description")
        body = _adf_to_text(body_raw) if isinstance(body_raw, dict) else (body_raw or "")

        labels = list(fields.get("labels") or [])
        assignee_field = fields.get("assignee") or {}
        assignee = assignee_field.get("emailAddress") or assignee_field.get("displayName")
        status_field = fields.get("status") or {}
        status = status_field.get("name")
        # The browse URL is a host-relative path off the configured base_url.
        # `data.get("key")` came from Jira; validate it the same way we
        # validate the caller-supplied key before emitting a URL.
        returned_key = data.get("key") or ticket_id
        if not _JIRA_KEY_PATTERN.match(returned_key):
            returned_key = ticket_id  # defensive: fall back to the vetted input
        url = f"{self._base_url}/browse/{quote(returned_key, safe='')}"

        extras: dict[str, object] = {"raw": data} if self._include_raw else {}
        return Ticket(
            id=returned_key,
            title=fields.get("summary", ""),
            body=body,
            labels=labels,
            assignee=assignee,
            status=status,
            url=url,
            extras=extras,
        )

    async def post_comment(self, ticket_id: str, body: str) -> None:
        client = self._get_client()
        payload: dict[str, Any]
        if self._api_version == "3":
            # Jira Cloud expects ADF.
            payload = {
                "body": {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [{"type": "text", "text": body}],
                        }
                    ],
                }
            }
        else:
            payload = {"body": body}

        resp = await request_with_retry(
            lambda: client.post(f"{self._issue_path(ticket_id)}/comment", json=payload),
            label=f"jira comment {ticket_id}",
        )
        resp.raise_for_status()

    async def update_status(self, ticket_id: str, status: str) -> None:
        client = self._get_client()
        # M8: cache transitions per project. Jira's transition model is a
        # project-level workflow config — fetching it once per project and
        # reusing across tickets saves a full round trip on every subsequent
        # `update_status`. The cache is process-local; if the admin changes
        # the workflow mid-run we'll notice on process restart.
        project = ticket_id.split("-", 1)[0]
        transitions = self._transitions_cache.get(project)
        if transitions is None:
            tr_path = f"{self._issue_path(ticket_id)}/transitions"
            tr_resp = await request_with_retry(
                lambda: client.get(tr_path),
                label=f"jira transitions {project}",
            )
            tr_resp.raise_for_status()
            transitions = tr_resp.json().get("transitions", [])
            self._transitions_cache[project] = transitions

        # Match by name or id — case-insensitive for name.
        matching = next(
            (
                t
                for t in transitions
                if t.get("id") == status
                or t.get("name", "").lower() == status.lower()
            ),
            None,
        )
        if matching is None:
            # Cache may be stale (new workflow transition added). Refresh once.
            tr_path = f"{self._issue_path(ticket_id)}/transitions"
            tr_resp = await request_with_retry(
                lambda: client.get(tr_path),
                label=f"jira transitions refresh {project}",
            )
            tr_resp.raise_for_status()
            transitions = tr_resp.json().get("transitions", [])
            self._transitions_cache[project] = transitions
            matching = next(
                (
                    t
                    for t in transitions
                    if t.get("id") == status
                    or t.get("name", "").lower() == status.lower()
                ),
                None,
            )
        if matching is None:
            available = [t.get("name") for t in transitions]
            raise ValueError(
                f"No Jira transition named or id'd {status!r} for {ticket_id}. "
                f"Available: {available}"
            )
        post_path = f"{self._issue_path(ticket_id)}/transitions"
        payload = {"transition": {"id": matching["id"]}}
        resp = await request_with_retry(
            lambda: client.post(post_path, json=payload),
            label=f"jira transition {ticket_id}",
        )
        resp.raise_for_status()


# ---------------------------------------------------------------------------
#  ADF flattening (tiny — just enough to get readable text from descriptions)
# ---------------------------------------------------------------------------


def _adf_to_text(node: Any) -> str:
    """Flatten an Atlassian Document Format node into plain text.

    Deliberately minimal — we only need enough to feed an LLM the gist of the
    description. Preserves paragraph boundaries; ignores formatting marks.
    """
    if node is None:
        return ""
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return "".join(_adf_to_text(n) for n in node)
    if not isinstance(node, dict):
        return ""
    node_type = node.get("type")
    if node_type == "text":
        return node.get("text", "")
    if node_type == "hardBreak":
        return "\n"
    # Block-level nodes: recurse into content, add trailing newline for paragraphs.
    content = _adf_to_text(node.get("content", []))
    if node_type in ("paragraph", "heading", "blockquote", "codeBlock"):
        return content + "\n"
    if node_type in ("bulletList", "orderedList"):
        return content
    if node_type == "listItem":
        return f"- {content.strip()}\n"
    return content
