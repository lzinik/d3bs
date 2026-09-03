"""Unit tests for JiraClient using httpx.MockTransport.

No real network — every endpoint is stubbed. Covers both v3 (Cloud, ADF)
and v2 (Server/DC) paths.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from d3bs.core.config import AuthConfig, ProviderConfig
from d3bs.core.providers.jira import JiraClient


def _make_client(
    handler,
    *,
    auth_type: str = "basic",
    api_version: str = "3",
) -> JiraClient:
    if auth_type == "basic":
        auth = AuthConfig(type="basic", username="me@x.com", password="api-token")
    else:
        auth = AuthConfig(type="bearer", token="pat-xyz")
    cfg = ProviderConfig(
        url="https://jira.example.com",
        auth=auth,
        extras={"api_version": api_version},
    )
    http = httpx.AsyncClient(
        base_url=cfg.url,
        auth=httpx.BasicAuth(auth.username, auth.password)
        if auth_type == "basic"
        else None,
        transport=httpx.MockTransport(handler),
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    jc = JiraClient(cfg)
    jc._client = http  # inject mocked transport
    return jc


# ------------- fetch -------------------------------------------------------


async def test_fetch_v3_basic_shape() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/rest/api/3/issue/PROJ-1"
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {
                    "summary": "Fix login timeout",
                    "description": {
                        "type": "doc",
                        "version": 1,
                        "content": [
                            {
                                "type": "paragraph",
                                "content": [
                                    {"type": "text", "text": "Users see a timeout "},
                                    {"type": "text", "text": "on login."},
                                ],
                            }
                        ],
                    },
                    "labels": ["bug", "auth"],
                    "assignee": {"emailAddress": "dev@x.com", "displayName": "Dev"},
                    "status": {"name": "In Progress"},
                },
            },
        )

    jc = _make_client(handler)
    ticket = await jc.fetch("PROJ-1")
    assert ticket.id == "PROJ-1"
    assert ticket.title == "Fix login timeout"
    assert "Users see a timeout on login." in ticket.body
    assert ticket.labels == ["bug", "auth"]
    assert ticket.assignee == "dev@x.com"
    assert ticket.status == "In Progress"
    assert ticket.url == "https://jira.example.com/browse/PROJ-1"


async def test_fetch_v2_plain_description() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/rest/api/2/issue/OLD-9"
        return httpx.Response(
            200,
            json={
                "key": "OLD-9",
                "fields": {
                    "summary": "Legacy task",
                    "description": "Plain text description.",
                    "labels": [],
                    "assignee": None,
                    "status": {"name": "Open"},
                },
            },
        )

    jc = _make_client(handler, auth_type="bearer", api_version="2")
    ticket = await jc.fetch("OLD-9")
    assert ticket.body == "Plain text description."
    assert ticket.assignee is None


async def test_fetch_404_raises_keyerror() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"errorMessages": ["Issue does not exist."]})

    jc = _make_client(handler)
    with pytest.raises(KeyError, match="NOPE-1"):
        await jc.fetch("NOPE-1")


async def test_fetch_500_raises() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Server boom")

    jc = _make_client(handler)
    with pytest.raises(httpx.HTTPStatusError):
        await jc.fetch("PROJ-1")


# ------------- post_comment ------------------------------------------------


async def test_post_comment_v3_wraps_in_adf() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["payload"] = request.read().decode()
        return httpx.Response(201, json={"id": "10001"})

    jc = _make_client(handler)
    await jc.post_comment("PROJ-1", "Hello from d3bs")
    assert captured["path"] == "/rest/api/3/issue/PROJ-1/comment"
    assert "Hello from d3bs" in captured["payload"]
    # ADF shape
    assert "type" in captured["payload"]
    assert "doc" in captured["payload"]


async def test_post_comment_v2_plain() -> None:
    import json

    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["payload"] = json.loads(request.read())
        return httpx.Response(201, json={})

    jc = _make_client(handler, auth_type="bearer", api_version="2")
    await jc.post_comment("PROJ-1", "Hi v2")
    # v2 sends plain string body (not ADF)
    assert captured["payload"] == {"body": "Hi v2"}


# ------------- update_status -----------------------------------------------


async def test_update_status_finds_and_posts_transition() -> None:
    import json

    posted: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/transitions"):
            return httpx.Response(
                200,
                json={
                    "transitions": [
                        {"id": "31", "name": "In Progress"},
                        {"id": "41", "name": "Done"},
                    ]
                },
            )
        if request.method == "POST" and request.url.path.endswith("/transitions"):
            posted["payload"] = json.loads(request.read())
            return httpx.Response(204)
        raise AssertionError(f"unexpected: {request.method} {request.url.path}")

    jc = _make_client(handler)
    await jc.update_status("PROJ-1", "Done")
    assert posted["payload"] == {"transition": {"id": "41"}}


async def test_update_status_rejects_unknown_transition() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/transitions"):
            return httpx.Response(
                200,
                json={"transitions": [{"id": "31", "name": "In Progress"}]},
            )
        raise AssertionError("should not reach here")

    jc = _make_client(handler)
    with pytest.raises(ValueError, match="No Jira transition"):
        await jc.update_status("PROJ-1", "DoesNotExist")


# ------------- auth wiring -------------------------------------------------


async def test_basic_auth_is_sent() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization", "").startswith("Basic ")
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {"summary": "x", "description": "", "labels": [], "status": {"name": "Open"}},
            },
        )

    jc = _make_client(handler, auth_type="basic")
    await jc.fetch("PROJ-1")


async def test_bearer_auth_is_sent() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        # Our _BearerAuth is triggered by JiraClient's default path, not the
        # mock-transport httpx.AsyncClient the test builds manually, so verify
        # by constructing a JiraClient without the injected http and trapping
        # through a module-level transport.
        assert request.headers.get("Authorization") == "Bearer pat-xyz"
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {"summary": "x", "description": "", "labels": [], "status": {"name": "Open"}},
            },
        )

    # Build a client that actually goes through our _BearerAuth class.
    cfg = ProviderConfig(
        url="https://jira.example.com",
        auth=AuthConfig(type="bearer", token="pat-xyz"),
        extras={"api_version": "3"},
    )
    jc = JiraClient(cfg)
    # Inject mock transport; but also keep our auth — so construct AsyncClient manually.
    from d3bs.core.providers.jira import _BearerAuth

    jc._client = httpx.AsyncClient(
        base_url=cfg.url,
        auth=_BearerAuth("pat-xyz"),
        transport=httpx.MockTransport(handler),
        headers={"Accept": "application/json"},
    )
    await jc.fetch("PROJ-1")


# ===========================================================================
#  M8 (round 4) — JiraClient.update_status caches transitions per project
#  M10 (round 4) — JiraClient.fetch retries through request_with_retry
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


async def test_m8_transitions_are_cached_per_project() -> None:
    calls = {"get_transitions": 0, "post_transition": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/transitions"):
            calls["get_transitions"] += 1
            return httpx.Response(
                200,
                json={"transitions": [{"id": "31", "name": "Done"}]},
            )
        if request.method == "POST" and request.url.path.endswith("/transitions"):
            calls["post_transition"] += 1
            return httpx.Response(204)
        raise AssertionError(f"unexpected: {request.method} {request.url.path}")

    jc = _make_client(handler)
    # Two consecutive updates in the same project ⇒ ONE GET /transitions.
    await jc.update_status("PROJ-1", "Done")
    await jc.update_status("PROJ-2", "Done")

    assert calls["get_transitions"] == 1
    assert calls["post_transition"] == 2


async def test_m8_transitions_refetched_on_cache_miss() -> None:
    """If a status isn't in the cached transitions, we refetch once."""
    calls = {"get_transitions": 0, "post_transition": 0}
    transition_lists = [
        [{"id": "31", "name": "In Progress"}],  # initial
        [
            {"id": "31", "name": "In Progress"},
            {"id": "41", "name": "Done"},  # new transition added by admin
        ],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/transitions"):
            idx = min(calls["get_transitions"], len(transition_lists) - 1)
            calls["get_transitions"] += 1
            return httpx.Response(200, json={"transitions": transition_lists[idx]})
        if request.method == "POST" and request.url.path.endswith("/transitions"):
            calls["post_transition"] += 1
            return httpx.Response(204)
        raise AssertionError(f"unexpected: {request.method} {request.url.path}")

    jc = _make_client(handler)
    # First: `Done` doesn't exist yet; cache gets the 1-element list. We then
    # refetch once and find it.
    await jc.update_status("PROJ-1", "Done")
    assert calls["get_transitions"] == 2


async def test_m10_jira_fetch_retries_on_503() -> None:
    """End-to-end integration: JiraClient.fetch uses request_with_retry."""
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] < 2:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {
                    "summary": "fix",
                    "description": "body",
                    "labels": [],
                    "status": {"name": "Open"},
                },
            },
        )

    jc = _make_client(handler)
    ticket = await jc.fetch("PROJ-1")
    assert ticket.id == "PROJ-1"
    assert attempts["n"] == 2


# ===========================================================================
#  S8 (round-2 audit) — Jira issue key must match the expected pattern and
#  is URL-encoded (path-traversal / injection defence)
#  T1 (round-2 audit) — Ticket.extras is empty by default (no raw payload
#  dump); opt in with `include_raw=True`
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_s8_rejects_path_traversal_in_ticket_key() -> None:
    jc = _make_client(lambda request: httpx.Response(200))
    with pytest.raises(ValueError, match="Invalid Jira issue key"):
        jc._issue_path("PROJ-1/../admin/users")
    with pytest.raises(ValueError, match="Invalid Jira issue key"):
        jc._issue_path("PROJ-1/../../etc/passwd")
    with pytest.raises(ValueError, match="Invalid Jira issue key"):
        jc._issue_path("PROJ-1 OR 1=1")


def test_s8_encoded_key_in_path() -> None:
    jc = _make_client(lambda request: httpx.Response(200))
    # Valid key passes through — quoted but alphanumerics+hyphen don't need escapes.
    assert jc._issue_path("PROJ-123") == "/rest/api/3/issue/PROJ-123"


async def test_t1_ticket_extras_empty_by_default() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {
                    "summary": "fix",
                    "description": "body",
                    "labels": [],
                    "assignee": {"emailAddress": "a@b.com"},
                    "status": {"name": "Open"},
                    # Add a lot of extraneous fields the LLM doesn't need.
                    "comment": {"total": 100, "comments": [{"body": "x" * 500}] * 10},
                    "watchers": list(range(50)),
                },
            },
        )

    jc = _make_client(handler)
    ticket = await jc.fetch("PROJ-1")
    assert ticket.extras == {}  # T1: no raw dump


async def test_t1_ticket_extras_raw_when_opted_in() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {
                    "summary": "fix",
                    "description": "body",
                    "labels": [],
                    "status": {"name": "Open"},
                },
            },
        )

    cfg = ProviderConfig(
        url="https://jira.example.com",
        auth=AuthConfig(type="bearer", token="pat-xyz"),
        extras={"api_version": "3"},
    )
    jc = JiraClient(cfg, include_raw=True)
    jc._client = httpx.AsyncClient(
        base_url=cfg.url,
        transport=httpx.MockTransport(handler),
        headers={"Accept": "application/json"},
    )
    ticket = await jc.fetch("PROJ-1")
    assert "raw" in ticket.extras
    assert ticket.extras["raw"]["key"] == "PROJ-1"
