"""Unit tests for GitLabClient using httpx.MockTransport."""

from __future__ import annotations

import json
import os
from typing import Any

import httpx
import pytest

from d3bs.core.config import AuthConfig, ProviderConfig
from d3bs.core.providers import RepoRef, ReviewComment
from d3bs.core.providers.gitlab import GitLabClient


def _make_client(handler) -> GitLabClient:
    cfg = ProviderConfig(
        url="https://gitlab.example.com",
        auth=AuthConfig(type="token", token="glpat-abc"),
    )
    gc = GitLabClient(cfg)
    gc._client = httpx.AsyncClient(
        base_url=cfg.url,
        transport=httpx.MockTransport(handler),
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    return gc


REPO = RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")


# ---------- create_mr ------------------------------------------------------


async def test_create_mr_posts_expected_payload_and_returns_parsed_mr() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.raw_path == b"/api/v4/projects/team%2Ffoo%2Fapp/merge_requests"
        captured["payload"] = json.loads(request.read())
        return httpx.Response(
            201,
            json={
                "iid": 42,
                "web_url": "https://gitlab.example.com/team/foo/app/-/merge_requests/42",
                "title": "Fix login",
                "description": "Closes PROJ-1",
                "source_branch": "d3bs/proj-1-fix",
                "target_branch": "main",
                "state": "opened",
            },
        )

    gc = _make_client(handler)
    mr = await gc.create_mr(
        REPO,
        source_branch="d3bs/proj-1-fix",
        target_branch="main",
        title="Fix login",
        body="Closes PROJ-1",
    )
    assert mr.id == "42"
    assert mr.url.endswith("/42")
    assert mr.source_branch == "d3bs/proj-1-fix"
    assert captured["payload"]["remove_source_branch"] is True


async def test_create_mr_draft_prefixes_title() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["payload"] = json.loads(request.read())
        return httpx.Response(
            201,
            json={
                "iid": 43,
                "web_url": "https://gitlab.example.com/x/y/-/merge_requests/43",
                "title": "Draft: Fix",
                "description": "",
                "source_branch": "b",
                "target_branch": "main",
                "state": "opened",
            },
        )

    gc = _make_client(handler)
    await gc.create_mr(
        REPO, source_branch="b", target_branch="main", title="Fix", body="", draft=True
    )
    assert captured["payload"]["title"].startswith("Draft: ")


# ---------- find_mr_by_source_branch (M13 / decision #8) -------------------


async def test_find_mr_by_source_branch_returns_match() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.raw_path.startswith(
            b"/api/v4/projects/team%2Ffoo%2Fapp/merge_requests"
        )
        captured["params"] = dict(request.url.params)
        return httpx.Response(
            200,
            json=[
                {
                    "iid": 9,
                    "web_url": "https://gitlab.example.com/team/foo/app/-/merge_requests/9",
                    "title": "Existing",
                    "description": "",
                    "source_branch": "d3bs/x",
                    "target_branch": "main",
                    "state": "opened",
                }
            ],
        )

    gc = _make_client(handler)
    mr = await gc.find_mr_by_source_branch(REPO, "d3bs/x")
    assert mr is not None
    assert mr.id == "9"
    assert mr.url.endswith("/9")
    assert captured["params"] == {"source_branch": "d3bs/x", "state": "opened"}


async def test_find_mr_by_source_branch_returns_none_when_absent() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    gc = _make_client(handler)
    mr = await gc.find_mr_by_source_branch(REPO, "d3bs/x")
    assert mr is None


async def test_find_mr_by_source_branch_rejects_invalid_branch() -> None:
    from d3bs.core.providers import ProviderError

    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("should never reach the network")

    gc = _make_client(handler)
    with pytest.raises(ProviderError):
        await gc.find_mr_by_source_branch(REPO, ":main")


async def test_find_mr_by_source_branch_refuses_host_mismatch() -> None:
    from d3bs.core.providers import ProviderError

    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("should never reach the network")

    gc = _make_client(handler)
    evil_repo = RepoRef(host="evil.example.com", namespace="a", name="b")
    with pytest.raises(ProviderError):
        await gc.find_mr_by_source_branch(evil_repo, "b")


# ---------- update_mr ------------------------------------------------------


async def test_update_mr_puts_partial_fields() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "PUT"
        assert (
            request.url.raw_path
            == b"/api/v4/projects/team%2Ffoo%2Fapp/merge_requests/42"
        )
        captured["payload"] = json.loads(request.read())
        return httpx.Response(
            200,
            json={
                "iid": 42,
                "web_url": "https://x",
                "title": "New title",
                "description": "same",
                "source_branch": "b",
                "target_branch": "main",
                "state": "opened",
            },
        )

    gc = _make_client(handler)
    mr = await gc.update_mr(REPO, "42", title="New title")
    assert mr.title == "New title"
    assert "description" not in captured["payload"]


async def test_update_mr_empty_raises() -> None:
    gc = _make_client(lambda r: httpx.Response(500))
    with pytest.raises(ValueError, match="nothing to change"):
        await gc.update_mr(REPO, "42")


# ---------- list_review_comments ------------------------------------------


async def test_list_review_comments_skips_system_and_resolved() -> None:
    discussions = [
        {
            "id": "disc1",
            "notes": [
                {
                    "id": 100,
                    "system": False,
                    "resolved": False,
                    "body": "Please rename this",
                    "author": {"username": "reviewer"},
                    "position": {"new_path": "src/a.py", "new_line": 7},
                    "created_at": "2025-01-01T00:00:00.000Z",
                },
                {
                    "id": 101,
                    "system": True,  # skipped
                    "body": "changed the title",
                    "created_at": "2025-01-01T00:00:00.000Z",
                    "author": {"username": "ci"},
                },
            ],
        },
        {
            "id": "disc2",
            "notes": [
                {
                    "id": 200,
                    "system": False,
                    "resolved": True,  # skipped when only_unresolved=True
                    "body": "looks good now",
                    "author": {"username": "reviewer"},
                    "position": None,
                    "created_at": "2025-01-02T00:00:00.000Z",
                }
            ],
        },
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/discussions")
        return httpx.Response(200, json=discussions, headers={"X-Next-Page": ""})

    gc = _make_client(handler)
    comments = await gc.list_review_comments(REPO, "42", only_unresolved=True)
    assert len(comments) == 1
    assert comments[0].id == "100"
    assert comments[0].discussion_id == "disc1"
    assert comments[0].file_path == "src/a.py"
    assert comments[0].line == 7


async def test_list_review_comments_includes_resolved_when_asked() -> None:
    discussions = [
        {
            "id": "d",
            "notes": [
                {
                    "id": 1,
                    "system": False,
                    "resolved": True,
                    "body": "ok",
                    "author": {"username": "r"},
                    "position": None,
                    "created_at": "2025-01-01T00:00:00.000Z",
                }
            ],
        }
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=discussions, headers={"X-Next-Page": ""})

    gc = _make_client(handler)
    out = await gc.list_review_comments(REPO, "42", only_unresolved=False)
    assert len(out) == 1


async def test_list_review_comments_handles_pagination() -> None:
    # Page 1 returns one discussion; header says page 2 next.
    # Page 2 returns another discussion; header empty (end).
    page1 = [
        {
            "id": "d1",
            "notes": [
                {
                    "id": 1,
                    "system": False,
                    "resolved": False,
                    "body": "p1",
                    "author": {"username": "a"},
                    "position": None,
                    "created_at": "2025-01-01T00:00:00.000Z",
                }
            ],
        }
    ]
    page2 = [
        {
            "id": "d2",
            "notes": [
                {
                    "id": 2,
                    "system": False,
                    "resolved": False,
                    "body": "p2",
                    "author": {"username": "a"},
                    "position": None,
                    "created_at": "2025-01-01T00:00:00.000Z",
                }
            ],
        }
    ]
    call_count = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        call_count["n"] += 1
        if "page=2" in str(request.url):
            return httpx.Response(200, json=page2, headers={"X-Next-Page": ""})
        return httpx.Response(200, json=page1, headers={"X-Next-Page": "2"})

    gc = _make_client(handler)
    out = await gc.list_review_comments(REPO, "42")
    assert len(out) == 2
    assert call_count["n"] == 2


# ---------- reply_to_review_comment / post_mr_comment ---------------------


async def test_reply_to_review_comment_requires_discussion_id() -> None:
    gc = _make_client(lambda r: httpx.Response(500))
    comment = ReviewComment(
        id="1",
        discussion_id=None,
        body="",
        author="u",
        created_at="2025-01-01T00:00:00.000Z",  # type: ignore[arg-type]
    )
    with pytest.raises(ValueError, match="post_mr_comment"):
        await gc.reply_to_review_comment(REPO, "42", comment, "reply")


async def test_reply_to_review_comment_hits_right_path() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.raw_path.decode()
        captured["payload"] = json.loads(request.read())
        return httpx.Response(201, json={})

    gc = _make_client(handler)
    comment = ReviewComment(
        id="100",
        discussion_id="disc1",
        body="original",
        author="r",
        created_at="2025-01-01T00:00:00.000Z",  # type: ignore[arg-type]
    )
    await gc.reply_to_review_comment(REPO, "42", comment, "got it, done")
    assert captured["path"] == (
        "/api/v4/projects/team%2Ffoo%2Fapp/merge_requests/42/discussions/disc1/notes"
    )
    assert captured["payload"] == {"body": "got it, done"}


async def test_post_mr_comment_hits_notes_endpoint() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.raw_path.decode()
        captured["payload"] = json.loads(request.read())
        return httpx.Response(201, json={})

    gc = _make_client(handler)
    await gc.post_mr_comment(REPO, "42", "needs human")
    assert captured["path"] == "/api/v4/projects/team%2Ffoo%2Fapp/merge_requests/42/notes"
    assert captured["payload"] == {"body": "needs human"}


# ---------- auth -----------------------------------------------------------


async def test_private_token_header_is_sent() -> None:
    from d3bs.core.providers.gitlab import _PrivateTokenAuth

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("PRIVATE-TOKEN") == "glpat-abc"
        return httpx.Response(
            200,
            json={
                "iid": 1,
                "web_url": "",
                "title": "",
                "description": "",
                "source_branch": "",
                "target_branch": "",
                "state": "opened",
            },
        )

    cfg = ProviderConfig(
        url="https://gitlab.example.com",
        auth=AuthConfig(type="token", token="glpat-abc"),
    )
    gc = GitLabClient(cfg)
    gc._client = httpx.AsyncClient(
        base_url=cfg.url,
        auth=_PrivateTokenAuth("glpat-abc"),
        transport=httpx.MockTransport(handler),
    )
    await gc.create_mr(
        REPO,
        source_branch="b",
        target_branch="main",
        title="t",
        body="",
    )


# ---------- branch_name convention (inherited) -----------------------------


def test_branch_name_is_deterministic() -> None:
    from d3bs.core.providers import Ticket

    cfg = ProviderConfig(
        url="https://x", auth=AuthConfig(type="token", token="t")
    )
    gc = GitLabClient(cfg)
    ticket = Ticket(id="PROJ-123", title="Fix login timeout — users affected")
    name = gc.branch_name(ticket)
    assert name.startswith("d3bs/proj-123-fix-login-timeout")
    # Idempotent
    assert gc.branch_name(ticket) == name


def test_branch_name_handles_empty_title() -> None:
    from d3bs.core.providers import Ticket

    cfg = ProviderConfig(
        url="https://x", auth=AuthConfig(type="token", token="t")
    )
    gc = GitLabClient(cfg)
    ticket = Ticket(id="PROJ-99", title="")
    assert gc.branch_name(ticket) == "d3bs/proj-99"


# ---------- parse_remote_url (auto-detect helper) --------------------------


@pytest.mark.parametrize(
    "url, expected_host, expected_ns, expected_name",
    [
        # HTTPS, with .git
        (
            "https://gitlab.example.com/team/app.git",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # HTTPS, without .git
        (
            "https://gitlab.example.com/team/app",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # HTTPS with port
        (
            "https://gitlab.example.com:8443/team/app.git",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # HTTPS with nested namespace
        (
            "https://gitlab.acmecorp.example/acmecorp/shop-monorepo.git",
            "gitlab.acmecorp.example",
            "acmecorp",
            "shop-monorepo",
        ),
        (
            "https://gitlab.example.com/team/sub/deeper/app.git",
            "gitlab.example.com",
            "team/sub/deeper",
            "app",
        ),
        # SSH scp-like
        (
            "git@gitlab.example.com:team/app.git",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # SSH scp-like, nested
        (
            "git@gitlab.example.com:team/sub/app.git",
            "gitlab.example.com",
            "team/sub",
            "app",
        ),
        # SSH URI form
        (
            "ssh://git@gitlab.example.com:22/team/app.git",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # Trailing slash tolerance
        (
            "https://gitlab.example.com/team/app/",
            "gitlab.example.com",
            "team",
            "app",
        ),
        # HTTP (not HTTPS) — accepted; S1 host-match still validates origin matches config
        (
            "http://localhost:3000/team/app.git",
            "localhost",
            "team",
            "app",
        ),
        # Host is lowercased (URLs are case-insensitive on host; some CI
        # systems emit uppercase)
        (
            "https://GitLab.Example.COM/team/app.git",
            "gitlab.example.com",
            "team",
            "app",
        ),
    ],
)
def test_parse_remote_url_happy_paths(
    url: str, expected_host: str, expected_ns: str, expected_name: str
) -> None:
    from d3bs.core.providers.gitlab import parse_remote_url

    ref = parse_remote_url(url)
    assert ref.host == expected_host
    assert ref.namespace == expected_ns
    assert ref.name == expected_name


@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        "not-a-url",
        "https://host/onlynonamespace",  # single segment = no namespace
        "   ",
        "file:///local/repo.git",  # unsupported scheme
    ],
)
def test_parse_remote_url_rejects_garbage(bad_url: str) -> None:
    from d3bs.core.providers.gitlab import parse_remote_url

    with pytest.raises(ValueError):
        parse_remote_url(bad_url)


# ---------- member_role (H6) ------------------------------------------------


async def test_member_role_by_id_developer_is_member() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.raw_path == b"/api/v4/projects/team%2Ffoo%2Fapp/members/all/7"
        return httpx.Response(200, json={"id": 7, "username": "alice", "access_level": 30})

    gc = _make_client(handler)
    assert await gc.member_role(REPO, 7) == "member"


async def test_member_role_by_id_guest_is_non_member() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"id": 7, "username": "alice", "access_level": 10})

    gc = _make_client(handler)
    assert await gc.member_role(REPO, 7) == "non_member"


async def test_member_role_by_id_404_is_non_member() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"message": "404 Not found"})

    gc = _make_client(handler)
    assert await gc.member_role(REPO, 999) == "non_member"


async def test_member_role_by_username_searches_members_all() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.raw_path.split(b"?")[0] == (
            b"/api/v4/projects/team%2Ffoo%2Fapp/members/all"
        )
        assert request.url.params["query"] == "bob"
        return httpx.Response(
            200,
            json=[
                {"id": 1, "username": "someone-else", "access_level": 40},
                {"id": 2, "username": "bob", "access_level": 40},
            ],
        )

    gc = _make_client(handler)
    assert await gc.member_role(REPO, "bob") == "member"


async def test_member_role_by_username_not_found_is_non_member() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[{"id": 1, "username": "someone-else", "access_level": 40}])

    gc = _make_client(handler)
    assert await gc.member_role(REPO, "ghost") == "non_member"


async def test_member_role_network_failure_returns_none() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    gc = _make_client(handler)
    # H6: a lookup failure must fail closed (None), never raise into a
    # security gate and never resolve to "member".
    assert await gc.member_role(REPO, 7) is None


async def test_member_role_refuses_host_mismatch() -> None:
    from d3bs.core.providers import ProviderError

    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("should never reach the network")

    gc = _make_client(handler)
    evil_repo = RepoRef(host="evil.example.com", namespace="a", name="b")
    with pytest.raises(ProviderError):
        await gc.member_role(evil_repo, 1)


# ===========================================================================
#  S6 (round-2 audit) — git-clone subprocess env excludes attacker-
#  controlled vars (GIT_SSH_COMMAND, GIT_PROXY_COMMAND, ...)
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_s6_git_env_excludes_attacker_controlled_vars() -> None:
    from d3bs.core.providers.gitlab import _minimal_git_env

    # Poison the ambient env.
    saved = {}
    for k in ("GIT_SSH_COMMAND", "GIT_PROXY_COMMAND", "GIT_EDITOR", "GIT_PAGER"):
        saved[k] = os.environ.get(k)
        os.environ[k] = f"EVIL-{k}"
    try:
        env = _minimal_git_env()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    # None of the dangerous vars survive.
    for dangerous in ("GIT_SSH_COMMAND", "GIT_PROXY_COMMAND", "GIT_EDITOR", "GIT_PAGER"):
        assert dangerous not in env, f"{dangerous} must be filtered out"
    # GIT_TERMINAL_PROMPT forced to 0.
    assert env.get("GIT_TERMINAL_PROMPT") == "0"
    # PATH still present.
    assert "PATH" in env
