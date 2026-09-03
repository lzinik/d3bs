"""GitHubClient: check-runs aggregation, PR state mapping, comments, retry."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from d3bs.core.config import AuthConfig, ProviderConfig, config_from_env
from d3bs.core.providers import RepoRef
from d3bs.core.providers.github import GitHubClient

REPO = RepoRef(host="github.com", namespace="lzinik", name="d3bs")


def _make_client(handler: Any) -> GitHubClient:
    cfg = ProviderConfig(
        url="https://api.github.com",
        auth=AuthConfig(type="bearer", token="ghp_test"),
    )
    gc = GitHubClient(cfg)
    gc._client = httpx.AsyncClient(
        base_url=cfg.url,
        transport=httpx.MockTransport(handler),
        headers={
            "Authorization": "Bearer ghp_test",
            "Accept": "application/vnd.github+json",
        },
    )
    return gc


def _pull_json(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "state": "open",
        "merged_at": None,
        "mergeable": True,
        "mergeable_state": "clean",
        "head": {"sha": "abc123def456"},
    }
    base.update(overrides)
    return base


def _handler_with(pull: dict[str, Any], check_runs: list[dict[str, Any]]):
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        path = request.url.path
        if path == "/repos/lzinik/d3bs/pulls/5":
            return httpx.Response(200, json=pull)
        if path.startswith("/repos/lzinik/d3bs/commits/") and path.endswith("/check-runs"):
            return httpx.Response(200, json={"check_runs": check_runs})
        if path == "/repos/lzinik/d3bs/issues/5/comments":
            return httpx.Response(201, json={"id": 1})
        return httpx.Response(404, json={"message": "not found"})

    handler.seen = seen  # type: ignore[attr-defined]
    return handler


def _run(status: str = "completed", conclusion: str | None = "success") -> dict[str, Any]:
    return {"status": status, "conclusion": conclusion}


# ---------------------------------------------------------------------------
#  latest_pipeline_status aggregation matrix
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("runs", "expected"),
    [
        ([], None),
        ([_run()], "success"),
        ([_run(), _run(conclusion="neutral"), _run(conclusion="skipped")], "success"),
        ([_run(status="in_progress", conclusion=None), _run()], "running"),
        ([_run(status="queued", conclusion=None)], "running"),
        ([_run(), _run(conclusion="failure")], "failed"),
        ([_run(conclusion="timed_out")], "failed"),
        ([_run(conclusion="action_required")], "failed"),
        ([_run(), _run(conclusion="cancelled")], "canceled"),
    ],
)
async def test_check_runs_aggregation(runs: list[dict[str, Any]], expected: str | None) -> None:
    gc = _make_client(_handler_with(_pull_json(), runs))
    assert await gc.latest_pipeline_status(REPO, mr_id="5") == expected


async def test_no_head_sha_means_no_pipeline() -> None:
    gc = _make_client(_handler_with(_pull_json(head={}), [_run()]))
    assert await gc.latest_pipeline_status(REPO, mr_id="5") is None


# ---------------------------------------------------------------------------
#  fetch_mr_state mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("pull", "state", "conflicts"),
    [
        (_pull_json(), "opened", False),
        (_pull_json(merged_at="2026-08-24T00:00:00Z", state="closed"), "merged", False),
        (_pull_json(state="closed"), "closed", False),
        (_pull_json(mergeable=False, mergeable_state="dirty"), "opened", True),
        (_pull_json(mergeable=None), "opened", False),  # tri-state: computing != conflict
    ],
)
async def test_fetch_mr_state_mapping(pull: dict[str, Any], state: str, conflicts: bool) -> None:
    gc = _make_client(_handler_with(pull, []))
    out = await gc.fetch_mr_state(REPO, mr_id="5")
    assert out["state"] == state
    assert out["has_conflicts"] is conflicts
    assert out["approved"] is None


# ---------------------------------------------------------------------------
#  Comments + transport details
# ---------------------------------------------------------------------------


async def test_post_mr_comment_body_and_path() -> None:
    handler = _handler_with(_pull_json(), [])
    gc = _make_client(handler)
    await gc.post_mr_comment(REPO, "5", "hello from d3bs")
    req = handler.seen[-1]  # type: ignore[attr-defined]
    assert req.method == "POST"
    assert req.url.path == "/repos/lzinik/d3bs/issues/5/comments"
    assert json.loads(req.read()) == {"body": "hello from d3bs"}


async def test_retries_on_500_then_succeeds() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(500, json={"message": "flake"})
        return httpx.Response(200, json=_pull_json())

    gc = _make_client(handler)
    out = await gc.fetch_mr_state(REPO, mr_id="5")
    assert out["state"] == "opened"
    assert calls["n"] == 2


async def test_error_status_raises() -> None:
    gc = _make_client(lambda request: httpx.Response(404, json={"message": "nope"}))
    with pytest.raises(httpx.HTTPStatusError):
        await gc.fetch_mr_state(REPO, mr_id="5")


def test_token_required() -> None:
    with pytest.raises(ValueError, match="requires a token"):
        GitHubClient(ProviderConfig(url="https://api.github.com", auth=AuthConfig(type="bearer")))


# ---------------------------------------------------------------------------
#  Phase 0.4 hardening: host enforcement (H1) + mr_id/sha validation (M4)
# ---------------------------------------------------------------------------


async def test_host_mismatch_rejected_on_pull_and_comment() -> None:
    from d3bs.core.providers import ProviderError

    gc = _make_client(_handler_with(_pull_json(), []))
    foreign = RepoRef(host="attacker.example", namespace="lzinik", name="d3bs")

    with pytest.raises(ProviderError, match="does not match"):
        await gc.fetch_mr_state(foreign, mr_id="5")

    with pytest.raises(ProviderError, match="does not match"):
        await gc.post_mr_comment(foreign, "5", "hi")


async def test_ghe_style_url_uses_same_host_for_api_and_repo() -> None:
    """GitHub Enterprise Server serves API + web off one hostname (no
    `api.` split like github.com/api.github.com), so the configured host
    for credential purposes is the GHE hostname itself."""

    def handler(request):  # noqa: ANN001
        return httpx.Response(200, json=_pull_json())

    cfg = ProviderConfig(
        url="https://ghe.corp/api/v3",
        auth=AuthConfig(type="bearer", token="ghp_test"),
    )
    gc = GitHubClient(cfg)
    gc._client = httpx.AsyncClient(
        base_url=cfg.url, transport=httpx.MockTransport(handler)
    )
    repo = RepoRef(host="ghe.corp", namespace="team", name="app")
    out = await gc.fetch_mr_state(repo, mr_id="5")
    assert out["state"] == "opened"


async def test_mr_id_with_path_injection_rejected() -> None:
    from d3bs.core.providers import ProviderError

    gc = _make_client(_handler_with(_pull_json(), []))
    with pytest.raises(ProviderError):
        await gc.fetch_mr_state(REPO, mr_id="5/merge?x=")


async def test_mr_id_plain_digits_accepted() -> None:
    gc = _make_client(_handler_with(_pull_json(), []))
    out = await gc.fetch_mr_state(REPO, mr_id="5")
    assert out["state"] == "opened"


# ---------------------------------------------------------------------------
#  member_role (H6)
# ---------------------------------------------------------------------------


def _permission_client(permission_by_user: dict[str, str], *, status: int = 200) -> GitHubClient:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.startswith(
            "/repos/lzinik/d3bs/collaborators/"
        ) and request.url.path.endswith("/permission")
        username = request.url.path.split("/")[-2]
        if username not in permission_by_user:
            return httpx.Response(404, json={"message": "Not Found"})
        return httpx.Response(status, json={"permission": permission_by_user[username]})

    return _make_client(handler)


@pytest.mark.parametrize(
    ("permission", "expected"),
    [
        ("admin", "member"),
        ("maintain", "member"),
        ("write", "member"),
        ("triage", "non_member"),
        ("read", "non_member"),
        ("none", "non_member"),
    ],
)
async def test_member_role_permission_mapping(permission: str, expected: str) -> None:
    gc = _permission_client({"alice": permission})
    assert await gc.member_role(REPO, "alice") == expected


async def test_member_role_404_is_non_member() -> None:
    gc = _permission_client({})
    assert await gc.member_role(REPO, "ghost") == "non_member"


async def test_member_role_network_failure_returns_none() -> None:
    def handler(request: httpx.Request) -> httpx.Response:  # noqa: ARG001
        raise httpx.ConnectError("boom")

    gc = _make_client(handler)
    # H6: a lookup failure must fail closed (None), never raise into a
    # security gate and never resolve to "member".
    assert await gc.member_role(REPO, "alice") is None


async def test_member_role_refuses_host_mismatch() -> None:
    from d3bs.core.providers import ProviderError

    def handler(request: httpx.Request) -> httpx.Response:  # noqa: ARG001
        raise AssertionError("should never reach the network")

    gc = _make_client(handler)
    evil_repo = RepoRef(host="evil.example.com", namespace="a", name="b")
    with pytest.raises(ProviderError):
        await gc.member_role(evil_repo, "alice")


# ---------------------------------------------------------------------------
#  config_from_env: optional github
# ---------------------------------------------------------------------------


def _base_env() -> dict[str, str]:
    return {
        "JIRA_URL": "https://j.example.com",
        "JIRA_TOKEN": "jt",
        "GITLAB_URL": "https://gl.example.com",
        "GITLAB_TOKEN": "glt",
    }


def test_config_from_env_github_optional() -> None:
    cfg = config_from_env(env=_base_env())
    assert "github" not in cfg.providers

    cfg = config_from_env(env={**_base_env(), "GITHUB_TOKEN": "ghp_x"})
    gh = cfg.providers["github"]
    assert gh.url == "https://api.github.com"
    assert gh.auth.type == "bearer" and gh.auth.token == "ghp_x"

    cfg = config_from_env(
        env={**_base_env(), "GITHUB_TOKEN": "ghp_x", "GITHUB_URL": "https://ghe.corp/api/v3"}
    )
    assert cfg.providers["github"].url == "https://ghe.corp/api/v3"
