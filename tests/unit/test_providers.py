"""Phase 0.4 hardening: shared provider validators (`core/providers/__init__.py`).

`validate_branch_name` / `validate_mr_id` / `validate_sha` / `host_of` /
`require_host_match` are the single implementation every `RepoProvider`
client (`GitLabClient`, `GitHubClient`) calls before putting a value in a
git argv or a provider URL path (H3, M4). Client-specific wiring is
covered in `test_gitlab_client.py`, `test_github_client.py`, and the H2/H3
scenarios in `test_round3_high.py`; this file is the validators in
isolation.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from d3bs.core.providers import (
    ProviderError,
    RepoRef,
    host_of,
    require_host_match,
    validate_branch_name,
    validate_mr_id,
    validate_sha,
)

# ===========================================================================
#  validate_branch_name (H3)
# ===========================================================================


@pytest.mark.parametrize(
    "name",
    [
        "feat/x",
        "d3bs/proj-1-fix-login",
        "main",
        "a",
        "a.b.c",
        "release-1.2.3",
        "x" * 200,  # max length
    ],
)
def test_branch_name_accepted(name: str) -> None:
    assert validate_branch_name(name) == name


@pytest.mark.parametrize(
    "name",
    [
        ":main",  # refspec delete-on-push
        "+HEAD:refs/heads/main",  # refspec force-push
        "--force",  # option-injection shape
        "-x",  # leading dash
        "a..b",  # consecutive dots
        "a//b",  # consecutive slashes
        "x.lock",  # lockfile suffix
        "x/",  # trailing slash
        "x.",  # trailing dot
        ".hidden",  # component starts with dot
        "a/.hidden",  # nested component starts with dot
        "a@{1}",  # reflog-ish syntax
        "",  # empty
        "a b",  # space
        "a\tb",  # control char
        "a~b",
        "a^b",
        "a:b",
        "a?b",
        "a*b",
        "a[b",
        "a\\b",
        "x" * 201,  # over max length
    ],
)
def test_branch_name_rejected(name: str) -> None:
    with pytest.raises(ProviderError):
        validate_branch_name(name)


# ===========================================================================
#  validate_mr_id (M4)
# ===========================================================================


@pytest.mark.parametrize("value", ["5", "42", "1", "999999999999"])
def test_mr_id_accepted(value: str) -> None:
    assert validate_mr_id(value) == value


@pytest.mark.parametrize(
    "value",
    [
        "5/merge?x=",
        "../../7",
        "5;drop",
        "",
        "abc",
        "5 ",
        " 5",
        "-5",
        "0x5",
        "5.0",
    ],
)
def test_mr_id_rejected(value: str) -> None:
    with pytest.raises(ProviderError):
        validate_mr_id(value)


def test_mr_id_accepts_int_input() -> None:
    assert validate_mr_id(5) == "5"


# ===========================================================================
#  validate_sha (M4)
# ===========================================================================


@pytest.mark.parametrize(
    "value",
    [
        "abc1234",  # 7 chars, minimum short-SHA
        "a" * 40,  # full SHA-1
        "a" * 64,  # full SHA-256
        "0123456789abcdef",
    ],
)
def test_sha_accepted(value: str) -> None:
    assert validate_sha(value) == value


@pytest.mark.parametrize(
    "value",
    [
        "abc123",  # too short (6 chars)
        "a" * 65,  # too long
        "ABCDEF1",  # uppercase not allowed
        "xyz1234",  # non-hex chars
        "../../etc/passwd",
        "",
        "abc 123",
    ],
)
def test_sha_rejected(value: str) -> None:
    with pytest.raises(ProviderError):
        validate_sha(value)


# ===========================================================================
#  host_of / require_host_match (H1)
# ===========================================================================


@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://gitlab.example.com", "gitlab.example.com"),
        ("https://gitlab.example.com:8443/x", "gitlab.example.com"),
        ("gitlab.example.com", "gitlab.example.com"),
        ("https://GitLab.Example.COM", "gitlab.example.com"),
        ("https://api.github.com", "api.github.com"),
    ],
)
def test_host_of(url: str, expected: str) -> None:
    assert host_of(url) == expected


def test_host_of_empty_raises() -> None:
    with pytest.raises(ProviderError):
        host_of("https:///")


def test_require_host_match_accepts_same_host() -> None:
    repo = RepoRef(host="gitlab.example.com", namespace="team", name="app")
    require_host_match(repo, "gitlab.example.com", provider_name="GitLab")  # no raise


def test_require_host_match_is_case_insensitive() -> None:
    # RepoRef itself normalises `host` to lowercase at construction; the
    # case-insensitivity under test here is on `configured_host`, which
    # comes from `ProviderConfig.url` and is not passed through RepoRef's
    # own validator.
    repo = RepoRef(host="gitlab.example.com", namespace="team", name="app")
    require_host_match(repo, "GITLAB.EXAMPLE.COM", provider_name="GitLab")  # no raise


def test_require_host_match_rejects_foreign_host() -> None:
    repo = RepoRef(host="attacker.example", namespace="team", name="app")
    with pytest.raises(ProviderError, match="does not match"):
        require_host_match(repo, "gitlab.example.com", provider_name="GitLab")


# ===========================================================================
#  M4 (round 4) — RepoRef validates host / namespace / name at construction
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_m4_host_rejects_url_like_inputs() -> None:
    for bad in ("https://gitlab.example.com", "gitlab.com/extra", "user@gitlab.com"):
        with pytest.raises(ValidationError):
            RepoRef(host=bad, namespace="a", name="b")


def test_m4_host_accepts_bare_hostname() -> None:
    r = RepoRef(host="Gitlab.Example.com", namespace="a", name="b")
    assert r.host == "gitlab.example.com"  # normalized lowercase


def test_m4_host_rejects_internal_whitespace_and_newlines() -> None:
    """Leading/trailing whitespace is normalized away; INTERNAL whitespace
    (which could split a host into two) is rejected."""
    for bad in ("gitlab.com\nevil.com", "gitlab\t.com", "git lab.com"):
        with pytest.raises(ValidationError):
            RepoRef(host=bad, namespace="a", name="b")


def test_m4_host_normalizes_outer_whitespace() -> None:
    """Trailing space is benign; we strip it rather than reject."""
    r = RepoRef(host="  gitlab.example.com  ", namespace="a", name="b")
    assert r.host == "gitlab.example.com"


def test_m4_namespace_rejects_dotdot() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="..", name="b")


def test_m4_namespace_rejects_embedded_dotdot() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="team/..", name="b")


def test_m4_name_rejects_empty() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="team", name="")
