"""Tests for the ``--repo`` auto-detect ergonomic (cli.py helpers).

We verify the three-tier fallback that ``_resolve_repo`` implements:

  1. ``--repo`` argument wins if given.
  2. Otherwise, ``git remote get-url origin`` in the current directory.
  3. Otherwise, raise ``typer.BadParameter`` with a helpful message.

Plus edge cases:

  * Not in a git repo → ``_auto_detect_repo`` returns ``None`` silently.
  * Git repo with no ``origin`` remote → ``None`` silently.
  * Malformed remote URL → ``None`` silently.
  * Well-formed remote URL → returns a ``RepoRef`` with correct host /
    namespace / name.

The auto-detect calls real ``git`` on a real ``tmp_path`` worktree to
keep the tests faithful to production behaviour — no mocking of
subprocess calls.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
import typer

from d3bs.cli import _auto_detect_repo, _resolve_repo


# ----------------------------------------------------------------------------
#  Test scaffolding
# ----------------------------------------------------------------------------


def _init_repo_with_origin(workdir: Path, origin_url: str) -> None:
    """Initialise ``workdir`` as a git repo with a single ``origin`` remote
    pointing at ``origin_url``. No commit needed — ``git remote get-url``
    works on an empty repo.
    """
    subprocess.run(
        ["git", "init", "--initial-branch", "main", str(workdir)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(workdir), "remote", "add", "origin", origin_url],
        check=True,
        capture_output=True,
    )


@pytest.fixture
def work_in_dir(monkeypatch):
    """Helper fixture: run the test body with ``os.getcwd`` pointing at
    a caller-supplied directory. Necessary because ``_auto_detect_repo``
    (when called without args) uses the process cwd.
    """

    def _cd(path: Path):
        monkeypatch.chdir(path)

    return _cd


# ----------------------------------------------------------------------------
#  _auto_detect_repo
# ----------------------------------------------------------------------------


def test_auto_detect_https_origin(tmp_path: Path) -> None:
    _init_repo_with_origin(
        tmp_path, "https://gitlab.example.com/team/app.git"
    )
    ref = _auto_detect_repo(cwd=tmp_path)
    assert ref is not None
    assert ref.host == "gitlab.example.com"
    assert ref.namespace == "team"
    assert ref.name == "app"


def test_auto_detect_ssh_origin(tmp_path: Path) -> None:
    _init_repo_with_origin(
        tmp_path, "git@gitlab.acmecorp.example:acmecorp/shop-monorepo.git"
    )
    ref = _auto_detect_repo(cwd=tmp_path)
    assert ref is not None
    assert ref.host == "gitlab.acmecorp.example"
    assert ref.namespace == "acmecorp"
    assert ref.name == "shop-monorepo"


def test_auto_detect_nested_namespace(tmp_path: Path) -> None:
    _init_repo_with_origin(
        tmp_path, "https://gitlab.example.com/team/sub/deeper/app.git"
    )
    ref = _auto_detect_repo(cwd=tmp_path)
    assert ref is not None
    assert ref.namespace == "team/sub/deeper"
    assert ref.name == "app"


def test_auto_detect_from_subdir_of_repo(tmp_path: Path) -> None:
    """``git remote get-url`` works from any subdirectory of the
    worktree — our helper should too."""
    _init_repo_with_origin(tmp_path, "https://gitlab.example.com/team/app.git")
    sub = tmp_path / "sub" / "deeper"
    sub.mkdir(parents=True)
    ref = _auto_detect_repo(cwd=sub)
    assert ref is not None
    assert ref.name == "app"


def test_auto_detect_not_a_git_repo_returns_none(tmp_path: Path) -> None:
    """No ``.git`` dir → None, silently. `git remote get-url` exits 128."""
    ref = _auto_detect_repo(cwd=tmp_path)
    assert ref is None


def test_auto_detect_no_origin_remote_returns_none(tmp_path: Path) -> None:
    """Git repo but without origin → None (git exits with error)."""
    subprocess.run(
        ["git", "init", "--initial-branch", "main", str(tmp_path)],
        check=True,
        capture_output=True,
    )
    # Add a DIFFERENT remote so we know it's the name filter that works.
    subprocess.run(
        ["git", "-C", str(tmp_path), "remote", "add", "upstream", "git@host:ns/r.git"],
        check=True,
        capture_output=True,
    )
    assert _auto_detect_repo(cwd=tmp_path) is None


def test_auto_detect_unparseable_url_returns_none(tmp_path: Path) -> None:
    """Weird origin URL that our parser can't handle → None, silently.
    The user gets the friendly `_resolve_repo` error instead.
    """
    _init_repo_with_origin(tmp_path, "file:///local/bare.git")  # unsupported scheme
    assert _auto_detect_repo(cwd=tmp_path) is None


def test_auto_detect_default_cwd(tmp_path: Path, work_in_dir) -> None:
    """When ``cwd=None``, the helper uses ``os.getcwd()``."""
    _init_repo_with_origin(tmp_path, "https://gitlab.example.com/team/app.git")
    work_in_dir(tmp_path)
    # Confirm the directory change took effect.
    assert os.getcwd() == str(tmp_path) or os.path.realpath(os.getcwd()) == os.path.realpath(tmp_path)
    ref = _auto_detect_repo()
    assert ref is not None
    assert ref.name == "app"


# ----------------------------------------------------------------------------
#  _resolve_repo — three-tier fallback
# ----------------------------------------------------------------------------


def test_resolve_repo_explicit_arg_wins(tmp_path: Path, work_in_dir) -> None:
    """An explicit ``--repo`` value always wins over auto-detect.

    Even if the cwd contains a git repo pointing at `evil.example.com`,
    passing `--repo team/app` should use that — and `_parse_repo`
    derives the host from env / config.
    """
    _init_repo_with_origin(
        tmp_path, "https://gitlab.evil.example/attacker/app.git"
    )
    work_in_dir(tmp_path)
    # Point d3bs's config at gitlab.example.com so _parse_repo picks
    # it up. We use an env var since that path is pure (no keyring).
    os.environ["GITLAB_URL"] = "https://gitlab.example.com"
    try:
        ref = _resolve_repo("team/app")
        assert ref.host == "gitlab.example.com"  # NOT the evil.example origin
        assert ref.namespace == "team"
        assert ref.name == "app"
    finally:
        del os.environ["GITLAB_URL"]


def test_resolve_repo_auto_detect_when_arg_missing(
    tmp_path: Path, work_in_dir, capsys
) -> None:
    _init_repo_with_origin(tmp_path, "https://gitlab.example.com/team/app.git")
    work_in_dir(tmp_path)
    ref = _resolve_repo(None)
    assert ref.host == "gitlab.example.com"
    assert ref.namespace == "team"
    assert ref.name == "app"
    # A stderr note was emitted so the user sees the auto-detected value.
    captured = capsys.readouterr()
    assert "auto-detected from origin" in captured.err


def test_resolve_repo_default_branch_applied(
    tmp_path: Path, work_in_dir
) -> None:
    _init_repo_with_origin(tmp_path, "https://gitlab.example.com/team/app.git")
    work_in_dir(tmp_path)
    ref = _resolve_repo(None, default_branch="develop")
    assert ref.default_branch == "develop"


def test_resolve_repo_raises_when_all_three_fallbacks_fail(
    tmp_path: Path, work_in_dir
) -> None:
    """Not in a repo, no D3BS_DEFAULT_REPO, no --repo → actionable error."""
    # Not a git repo
    work_in_dir(tmp_path)
    with pytest.raises(typer.BadParameter) as excinfo:
        _resolve_repo(None)
    # Message must list all three escape hatches.
    msg = str(excinfo.value)
    assert "--repo" in msg
    assert "D3BS_DEFAULT_REPO" in msg
    assert "origin" in msg