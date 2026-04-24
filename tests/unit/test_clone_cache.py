"""Tests for ``d3bs.core.cache.clone_cache``.

We exercise the real ``git`` subprocess — no network — by standing up
a bare repo under ``tmp_path`` and pointing a fake ``GitLabClient`` at
it. The client's ``clone`` and ``fetch_origin`` methods are replaced
with thin wrappers that call local ``git`` against the bare repo.

Coverage:
  * Cold clone on first access → ``miss``.
  * Warm re-access with no upstream changes → ``hit``.
  * Upstream commit lands → ``hit`` still (fetch picks it up, cache's
    HEAD advances after reset).
  * ``refresh=True`` → ``refresh`` status even when cache is fresh.
  * Corrupt cache (no ``.git``) → ``rebuilt``.
  * Mismatched sentinel (wrong ``repo_key``) → ``rebuilt``.
  * ``copy_into`` produces a working tree identical to the cache's.
  * Two concurrent calls on the same repo serialise (one does work,
    the other waits and reads).
"""

from __future__ import annotations

import asyncio
import subprocess
from pathlib import Path

import pytest

from d3bs.core.cache.clone_cache import (
    clone_path_for,
    copy_into,
    ensure_warm_clone,
)
from d3bs.core.providers import RepoRef


# pytest-asyncio is in ``auto`` mode (see pyproject.toml), so every
# ``async def test_*`` is auto-marked. Sync tests stay sync without
# us needing a per-test override.


# ----------------------------------------------------------------------------
#  Test scaffolding: a real bare git repo + a FakeGitLab that clones it
# ----------------------------------------------------------------------------


def _git(cwd: Path, *args: str) -> str:
    """Run ``git -C cwd <args>`` synchronously, return stdout. Raises on non-zero.

    Passes the full host env so git picks up any user-specific config
    it needs (e.g. GPG settings on signed-commit machines). Test
    purposes only — prod uses the minimal-env pattern.
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(cwd), *args],
            capture_output=True,
            text=True,
            check=True,
        )
    except subprocess.CalledProcessError as e:
        # Surface stderr so pytest's diff is actionable.
        raise RuntimeError(
            f"git {' '.join(args)} failed (exit={e.returncode}):\n"
            f"stdout: {e.stdout}\nstderr: {e.stderr}"
        ) from e
    return result.stdout


def _init_bare_repo_with_commit(bare_dir: Path, workdir: Path, branch: str = "main") -> str:
    """Create a bare repo under ``bare_dir`` plus a workdir with one
    commit pushed to it. Returns the commit SHA."""
    bare_dir.mkdir(parents=True)
    subprocess.run(
        ["git", "init", "--bare", "--initial-branch", branch, str(bare_dir)],
        check=True,
        capture_output=True,
    )

    workdir.mkdir(parents=True)
    subprocess.run(
        ["git", "init", "--initial-branch", branch, str(workdir)],
        check=True,
        capture_output=True,
    )
    _git(workdir, "config", "user.email", "test@example.com")
    _git(workdir, "config", "user.name", "Test User")
    # Some developers' global config has commit.gpgsign=true; disable
    # per-repo so these unit tests don't require a signing key.
    _git(workdir, "config", "commit.gpgsign", "false")
    _git(workdir, "config", "tag.gpgsign", "false")
    (workdir / "README.md").write_text("# test\n", encoding="utf-8")
    _git(workdir, "add", "README.md")
    _git(workdir, "commit", "-m", "initial")
    _git(workdir, "remote", "add", "origin", str(bare_dir))
    _git(workdir, "push", "origin", branch)
    return _git(workdir, "rev-parse", "HEAD").strip()


class _FakeGitLab:
    """Stand-in for ``GitLabClient`` that clones a LOCAL bare repo.

    Only the two methods ``ensure_warm_clone`` calls are implemented:
    ``clone`` and ``fetch_origin``. No HTTP anywhere.
    """

    def __init__(self, bare_dir: Path) -> None:
        self._bare = bare_dir
        # Track interactions for assertions.
        self.clone_calls: list[Path] = []
        self.fetch_calls: list[Path] = []

    async def clone(self, _repo: RepoRef, dest: Path, branch: str | None = None) -> None:
        self.clone_calls.append(dest)
        argv = ["git", "clone", "--quiet"]
        if branch is not None:
            argv += ["--branch", branch]
        argv += [str(self._bare), str(dest)]
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(
                f"fake clone failed: {stderr.decode('utf-8', errors='replace')}"
            )

    async def fetch_origin(
        self, workspace: Path, *, prune: bool = True, refspec: str | None = None
    ) -> None:
        self.fetch_calls.append(workspace)
        argv = ["git", "-C", str(workspace), "fetch"]
        if prune:
            argv.append("--prune")
        argv.append("origin")
        if refspec:
            argv.append(refspec)
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            raise RuntimeError(
                f"fake fetch failed: {stderr.decode('utf-8', errors='replace')}"
            )


@pytest.fixture
def repo() -> RepoRef:
    return RepoRef(
        host="gitlab.example.com",
        namespace="team/foo",
        name="app",
        default_branch="main",
    )


@pytest.fixture
def bare_and_initial(tmp_path: Path) -> tuple[Path, str]:
    """Yields (bare_repo_path, initial_commit_sha).

    The bare repo is the 'upstream' — our fake GitLab clones FROM it.
    """
    bare = tmp_path / "upstream.git"
    seed_work = tmp_path / "seed_work"
    sha = _init_bare_repo_with_commit(bare, seed_work)
    return bare, sha


@pytest.fixture
def gitlab(bare_and_initial: tuple[Path, str]) -> _FakeGitLab:
    bare, _ = bare_and_initial
    return _FakeGitLab(bare)


# ----------------------------------------------------------------------------
#  Happy path: miss → hit
# ----------------------------------------------------------------------------


async def test_first_call_is_miss(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    path, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    assert status == "miss"
    assert (path / ".git").exists()
    assert (path / "README.md").is_file()
    # Clone was invoked once, fetch was NOT.
    assert len(gitlab.clone_calls) == 1
    assert len(gitlab.fetch_calls) == 0


async def test_second_call_is_hit_and_fetches_not_clones(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    path, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    assert status == "hit"
    # Second call: exactly one fetch, no additional clone.
    assert len(gitlab.clone_calls) == 1
    assert len(gitlab.fetch_calls) == 1


async def test_upstream_commit_is_picked_up_on_next_call(
    repo: RepoRef,
    gitlab: _FakeGitLab,
    tmp_path: Path,
    bare_and_initial: tuple[Path, str],
) -> None:
    """After priming the cache, push a new commit to 'upstream'. The
    next ``ensure_warm_clone`` should fetch + reset and the cached
    working tree should contain the new file."""
    cache_root = tmp_path / "cache"
    path, _ = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )

    # Push a new commit to the bare repo via a fresh workdir.
    bare, _ = bare_and_initial
    pusher = tmp_path / "pusher"
    pusher.mkdir()
    subprocess.run(
        ["git", "clone", str(bare), str(pusher)], check=True, capture_output=True
    )
    _git(pusher, "config", "user.email", "pusher@example.com")
    _git(pusher, "config", "user.name", "Pusher")
    _git(pusher, "config", "commit.gpgsign", "false")
    (pusher / "NEWFILE.md").write_text("added later", encoding="utf-8")
    _git(pusher, "add", "NEWFILE.md")
    _git(pusher, "commit", "-m", "add NEWFILE")
    _git(pusher, "push", "origin", "main")

    # Re-access the cache. The fetch+reset path fires.
    path2, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    assert status == "hit"
    assert path2 == path
    # Upstream commit is now in the cached working tree.
    assert (path / "NEWFILE.md").is_file()


# ----------------------------------------------------------------------------
#  refresh=True
# ----------------------------------------------------------------------------


async def test_refresh_true_returns_refresh_status(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    _, status = await ensure_warm_clone(
        repo,
        gitlab,  # type: ignore[arg-type]
        cache_root_override=cache_root,
        refresh=True,
    )
    assert status == "refresh"
    # A fetch was triggered (not just a no-op).
    assert len(gitlab.fetch_calls) == 1


# ----------------------------------------------------------------------------
#  Rebuild paths
# ----------------------------------------------------------------------------


async def test_missing_dot_git_triggers_rebuild(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    path, _ = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    # Simulate corruption: nuke ``.git``.
    import shutil as _sh

    _sh.rmtree(path / ".git")

    path2, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    assert status == "rebuilt"
    assert (path2 / ".git").exists()


async def test_mismatched_sentinel_triggers_rebuild(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    path, _ = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    # Tamper with the sentinel to mimic a bug in clone_path_for.
    sentinel = path / ".d3bs-cache-marker"
    sentinel.write_text("someone.else/different/project\n", encoding="utf-8")

    _, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )
    assert status == "rebuilt"
    # Sentinel restored to correct repo_key.
    assert sentinel.read_text(encoding="utf-8").strip() == (
        f"{repo.host}/{repo.namespace}/{repo.name}"
    )


# ----------------------------------------------------------------------------
#  copy_into
# ----------------------------------------------------------------------------


async def test_copy_into_produces_identical_tree(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    path, _ = await ensure_warm_clone(
        repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
    )

    dest = tmp_path / "sandbox_ws"
    await copy_into(path, dest)
    # Contents mirror the cache.
    assert (dest / ".git").exists()
    assert (dest / "README.md").is_file()
    # Same SHA as the cache — copy didn't alter history.
    src_head = _git(path, "rev-parse", "HEAD").strip()
    dst_head = _git(dest, "rev-parse", "HEAD").strip()
    assert src_head == dst_head


async def test_copy_into_missing_source_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        await copy_into(tmp_path / "nope", tmp_path / "dst")


# ----------------------------------------------------------------------------
#  clone_path_for
# ----------------------------------------------------------------------------


def test_clone_path_layout(repo: RepoRef, tmp_path: Path) -> None:
    p = clone_path_for(repo, cache_root_override=tmp_path)
    assert p == tmp_path / "clones" / repo.host / repo.namespace / repo.name


async def test_nested_namespace_is_handled(gitlab: _FakeGitLab, tmp_path: Path) -> None:
    # GitLab groups can nest — the cache path should honour that.
    repo = RepoRef(
        host="gitlab.example.com",
        namespace="team/sub/nested",
        name="app",
        default_branch="main",
    )
    path, status = await ensure_warm_clone(
        repo, gitlab, cache_root_override=tmp_path  # type: ignore[arg-type]
    )
    assert status == "miss"
    assert "team" in path.parts
    assert "sub" in path.parts
    assert "nested" in path.parts


# ----------------------------------------------------------------------------
#  Concurrency
# ----------------------------------------------------------------------------


async def test_concurrent_warm_clones_serialise(
    repo: RepoRef, gitlab: _FakeGitLab, tmp_path: Path
) -> None:
    """Two concurrent calls on the same repo should both complete
    successfully. Exactly one cold clone happens — the second waits
    for the lock, then sees the cache and does a warm fetch."""
    cache_root = tmp_path / "cache"

    results = await asyncio.gather(
        ensure_warm_clone(
            repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
        ),
        ensure_warm_clone(
            repo, gitlab, cache_root_override=cache_root  # type: ignore[arg-type]
        ),
    )
    statuses = {r[1] for r in results}
    # One miss (the winner), one hit (the loser — saw the winner's cache).
    # With no race on the fetch-path either, they may both be "miss" if
    # they happen to interleave before the lock is released, but that's
    # unusual. Either arrangement is fine; the invariants we care about:
    #   - no exceptions
    #   - exactly one clone operation reached the fake gitlab
    assert "miss" in statuses
    assert len(gitlab.clone_calls) == 1, (
        f"expected exactly 1 clone, got {len(gitlab.clone_calls)}"
    )
