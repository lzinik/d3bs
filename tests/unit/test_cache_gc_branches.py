"""Branch-coverage tests for `core.cache.gc`.

The existing `test_security_hardening.py` covers the happy paths
(parse_duration, measure_cache, basic clean_cache). This file fills in
the harder-to-reach branches:

  - Clone-tier sweep: HEAD-mtime path, dry-run path, locked-clone skip
  - `_safe_rmtree` path-escape protection (dir + file)
  - `measure_cache` with a populated clones tier
  - `clean_cache` with a non-existent cache root (no-op)

All filesystem operations stay inside `tmp_path`. Locking is exercised
with the real flock primitives where possible, monkeypatched to time out
where we want the skip branch.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from d3bs.core.cache import gc as gc_mod
from d3bs.core.cache.gc import (
    CleanReport,
    _safe_rmtree,
    clean_cache,
    measure_cache,
)
from d3bs.core.cache.locks import LockTimeoutError

# ----------------------------------------------------------------------------
#  Helpers
# ----------------------------------------------------------------------------


def _make_clone(root: Path, host: str, ns: str, name: str) -> Path:
    """Synthesize a fake clone directory with a realistic .git layout."""
    clone = root / "clones" / host / ns / name
    git = clone / ".git"
    git.mkdir(parents=True)
    (git / "HEAD").write_text("ref: refs/heads/main\n")
    (clone / "README.md").write_text("hello world\n")
    return clone


# ----------------------------------------------------------------------------
#  measure_cache — clones tier
# ----------------------------------------------------------------------------


def test_measure_cache_counts_clones(tmp_path: Path) -> None:
    """A populated clones tier is enumerated and sized."""
    _make_clone(tmp_path, "gitlab.example.com", "team", "app")
    _make_clone(tmp_path, "gitlab.example.com", "team", "lib")

    stats = measure_cache(cache_root_override=tmp_path)
    assert stats.clones_entries == 2
    assert stats.clones_bytes > 0
    assert stats.total_entries == 2
    assert stats.total_bytes == stats.clones_bytes


def test_measure_cache_missing_root_is_zero(tmp_path: Path) -> None:
    """Cache root that doesn't exist yields a zero-stat result."""
    missing = tmp_path / "does-not-exist"
    stats = measure_cache(cache_root_override=missing)
    assert stats.total_entries == 0
    assert stats.total_bytes == 0
    assert stats.skipped == []


# ----------------------------------------------------------------------------
#  clean_cache — clones tier branches
# ----------------------------------------------------------------------------


async def test_clean_cache_clones_dry_run_keeps_files(tmp_path: Path) -> None:
    """Dry-run on a clones tier reports the clone but doesn't delete it."""
    clone = _make_clone(tmp_path, "h", "n", "a")

    report = await clean_cache(
        policy="all",
        tiers=["clones"],
        cache_root_override=tmp_path,
        dry_run=True,
    )
    assert report.entries_removed == 1
    assert report.bytes_freed > 0
    assert clone.exists()  # untouched
    assert (clone / "README.md").exists()


async def test_clean_cache_clones_real_delete(tmp_path: Path) -> None:
    """Real run: clones get rmtree'd, parent dir survives."""
    clone = _make_clone(tmp_path, "h", "n", "a")

    report = await clean_cache(
        policy="all",
        tiers=["clones"],
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert report.bytes_freed > 0
    assert not clone.exists()


async def test_clean_cache_clones_older_than_skips_fresh(tmp_path: Path) -> None:
    """A freshly-touched clone (HEAD mtime now) is skipped under older-than."""
    fresh = _make_clone(tmp_path, "h", "n", "fresh")
    stale = _make_clone(tmp_path, "h", "n", "stale")
    # Backdate the stale clone's HEAD by 30 days.
    stale_head = stale / ".git" / "HEAD"
    far_past = time.time() - 30 * 86400
    os.utime(stale_head, (far_past, far_past))

    # Cutoff: 14 days. Only `stale` should go.
    report = await clean_cache(
        policy="older-than",
        older_than_seconds=14 * 86400,
        tiers=["clones"],
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert fresh.exists()
    assert not stale.exists()


async def test_clean_cache_clones_skipped_when_locked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the per-clone flock can't be acquired in time, we skip and log it.

    Implementation note: `flock_ctx` is the real production primitive — we
    monkeypatch it to raise `LockTimeoutError` so we can test the skip
    path deterministically without racing on flocks.
    """
    _make_clone(tmp_path, "h", "n", "a")

    # Async generator stand-in: replace flock_ctx with one that always
    # raises LockTimeoutError on entry.
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def boom_lock(path, *_args, **_kwargs):  # type: ignore[no-untyped-def]
        raise LockTimeoutError(path, 1.0)
        # Keep it a generator function for the decorator.
        yield  # pragma: no cover

    monkeypatch.setattr(gc_mod, "flock_ctx", boom_lock)

    report = await clean_cache(
        policy="all",
        tiers=["clones"],
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 0
    assert report.bytes_freed == 0
    assert len(report.skipped) == 1
    assert "(locked)" in report.skipped[0]


async def test_clean_cache_invalid_policy_combo_raises(tmp_path: Path) -> None:
    """`policy="older-than"` requires `older_than_seconds`."""
    with pytest.raises(ValueError, match="older_than_seconds"):
        await clean_cache(policy="older-than", cache_root_override=tmp_path)


async def test_clean_cache_skips_non_dir_git_path(tmp_path: Path) -> None:
    """A `.git` *file* (worktree marker) is skipped — only `.git` dirs are clones."""
    clones_root = tmp_path / "clones" / "h" / "n" / "worktree"
    clones_root.mkdir(parents=True)
    (clones_root / ".git").write_text("gitdir: /elsewhere\n")  # NOT a directory

    report = await clean_cache(
        policy="all",
        tiers=["clones"],
        cache_root_override=tmp_path,
    )
    # Worktree-marker is not a real clone, so nothing was removed.
    assert report.entries_removed == 0
    assert (clones_root / ".git").exists()


# ----------------------------------------------------------------------------
#  _safe_rmtree — direct unit tests of the safety property
# ----------------------------------------------------------------------------


def test_safe_rmtree_unlinks_symlink_without_following(tmp_path: Path) -> None:
    """Symlinks are unlinked at the link, never via the target."""
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    real_target = tmp_path / "outside_target.txt"
    real_target.write_text("important")

    link = cache_root / "link"
    try:
        link.symlink_to(real_target)
    except OSError:
        pytest.skip("symlinks unsupported on this filesystem")

    freed = _safe_rmtree(link, root=cache_root)
    # The link is gone; the target survives.
    assert not link.exists() and not link.is_symlink()
    assert real_target.exists()
    # Best-effort size: should be a small non-negative integer.
    assert freed >= 0


def test_safe_rmtree_skips_outside_root(tmp_path: Path) -> None:
    """If the resolved path lands outside the cache root, refuse to delete."""
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    outside_dir = tmp_path / "outside_dir"
    outside_dir.mkdir()
    (outside_dir / "important.txt").write_text("don't delete me")

    # Pass a path that resolves outside `cache_root`. Use the absolute path
    # directly — `_safe_rmtree` resolves and checks `relative_to(root)`.
    freed = _safe_rmtree(outside_dir, root=cache_root)
    assert freed == 0
    assert outside_dir.exists()
    assert (outside_dir / "important.txt").read_text() == "don't delete me"


def test_safe_rmtree_handles_missing_path(tmp_path: Path) -> None:
    """If the resolved path doesn't exist, return 0 silently."""
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    ghost = cache_root / "ghost.json"
    # The path doesn't exist, but is_symlink() is False so the "outside root"
    # check runs, p_real.exists() returns False, and we return 0.
    freed = _safe_rmtree(ghost, root=cache_root)
    assert freed == 0


def test_safe_rmtree_handles_unlink_oserror_on_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An OSError during symlink unlink is logged, not raised."""
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    real_target = tmp_path / "outside.txt"
    real_target.write_text("data")

    link = cache_root / "link"
    try:
        link.symlink_to(real_target)
    except OSError:
        pytest.skip("symlinks unsupported on this filesystem")

    # Force `Path.unlink` to fail on the symlink path. Using the class so
    # our patched method receives a Path instance as `self`.
    real_unlink = Path.unlink

    def fake_unlink(self: Path, *args, **kwargs):  # type: ignore[no-untyped-def]
        if self == link:
            raise OSError("permission denied")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fake_unlink)
    freed = _safe_rmtree(link, root=cache_root)
    assert freed == 0
    assert link.is_symlink()  # we couldn't remove it; that's fine


# ----------------------------------------------------------------------------
#  CleanReport defaults — ensure construction is sane
# ----------------------------------------------------------------------------


def test_clean_report_defaults() -> None:
    r = CleanReport()
    assert r.bytes_freed == 0
    assert r.entries_removed == 0
    assert r.skipped == []
