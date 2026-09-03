"""Tests for `core.cache.gc`: parse_duration, measure_cache, clean_cache.

Originally two files: this one had the branch coverage (the harder-to-reach
paths below), while the happy paths (parse_duration, measure_cache, basic
clean_cache) lived in test_security_hardening.py. Merged into one file here
as part of the Phase 4.4 / M22 test-file fold — same module under test, no
reason to keep them split.

  - `parse_duration` — unit format parsing + rejections
  - `measure_cache` / `clean_cache` happy paths (profiles + contexts tiers,
    dry-run, older-than, tier filter, symlink-escape safety)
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
    parse_duration,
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


# ===========================================================================
#  parse_duration (round-2 audit)
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


class TestParseDuration:
    def test_seconds(self) -> None:
        assert parse_duration("90s") == 90.0

    def test_minutes(self) -> None:
        assert parse_duration("5m") == 300.0

    def test_hours(self) -> None:
        assert parse_duration("2h") == 7200.0

    def test_days(self) -> None:
        assert parse_duration("30d") == 30 * 86400.0

    def test_weeks(self) -> None:
        assert parse_duration("1w") == 604800.0

    def test_rejects_unitless(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("30")

    def test_rejects_negative(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("-3d")

    def test_rejects_unknown_unit(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("3y")

    def test_rejects_empty(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("")


# ===========================================================================
#  measure_cache / clean_cache happy paths (round-2 audit)
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


async def test_measure_cache_empty(tmp_path: Path) -> None:
    stats = measure_cache(cache_root_override=tmp_path)
    assert stats.total_bytes == 0
    assert stats.total_entries == 0


async def test_clean_cache_all(tmp_path: Path) -> None:
    # Lay down a fake cache layout
    profiles = tmp_path / "profiles" / "host" / "ns"
    profiles.mkdir(parents=True)
    (profiles / "repo.json").write_text('{"v": 1}')

    contexts = tmp_path / "contexts" / "host" / "ns" / "repo"
    contexts.mkdir(parents=True)
    (contexts / "TICK-1.json").write_text('{"v": 1}')

    report = await clean_cache(policy="all", cache_root_override=tmp_path)
    assert report.entries_removed == 2
    assert report.bytes_freed > 0
    assert not (profiles / "repo.json").exists()
    assert not (contexts / "TICK-1.json").exists()


async def test_clean_cache_dry_run_does_not_delete(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles" / "host"
    profiles.mkdir(parents=True)
    f = profiles / "x.json"
    f.write_text('{"v": 1}')

    report = await clean_cache(policy="all", cache_root_override=tmp_path, dry_run=True)
    assert report.entries_removed == 1
    assert f.exists()  # untouched


async def test_clean_cache_older_than(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)

    fresh = profiles / "fresh.json"
    fresh.write_text("{}")

    old = profiles / "old.json"
    old.write_text("{}")
    # Backdate "old" by 10 days
    ten_days_ago = time.time() - 10 * 86400
    os.utime(old, (ten_days_ago, ten_days_ago))

    # Cutoff: 5 days. Only "old" should go.
    report = await clean_cache(
        policy="older-than",
        older_than_seconds=5 * 86400,
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert fresh.exists()
    assert not old.exists()


async def test_clean_cache_tier_filter(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p.json").write_text("{}")

    contexts = tmp_path / "contexts"
    contexts.mkdir(parents=True)
    (contexts / "c.json").write_text("{}")

    # Only clean profiles
    report = await clean_cache(
        policy="all",
        tiers=["profiles"],
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert not (profiles / "p.json").exists()
    assert (contexts / "c.json").exists()


async def test_clean_cache_refuses_to_escape_root(tmp_path: Path) -> None:
    # Even if a symlink in the cache points outside, we should not follow it
    # and delete the target. This is the safety property.
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)

    outside = tmp_path.parent / "should_survive.txt"
    outside.write_text("important")

    sneaky = profiles / "sneaky.json"
    try:
        sneaky.symlink_to(outside)
    except OSError:
        pytest.skip("symlinks not supported on this filesystem")

    await clean_cache(policy="all", cache_root_override=tmp_path)
    # The symlink can be removed; the actual outside file must stay.
    assert outside.exists()
