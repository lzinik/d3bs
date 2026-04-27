"""Cache garbage collection.

Manual + age-based cleanup of the on-disk cache so long-running installs
don't accumulate unbounded state.

Two policies, chosen at the CLI level:

  * ``--all``: nuke every cached entry. Equivalent to ``rm -rf``-ing
    ``~/.cache/d3bs/*`` but type-safe (refuses to descend into anything
    outside the cache root) and emits a structured summary.

  * ``--older-than <duration>`` (e.g. ``30d``, ``12h``): walk each tier and
    delete entries whose mtime is older than the cutoff. The clone tier
    is treated specially — we look at ``.git/HEAD``'s mtime as the
    "last touched" signal (it's bumped on every fetch/checkout); other
    tiers use the entry file's own mtime.

Concurrency: takes the same per-entry flock as the live cache layer, so
GC won't tear out a clone someone else is currently reading. The
implementation is best-effort — if the lock can't be acquired within
1 second the entry is skipped (logged, not failed). This means GC during
a hot daemon run is safe; the worst case is "this run did less work than
expected".

Sizing helper ``measure_cache()`` returns a tier-by-tier byte breakdown
without touching anything — used by ``d3bs cache status``.
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from . import cache_root as _cache_root
from .locks import LockTimeoutError, flock_ctx

_log = logging.getLogger(__name__)


# Tier name → subdirectory under cache root.
_TIERS: dict[str, str] = {
    "clones": "clones",
    "profiles": "profiles",
    "contexts": "contexts",
}


@dataclass
class CacheStats:
    """Per-tier byte+entry counts. Used by both `measure_cache` and `clean_cache`."""

    clones_bytes: int = 0
    clones_entries: int = 0
    profiles_bytes: int = 0
    profiles_entries: int = 0
    contexts_bytes: int = 0
    contexts_entries: int = 0
    total_bytes: int = 0
    total_entries: int = 0
    skipped: list[str] = field(default_factory=list)


@dataclass
class CleanReport:
    """Summary returned by `clean_cache`."""

    bytes_freed: int = 0
    entries_removed: int = 0
    skipped: list[str] = field(default_factory=list)


def parse_duration(spec: str) -> float:
    """Parse ``30d`` / ``12h`` / ``45m`` / ``1w`` → seconds.

    Raises ``ValueError`` on bogus input.
    """
    if not spec:
        raise ValueError("empty duration")
    spec = spec.strip().lower()
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
    unit = spec[-1]
    if unit not in units:
        raise ValueError(
            f"duration {spec!r} must end with s/m/h/d/w (got {unit!r})"
        )
    try:
        n = float(spec[:-1])
    except ValueError as e:
        raise ValueError(f"duration {spec!r} prefix is not a number") from e
    if n < 0:
        raise ValueError(f"duration {spec!r} must be non-negative")
    return n * units[unit]


def _dir_size(p: Path) -> int:
    """Sum of file sizes under ``p`` (best-effort; ignores stat() errors)."""
    total = 0
    for root, _dirs, files in os.walk(p, followlinks=False):
        for f in files:
            try:
                total += (Path(root) / f).stat().st_size
            except OSError:
                pass
    return total


def measure_cache(
    *, cache_root_override: str | os.PathLike[str] | None = None
) -> CacheStats:
    """Walk the cache root and return tier-by-tier sizing.

    Read-only — never deletes or modifies anything.
    """
    root = _cache_root(cache_root_override)
    stats = CacheStats()

    # --- clones ---------------------------------------------------------
    clones_root = root / _TIERS["clones"]
    if clones_root.is_dir():
        # Each clone is at <host>/<namespace>/<name>/. Count one entry per
        # leaf directory containing .git.
        for git_dir in clones_root.rglob(".git"):
            if git_dir.is_dir():
                clone_dir = git_dir.parent
                stats.clones_entries += 1
                stats.clones_bytes += _dir_size(clone_dir)

    # --- profiles -------------------------------------------------------
    profiles_root = root / _TIERS["profiles"]
    if profiles_root.is_dir():
        for f in profiles_root.rglob("*.json"):
            stats.profiles_entries += 1
            try:
                stats.profiles_bytes += f.stat().st_size
            except OSError:
                pass

    # --- contexts -------------------------------------------------------
    contexts_root = root / _TIERS["contexts"]
    if contexts_root.is_dir():
        for f in contexts_root.rglob("*.json"):
            stats.contexts_entries += 1
            try:
                stats.contexts_bytes += f.stat().st_size
            except OSError:
                pass

    stats.total_bytes = stats.clones_bytes + stats.profiles_bytes + stats.contexts_bytes
    stats.total_entries = (
        stats.clones_entries + stats.profiles_entries + stats.contexts_entries
    )
    return stats


def _safe_rmtree(p: Path, root: Path) -> int:
    """Remove ``p``, refusing to follow symlinks out of the cache root.

    - Symlinks are unlinked WITHOUT following (we never delete the symlink
      target — only the link itself).
    - Real files / directories are checked: their canonical path must be
      inside ``root``. If not (e.g. a directory junction), we skip and
      log rather than crash the whole sweep.

    Returns bytes freed (best-effort estimate).
    """
    # Symlinks: just unlink the link, do not follow. This is the safety
    # property — a malicious or broken symlink in the cache must never
    # cause us to delete the target file.
    if p.is_symlink():
        try:
            sz = p.lstat().st_size
        except OSError:
            sz = 0
        try:
            p.unlink()
        except OSError as e:
            _log.warning("could not unlink symlink %s: %s", p, e)
            return 0
        return sz

    # Real path: ensure it stays inside the cache root.
    p_real = p.resolve()
    root_real = root.resolve()
    try:
        p_real.relative_to(root_real)
    except ValueError:
        _log.warning(
            "skipping %s: resolved path %s is outside cache root %s",
            p, p_real, root_real,
        )
        return 0
    if not p_real.exists():
        return 0
    size = _dir_size(p_real) if p_real.is_dir() else (
        p_real.stat().st_size if p_real.is_file() else 0
    )
    if p_real.is_dir():
        shutil.rmtree(p_real, ignore_errors=False)
    else:
        p_real.unlink()
    return size


def _entry_age_seconds(p: Path) -> float:
    """Return age (now - mtime) in seconds. -1 if path is missing."""
    try:
        return time.time() - p.stat().st_mtime
    except OSError:
        return -1.0


async def clean_cache(
    *,
    policy: Literal["all", "older-than"] = "all",
    older_than_seconds: float | None = None,
    tiers: list[str] | None = None,
    cache_root_override: str | os.PathLike[str] | None = None,
    dry_run: bool = False,
) -> CleanReport:
    """Reclaim disk space according to ``policy``.

    Parameters
    ----------
    policy:
        ``"all"`` removes every entry in the selected tiers. ``"older-than"``
        removes only entries whose mtime is older than
        ``older_than_seconds``.
    older_than_seconds:
        Required when ``policy == "older-than"``. Cutoff in seconds.
    tiers:
        Subset of ``["clones", "profiles", "contexts"]``. ``None`` = all.
    cache_root_override:
        Pin the cache root (mostly for tests).
    dry_run:
        When True, walk the tree and compute the report without deleting
        anything. Useful for ``d3bs cache clean --dry-run``.
    """
    if policy == "older-than" and older_than_seconds is None:
        raise ValueError("policy='older-than' requires older_than_seconds")
    selected = tiers or list(_TIERS.keys())
    root = _cache_root(cache_root_override)
    report = CleanReport()

    # --- clones ---------------------------------------------------------
    if "clones" in selected:
        clones_root = root / _TIERS["clones"]
        if clones_root.is_dir():
            for git_dir in list(clones_root.rglob(".git")):
                if not git_dir.is_dir():
                    continue
                clone_dir = git_dir.parent
                # Use .git/HEAD mtime as the "last touched" signal — it's
                # bumped on every fetch/checkout, so a stale clone shows up
                # promptly. Falls back to the directory mtime if HEAD
                # somehow doesn't exist.
                head = git_dir / "HEAD"
                age = _entry_age_seconds(head if head.exists() else clone_dir)
                if policy == "older-than" and age < (older_than_seconds or 0):
                    continue
                # Acquire an EXCLUSIVE flock so we don't yank the clone out
                # from under a concurrent reader (orchestrator).
                lock_path = clone_dir / ".lock"
                try:
                    async with flock_ctx(
                        lock_path, exclusive=True, timeout_seconds=1.0
                    ):
                        if dry_run:
                            report.bytes_freed += _dir_size(clone_dir)
                            report.entries_removed += 1
                        else:
                            report.bytes_freed += _safe_rmtree(clone_dir, root)
                            report.entries_removed += 1
                except LockTimeoutError:
                    report.skipped.append(f"clone {clone_dir} (locked)")
                    _log.info("Skipping locked clone %s", clone_dir)

    # --- profiles -------------------------------------------------------
    if "profiles" in selected:
        profiles_root = root / _TIERS["profiles"]
        if profiles_root.is_dir():
            for f in list(profiles_root.rglob("*.json")):
                age = _entry_age_seconds(f)
                if policy == "older-than" and age < (older_than_seconds or 0):
                    continue
                if dry_run:
                    try:
                        report.bytes_freed += f.stat().st_size
                    except OSError:
                        pass
                    report.entries_removed += 1
                else:
                    report.bytes_freed += _safe_rmtree(f, root)
                    report.entries_removed += 1

    # --- contexts -------------------------------------------------------
    if "contexts" in selected:
        contexts_root = root / _TIERS["contexts"]
        if contexts_root.is_dir():
            for f in list(contexts_root.rglob("*.json")):
                age = _entry_age_seconds(f)
                if policy == "older-than" and age < (older_than_seconds or 0):
                    continue
                if dry_run:
                    try:
                        report.bytes_freed += f.stat().st_size
                    except OSError:
                        pass
                    report.entries_removed += 1
                else:
                    report.bytes_freed += _safe_rmtree(f, root)
                    report.entries_removed += 1

    return report


__all__ = [
    "CacheStats",
    "CleanReport",
    "parse_duration",
    "measure_cache",
    "clean_cache",
]
