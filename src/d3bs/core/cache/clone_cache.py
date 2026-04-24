"""Tier 1 cache — warm per-repo ``git clone`` reused across solves.

Motivation
----------
A cold ``git clone`` of a 60k-file monorepo takes ~3 minutes over a
typical corp network link, and transfers ~300 MB. Multiply by every
``d3bs solve`` / ``d3bs run explore`` / ``d3bs comments``
invocation and the waste dominates wall-clock for human-interactive
runs. The repo content hasn't changed since 30 seconds ago — only a
handful of refs might have. ``git fetch`` solves that in 1-5 s.

This tier keeps a persistent clone at
``<cache_root>/clones/<host>/<namespace>/<name>/`` and, on each
``ensure_warm_clone()`` call:

  * full clone if the cache is empty / corrupt / points at a different
    origin URL;
  * otherwise: ``git fetch`` + ``git reset --hard origin/<default>``
    to sync.

Then :func:`copy_into` ``cp -a``'s the cached tree into the per-run
sandbox scratch dir. Typical warm-path cost: 5 s fetch + 5-20 s copy
(disk-bound for huge repos; still an order of magnitude faster than a
fresh network clone).

Design invariants
-----------------
* **Credentials never land in the cache's ``.git/config``.** ``clone``
  scrubs post-clone; ``fetch_origin`` uses ``http.extraHeader`` on a
  per-invocation basis. An attacker with FS access to ``$HOME`` would
  see source code (already leaked by the working copy) but NOT a PAT.

* **Locking is per-repo, not global.** Each repo has its own
  ``<clone>/.d3bs-lock`` — two concurrent solves against different
  repos never contend. Two concurrent solves against the same repo
  serialise on the fetch/reset step; a third one that can't acquire
  the exclusive lock within the timeout falls back to an un-cached
  ``/tmp`` clone for that single run rather than blocking indefinitely.

* **Staleness is content-addressed.** ``git fetch`` is cheap — we run
  it every access. No time-based freshness window (see lessons.md L9:
  TTLs cause "why didn't my change take effect?" bugs).

* **Corrupt caches self-heal.** If ``git fetch`` fails (bad repo state,
  origin URL changed, partial clone), we blow away the cache and do a
  fresh clone. This means a user can always ``rm -rf ~/.cache/d3bs/clones``
  to recover without breaking anything.

* **copy_into does not modify the cache.** The cache is reset to
  ``origin/<default_branch>`` before every copy, then copied read-only.
  The per-run sandbox mutates its own copy, never the cache.

Public API
----------
- :func:`clone_path_for` — map ``RepoRef`` → cache directory path.
- :func:`ensure_warm_clone` — produce an up-to-date cached clone
  (full-clone cold path, fetch+reset warm path). Returns the path and
  a :data:`CloneCacheStatus` for observability.
- :func:`copy_into` — ``cp -a`` the cached tree into a fresh
  destination directory.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from ..providers import RepoRef
from . import subdir
from .locks import LockTimeoutError, flock_ctx

if TYPE_CHECKING:
    from ..providers.gitlab import GitLabClient

_log = logging.getLogger(__name__)


# Subdirectory layout under ``<cache_root>/``.
CLONES_SUBDIR = "clones"

# Sentinel filename stored in each cache directory. Presence is the
# "this is a valid d3bs clone cache, not a random directory" marker.
# Contains the repo_key on first populate; ``ensure_warm_clone`` cross-
# checks it and wipes+re-clones if it doesn't match. Defence against a
# bug in ``clone_path_for`` silently serving the wrong repo's tree.
_SENTINEL_FILENAME = ".d3bs-cache-marker"


# Result status for observability / log lines. Callers log this verbatim
# so ``grep`` can tell us which path fired. Five states:
#
#   ``miss``     — cache dir didn't exist; full clone just happened.
#   ``hit``      — cache dir existed and was fresh; fetch-only sync.
#   ``refresh``  — ``--refresh-cache`` flag forced a fetch+reset.
#   ``rebuilt``  — cache existed but was corrupt / wrong repo /
#                  unreadable; wiped and re-cloned.
#   ``bypass``   — lock acquisition timed out; fell back to un-cached
#                  ``/tmp`` clone (no cache write).
CloneCacheStatus = Literal["miss", "hit", "refresh", "rebuilt", "bypass"]


# ----------------------------------------------------------------------------
#  Path helpers
# ----------------------------------------------------------------------------


def clone_path_for(
    repo: RepoRef, *, cache_root_override: str | os.PathLike[str] | None = None
) -> Path:
    """Map a ``RepoRef`` to its cache clone directory.

    Layout mirrors the profile cache: ``<cache_root>/clones/<host>/<namespace>/<name>/``.
    The namespace segment may contain ``/`` (nested GitLab groups); we
    pass it through verbatim so the filesystem handles it as real
    subdirectories — an admin inspecting the cache can recognise what's
    in it without a manifest.
    """
    host = repo.host.lower()
    root = subdir(CLONES_SUBDIR, cache_root_override=cache_root_override)
    return root / host / repo.namespace / repo.name


def _repo_key(repo: RepoRef) -> str:
    """Stable identifier (also used as the sentinel file's contents)."""
    return f"{repo.host.lower()}/{repo.namespace}/{repo.name}"


def _lock_path(cache_path: Path) -> Path:
    """Per-repo advisory-lock file. Sits NEXT TO the cache directory,
    not inside it — so if the cache dir itself has to be recreated
    (``rebuilt`` path) the lock file survives and the lock stays
    acquired across the recreate.
    """
    return cache_path.parent / f".{cache_path.name}.lock"


def _sentinel_path(cache_path: Path) -> Path:
    return cache_path / _SENTINEL_FILENAME


# ----------------------------------------------------------------------------
#  Warm-clone primitive
# ----------------------------------------------------------------------------


async def ensure_warm_clone(
    repo: RepoRef,
    gitlab: "GitLabClient",
    *,
    cache_root_override: str | os.PathLike[str] | None = None,
    refresh: bool = False,
    lock_timeout_seconds: float = 300.0,
) -> tuple[Path, CloneCacheStatus]:
    """Return the path to a warm clone of ``repo``, re-fetching as needed.

    Parameters
    ----------
    repo:
        Target repository (``RepoRef``).
    gitlab:
        Instantiated ``GitLabClient`` with a valid token. Used for the
        cold-clone path (``gitlab.clone``) and the warm fetch path
        (``gitlab.fetch_origin``). Both inject the token via
        ``http.extraHeader`` only — never into ``.git/config``.
    cache_root_override:
        Forwarded to :func:`core.cache.cache_root`. Used by tests
        (``tmp_path``) and by the future ``--cache-root`` CLI flag.
    refresh:
        When True, force a fetch + reset even if the cache looks
        current. Equivalent to the planned ``--refresh-cache`` flag.
    lock_timeout_seconds:
        Upper bound for waiting on another process holding the
        per-repo exclusive lock. Default 5 min — long enough for a
        full cold clone of a large repo to complete in another
        process. On timeout we return a ``bypass`` status and let the
        caller handle the un-cached fallback.

    Returns
    -------
    ``(cached_path, status)`` where ``status`` is one of the values
    in :data:`CloneCacheStatus`.

    Raises
    ------
    RuntimeError:
        Underlying ``git`` operation failed in a way the rebuild path
        couldn't recover from (e.g. network error on the fresh clone).
    """
    cache_path = clone_path_for(repo, cache_root_override=cache_root_override)
    lock_file = _lock_path(cache_path)
    repo_key = _repo_key(repo)

    # Exclusive lock for the whole fetch/reset — a concurrent solve
    # against the same repo waits, then sees our fresh result.
    try:
        async with flock_ctx(
            lock_file, exclusive=True, timeout_seconds=lock_timeout_seconds
        ):
            return await _ensure_warm_clone_locked(
                repo, gitlab, cache_path, repo_key, refresh=refresh
            )
    except LockTimeoutError:
        _log.warning(
            "clone cache lock timeout on %s after %.0fs; caller should fall "
            "back to un-cached clone.",
            lock_file,
            lock_timeout_seconds,
        )
        return cache_path, "bypass"


async def _ensure_warm_clone_locked(
    repo: RepoRef,
    gitlab: "GitLabClient",
    cache_path: Path,
    repo_key: str,
    *,
    refresh: bool,
) -> tuple[Path, CloneCacheStatus]:
    """The locked body of :func:`ensure_warm_clone`. Split out so the
    locking logic is clearly isolated from the git logic — easier to
    reason about, easier to test separately.
    """
    is_valid_cache = _looks_like_valid_cache(cache_path, repo_key)

    if not is_valid_cache:
        # Fresh clone path. Might be a first-ever access (cache missing)
        # OR a rebuild after detecting corruption. Collapse both into
        # one implementation.
        prior_existed = cache_path.exists()
        if prior_existed:
            _log.info(
                "clone cache %s exists but looks invalid; rebuilding.",
                cache_path,
            )
            # Remove EVERYTHING under the cache dir. The lock file lives
            # one level up so this is safe.
            shutil.rmtree(cache_path, ignore_errors=True)
        cache_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

        # Use the provider's clone implementation — it scrubs creds
        # from .git/config post-clone, which is the H2 invariant.
        await gitlab.clone(
            repo, dest=cache_path, branch=repo.default_branch
        )
        _write_sentinel(cache_path, repo_key)
        status: CloneCacheStatus = "rebuilt" if prior_existed else "miss"
        return cache_path, status

    # Warm path: fetch + reset. If either fails, try ONE rebuild; if
    # that also fails, raise.
    try:
        await gitlab.fetch_origin(cache_path)
        await _reset_hard_to_default(cache_path, repo.default_branch)
    except RuntimeError as e:
        _log.warning(
            "clone cache %s failed mid-sync (%s); rebuilding.",
            cache_path,
            e,
        )
        shutil.rmtree(cache_path, ignore_errors=True)
        cache_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        await gitlab.clone(
            repo, dest=cache_path, branch=repo.default_branch
        )
        _write_sentinel(cache_path, repo_key)
        return cache_path, "rebuilt"

    return cache_path, "refresh" if refresh else "hit"


# ----------------------------------------------------------------------------
#  Helpers
# ----------------------------------------------------------------------------


def _looks_like_valid_cache(cache_path: Path, expected_repo_key: str) -> bool:
    """Cheap heuristic: the cache is usable if

      * the directory exists,
      * it contains a ``.git`` subdir,
      * our sentinel file is present,
      * the sentinel's contents match the expected ``repo_key``.

    A mismatched sentinel is how we catch a bug in :func:`clone_path_for`
    or a user who manually swapped clones.
    """
    if not cache_path.is_dir():
        return False
    if not (cache_path / ".git").exists():
        return False
    sentinel = _sentinel_path(cache_path)
    if not sentinel.is_file():
        return False
    try:
        stored = sentinel.read_text(encoding="utf-8").strip()
    except OSError:
        return False
    return stored == expected_repo_key


def _write_sentinel(cache_path: Path, repo_key: str) -> None:
    """Write the marker file post-clone so the cache is recognisable."""
    _sentinel_path(cache_path).write_text(repo_key + "\n", encoding="utf-8")


async def _reset_hard_to_default(cache_path: Path, default_branch: str) -> None:
    """``git -C cache_path reset --hard origin/<default_branch>``.

    Uses a host-side git subprocess with the same minimal-env pattern
    the provider uses — no need for auth (reset is local-only).
    """
    # We don't use ``GitLabClient._run_git`` directly because it's a
    # private method and would couple the cache to the provider class.
    # The subprocess call here is intentionally minimal — no token in
    # the env, no extra flags.
    proc = await asyncio.create_subprocess_exec(
        "git",
        "-C",
        str(cache_path),
        "reset",
        "--hard",
        f"origin/{default_branch}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={
            k: v
            for k, v in os.environ.items()
            if k in ("PATH", "HOME", "LANG", "LC_ALL")
        },
    )
    _, stderr = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(
            f"git reset --hard origin/{default_branch} failed "
            f"(exit={proc.returncode}): "
            f"{stderr.decode('utf-8', errors='replace').strip()}"
        )


# ----------------------------------------------------------------------------
#  Copy into the sandbox workspace
# ----------------------------------------------------------------------------


async def copy_into(
    cached_path: Path,
    dest: Path,
    *,
    timeout_seconds: float = 300.0,
) -> None:
    """Copy the cached clone into ``dest`` with ``cp -a``.

    Using ``cp -a`` (archive) preserves mtimes / modes / symlinks —
    symmetric with a fresh ``git clone``'s output. ``/.`` (slash dot)
    copies contents, not the directory itself.

    Why ``cp`` instead of ``shutil.copytree``:
        * ``shutil.copytree`` in Python 3.8+ with ``dirs_exist_ok=True``
          works, but it's pure-Python (one syscall per file) which is
          slow for a 60k-file monorepo (~8-15 s vs ~3-5 s for ``cp -a``
          on APFS).
        * ``cp -a`` preserves hardlinks between files (some test
          fixtures do this); ``copytree`` deep-copies.
        * ``cp -a`` is available on every POSIX target we support.

    The call runs with a minimised env (no ``LD_PRELOAD`` etc.) because
    an attacker-controllable shell env could otherwise influence the
    subprocess. Doesn't use shell.

    Parameters
    ----------
    cached_path:
        Source — the warm clone directory.
    dest:
        Destination — usually the sandbox workspace path. Created by
        the caller (the sandbox's ``start()`` already does this).
    timeout_seconds:
        Upper bound for the copy. 5 min comfortably covers any
        monorepo under typical disk throughput. Tests override to a
        small value.
    """
    if not cached_path.is_dir():
        raise FileNotFoundError(f"cached_path {cached_path!s} is not a directory")
    dest.mkdir(parents=True, exist_ok=True, mode=0o700)

    # Trailing `/.` copies contents, not the directory itself — so
    # `dest` becomes `cached_path`'s working tree, not `cached_path/<name>`.
    src = f"{cached_path}/."
    proc = await asyncio.create_subprocess_exec(
        "cp",
        "-a",
        src,
        str(dest),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env={
            k: v
            for k, v in os.environ.items()
            if k in ("PATH", "HOME", "LANG", "LC_ALL")
        },
    )
    try:
        _, stderr = await asyncio.wait_for(
            proc.communicate(), timeout=timeout_seconds
        )
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise RuntimeError(
            f"cp -a {cached_path} -> {dest} timed out after "
            f"{timeout_seconds:.0f}s"
        ) from None

    if proc.returncode != 0:
        raise RuntimeError(
            f"cp -a {cached_path} -> {dest} failed "
            f"(exit={proc.returncode}): "
            f"{stderr.decode('utf-8', errors='replace').strip()}"
        )


__all__ = [
    "CLONES_SUBDIR",
    "CloneCacheStatus",
    "clone_path_for",
    "copy_into",
    "ensure_warm_clone",
]
