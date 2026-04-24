"""On-disk cache for d3bs — warm clones, project profiles, and per-ticket context.

This package implements the caching plan agreed in
`~/.claude/plans/twinkly-growing-sifakis.md`. There are three co-operating
tiers, each shipped as its own submodule so they can be enabled / disabled
independently during roll-out:

  Tier 1  —  ``clone_cache``    —  persistent git clone per repo (milestone 4+)
  Tier 2  —  ``profile_cache``  —  detected tech-stack facts (milestone 2+)
  Tier 3  —  ``context_cache``  —  per-ticket ``ContextArgs`` dump (milestone 6+)

Each tier is a plain JSON file or directory tree under
``$XDG_CACHE_HOME/d3bs`` (falling back to ``~/.cache/d3bs`` on systems
that don't set XDG). Keeping the layout greppable and ``rm -rf``-able was an
explicit decision — no SQLite, no opaque blobs. If Tier 3 ever grows enough
files that ``ls`` becomes slow we can migrate it later; for now the
per-ticket JSON files are a dozen bytes apart in the cache directory.

Module layout:

  ``locks.py``    —  ``fcntl.flock``-based locking primitives. Every tier
                     uses an exclusive lock when mutating and a shared lock
                     when reading, so two ``d3bs solve`` processes for
                     the same repo serialise their ``git fetch`` but don't
                     block each other for pure cache reads. Milestone 1.

  ``profile_cache.py``  —  ``ProjectProfile`` data model plus
                            ``load_or_detect()`` / ``invalidate_if_stale()``.
                            Detection is keyed on the SHA-256 of each
                            top-level manifest file (``package.json``,
                            ``pyproject.toml``, ``composer.json``,
                            ``Cargo.toml``, ``go.mod``) so changes to any
                            of those force a re-detect. Anything else — a
                            routine source-file edit — leaves the profile
                            valid. Milestone 2.

  ``clone_cache.py``    —  (Milestone 4) per-repo warm clone.
  ``context_cache.py``  —  (Milestone 6) per-(repo, ticket) context snapshot.

Design invariants (apply to every tier):

  * Cache directories are created with mode ``0o700`` — owner-only. A
    clone cache contains source code that may in turn reference secrets in
    fixtures / config; the profile cache is less sensitive but the ``0o700``
    blanket rule is simpler to audit than per-file ACLs.
  * Cache files are written atomically: write to ``<target>.tmp``, fsync,
    rename over ``<target>``. A crash mid-write cannot leave the cache in a
    half-written state where the next reader sees truncated JSON.
  * The cache root resolution honours, in order: an explicit ``cache_root``
    argument, the ``D3BS_CACHE_ROOT`` env var, ``$XDG_CACHE_HOME/d3bs``,
    and finally ``~/.cache/d3bs``. Tests pass ``cache_root=tmp_path`` to
    isolate the filesystem entirely.
  * Every submodule's public API lives on a module-level function (not a
    class with state). State, when it exists, lives on the JSON file. This
    keeps tests trivial — no fixture constructors, just pass a ``Path``.
"""

from __future__ import annotations

import os
from pathlib import Path


_DEFAULT_CACHE_DIRNAME = "d3bs"


def cache_root(override: str | os.PathLike[str] | None = None) -> Path:
    """Return the d3bs cache root directory, creating it if needed.

    Resolution order (first wins):
      1. Explicit ``override`` argument — used by tests that want total
         isolation, and by any future ``--cache-root`` CLI flag.
      2. ``D3BS_CACHE_ROOT`` environment variable — an escape hatch for
         users on NFS / multi-user hosts who want the cache somewhere other
         than ``$HOME``.
      3. ``$XDG_CACHE_HOME/d3bs`` — the XDG Base Directory spec
         (common on Linux, respected on macOS when set).
      4. ``~/.cache/d3bs`` — the universal fallback.

    The directory is created with mode ``0o700`` on first access. Existing
    directories are not chmod'd (that would be surprising when a user has
    deliberately loosened permissions for, e.g., a shared workstation).

    Parameters
    ----------
    override:
        Optional absolute or relative path. When given, this exact path is
        used; no XDG / env lookups happen. Relative paths are resolved
        against the current working directory — this is intentional so
        tests can pass ``tmp_path`` without extra scaffolding.

    Returns
    -------
    ``Path`` pointing at the cache root. Guaranteed to exist and be a
    directory (or a ``RuntimeError`` was raised because the path exists but
    is a file).
    """
    if override is not None:
        root = Path(override).expanduser()
    else:
        env_override = os.environ.get("D3BS_CACHE_ROOT")
        if env_override:
            root = Path(env_override).expanduser()
        else:
            xdg = os.environ.get("XDG_CACHE_HOME")
            if xdg:
                root = Path(xdg) / _DEFAULT_CACHE_DIRNAME
            else:
                root = Path.home() / ".cache" / _DEFAULT_CACHE_DIRNAME

    # Ensure the directory exists. If something non-directory occupies the
    # path, surface a precise error — silently falling back to a different
    # location would be worse (the user's cache writes would land somewhere
    # unexpected).
    if root.exists() and not root.is_dir():
        raise RuntimeError(
            f"cache_root {root!s} exists but is not a directory. "
            f"Remove it or set D3BS_CACHE_ROOT to an alternate path."
        )
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    return root


def subdir(name: str, *, cache_root_override: str | os.PathLike[str] | None = None) -> Path:
    """Return ``cache_root() / <name>``, creating it with mode 0o700 if needed.

    Used by each tier to host its per-tier subdirectory (``clones/``,
    ``profiles/``, ``contexts/``). Single chokepoint keeps the mode / create
    logic consistent — adding a new tier is a one-line change.
    """
    d = cache_root(cache_root_override) / name
    d.mkdir(parents=True, exist_ok=True, mode=0o700)
    return d


__all__ = ["cache_root", "subdir"]
