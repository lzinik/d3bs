"""Tier 3 cache — per-ticket ``context_gatherer`` outputs.

Motivation
----------
The ``context_gatherer`` stage is the most expensive LLM step (~30-60 s and
~5 k tokens per run). Its outputs are fully deterministic given:

  1. The ticket content (captured as ``ticket_updated_at``).
  2. The content of every file it deemed "relevant" (captured as
     ``relevant_file_shas``).

If neither has changed since the last run, we can replay the cached outputs
and skip the LLM call entirely.

Cache layout
------------

    ~/.cache/d3bs/
    └── contexts/
        └── <host>/<namespace>/<name>/
            └── <ticket_id>.json

One JSON file per (repo, ticket). Files are written atomically (write-to-.tmp,
fsync, rename) — a crash mid-write never leaves truncated JSON.

Freshness rules
---------------

  * ``ticket_updated_at`` (string ISO 8601 UTC): if the ticket has been edited
    more recently than the cache was built, the cache is stale. The comparison
    is string-safe because both values are UTC ISO 8601 (lexicographic order
    matches chronological order). When either value is ``None`` the timestamp
    check is skipped — only the file-sha check runs.

  * ``relevant_file_shas`` (dict mapping absolute workspace path → sha256
    digest): each path is re-resolved as ``workspace / path.lstrip("/")``.
    Any mismatch or missing file → stale.

Locking
-------
  * ``load_context``: shared (reader) flock.
  * ``store_context``: exclusive (writer) flock.

Lock file: ``<context_dir>/.lock`` (one per repo, not per ticket, so the lock
covers the whole context subdirectory for that repo).

File hashing
------------
SHA-256 over 64 KiB chunks, prefixed with ``sha256:`` for forward-compatibility
if we ever add a second hash. Implemented in pure stdlib — no dependencies.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from . import subdir
from .locks import flock_ctx

if TYPE_CHECKING:
    from ..providers import RepoRef

_log = logging.getLogger(__name__)

# Current schema version. Bump when fields change in a breaking way.
CONTEXT_VERSION = 1

# Subdirectory under the cache root.
CONTEXTS_SUBDIR = "contexts"


# ----------------------------------------------------------------------------
#  Data model
# ----------------------------------------------------------------------------


class CachedContext(BaseModel):
    """Cached context_gatherer output for a single (repo, ticket) pair."""

    version: int = CONTEXT_VERSION
    ticket_id: str
    ticket_updated_at: str | None = Field(
        default=None,
        description="ISO 8601 UTC timestamp of the ticket at cache time, or None.",
    )
    cached_at: str = Field(
        default_factory=lambda: datetime.now(UTC).isoformat(),
        description="ISO 8601 UTC timestamp of when the cache entry was written.",
    )
    relevant_file_shas: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Absolute workspace path → sha256:<hex> for each file the "
            "context_gatherer identified as relevant. Used for staleness checks."
        ),
    )
    outputs: dict[str, Any] = Field(
        default_factory=dict,
        description="Full context_gatherer stage outputs dict.",
    )


# ----------------------------------------------------------------------------
#  Internal helpers
# ----------------------------------------------------------------------------


def _sha256_file(path: Path) -> str:
    """Return ``sha256:<hex>`` for the file at ``path``.

    Reads in 64 KiB chunks — large files don't balloon memory.
    """
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(64 * 1024), b""):
            h.update(chunk)
    return f"sha256:{h.hexdigest()}"


def _context_dir(
    repo: RepoRef,
    *,
    cache_root_override: str | None = None,
) -> Path:
    """Return the per-repo context directory (created if needed)."""
    root = subdir(CONTEXTS_SUBDIR, cache_root_override=cache_root_override)
    host = repo.host.lower()
    d = root / host / repo.namespace / repo.name
    d.mkdir(parents=True, exist_ok=True, mode=0o700)
    return d


def _atomic_write_json(path: Path, payload: dict) -> None:
    """Write ``payload`` to ``path`` atomically via tmp-file + rename."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp_fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True, indent=2, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def _load_json_safe(path: Path) -> dict | None:
    """Read and parse JSON, returning None on any failure."""
    try:
        with path.open("r", encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as e:
        _log.warning("Context cache file %s is unreadable (%s); treating as miss.", path, e)
        return None


# ----------------------------------------------------------------------------
#  Public API
# ----------------------------------------------------------------------------


def context_cache_path(
    repo: RepoRef,
    ticket_id: str,
    *,
    cache_root_override: str | None = None,
) -> Path:
    """Return the path for a ticket's context cache file.

    The file may not exist yet; callers should treat a missing file as a cache
    miss rather than an error.
    """
    ctx_dir = _context_dir(repo, cache_root_override=cache_root_override)
    # Sanitise the ticket_id so it's safe as a filename component. Replace any
    # filesystem-hostile chars (/, :, NUL) with underscores.
    safe_id = ticket_id.replace("/", "_").replace(":", "_").replace("\x00", "_")
    return ctx_dir / f"{safe_id}.json"


async def load_context(
    repo: RepoRef,
    ticket_id: str,
    *,
    cache_root_override: str | None = None,
) -> CachedContext | None:
    """Load cached context for (repo, ticket_id). Returns None on miss.

    Acquires a shared (reader) lock for the duration of the file read so
    concurrent reads don't block each other but a concurrent write waits.
    """
    cache_path = context_cache_path(repo, ticket_id, cache_root_override=cache_root_override)
    ctx_dir = cache_path.parent
    lock_path = ctx_dir / ".lock"

    try:
        async with flock_ctx(lock_path, exclusive=False):
            raw = await asyncio.to_thread(_load_json_safe, cache_path)
    except Exception as e:  # noqa: BLE001
        _log.warning("Context cache load error for %s/%s: %s", repo, ticket_id, e)
        return None

    if raw is None:
        return None

    try:
        return CachedContext.model_validate(raw)
    except Exception as e:  # noqa: BLE001
        _log.warning(
            "Context cache %s failed validation (%s); treating as miss.", cache_path, e
        )
        return None


async def store_context(
    repo: RepoRef,
    ticket_id: str,
    outputs: dict,
    workspace: Path,
    ticket_updated_at: str | None,
    *,
    cache_root_override: str | None = None,
) -> None:
    """Store context_gatherer outputs to the Tier-3 cache.

    Hashes every file listed in ``outputs.get("relevant_files", [])``
    to build the staleness check table. The hashing and disk write both
    happen under an exclusive lock so concurrent writers serialise safely.

    Parameters
    ----------
    repo:
        Identifies which repo subdirectory to write into.
    ticket_id:
        Used as the filename (sanitised).
    outputs:
        The full context_gatherer stage outputs dict.
    workspace:
        Absolute host path to the sandbox workspace. File paths in
        ``relevant_files`` are resolved relative to this.
    ticket_updated_at:
        ISO 8601 UTC string for the ticket's last-updated timestamp, or
        None when unavailable.
    cache_root_override:
        Forwarded to the cache root resolver (used by tests).
    """
    cache_path = context_cache_path(repo, ticket_id, cache_root_override=cache_root_override)
    ctx_dir = cache_path.parent
    lock_path = ctx_dir / ".lock"

    async def _build_and_write() -> None:
        # Hash relevant files.
        relevant_files: list[str] = outputs.get("relevant_files", []) or []
        file_shas: dict[str, str] = {}
        for abs_path in relevant_files:
            if not isinstance(abs_path, str):
                continue
            rel = abs_path.lstrip("/")
            host_path = workspace / rel
            try:
                sha = await asyncio.to_thread(_sha256_file, host_path)
                file_shas[abs_path] = sha
            except OSError as e:
                _log.debug("Could not hash relevant file %s: %s", host_path, e)

        entry = CachedContext(
            ticket_id=ticket_id,
            ticket_updated_at=ticket_updated_at,
            relevant_file_shas=file_shas,
            outputs=outputs,
        )
        payload = entry.model_dump(mode="json")
        await asyncio.to_thread(_atomic_write_json, cache_path, payload)

    try:
        async with flock_ctx(lock_path, exclusive=True):
            await _build_and_write()
    except Exception as e:  # noqa: BLE001
        _log.warning("Context cache store error for %s/%s: %s", repo, ticket_id, e)
        raise


def is_context_fresh(
    cached: CachedContext,
    ticket_updated_at: str | None,
    workspace: Path,
) -> bool:
    """Return True if the cached context is still valid.

    A cache entry becomes stale when:
      - ``ticket_updated_at`` is newer than ``cached.ticket_updated_at``
        (the ticket was edited after the cache was built). String ISO-8601 UTC
        comparison is correct here since lexicographic order == chronological
        order for UTC timestamps in this format.
      - Any file in ``relevant_file_shas`` no longer exists on disk.
      - Any file's current sha differs from the stored sha.

    When both timestamps are None, the timestamp check is skipped and only
    file content is validated.
    """
    # 1. Ticket timestamp check.
    if (
        ticket_updated_at is not None
        and cached.ticket_updated_at is not None
        and ticket_updated_at > cached.ticket_updated_at
    ):
        return False

    # 2. File content check.
    for abs_path, expected_sha in cached.relevant_file_shas.items():
        rel = abs_path.lstrip("/")
        host_path = workspace / rel
        if not host_path.is_file():
            return False
        try:
            actual_sha = _sha256_file(host_path)
        except OSError:
            return False
        if actual_sha != expected_sha:
            return False

    return True


__all__ = [
    "CONTEXT_VERSION",
    "CONTEXTS_SUBDIR",
    "CachedContext",
    "context_cache_path",
    "is_context_fresh",
    "load_context",
    "store_context",
]
