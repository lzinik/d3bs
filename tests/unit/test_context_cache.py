"""Tests for ``d3bs.core.cache.context_cache`` — Tier-3 per-ticket context cache.

Coverage:
  1. store_and_load_round_trip        — write outputs, read them back
  2. load_returns_none_on_miss        — missing ticket returns None
  3. is_fresh_on_match                — same timestamp + same shas → True
  4. stale_when_ticket_updated        — newer ticket timestamp → False
  5. stale_when_file_changed          — file sha differs → False
  6. stale_when_file_missing          — file no longer exists → False
  7. stale_when_no_ticket_timestamp   — None timestamps → file-only check
  8. store_creates_directory_tree     — missing parent dirs are auto-created
"""

from __future__ import annotations

from pathlib import Path

import pytest

from d3bs.core.cache.context_cache import (
    CachedContext,
    context_cache_path,
    is_context_fresh,
    load_context,
    store_context,
)
from d3bs.core.providers import RepoRef


pytestmark = pytest.mark.asyncio


@pytest.fixture
def repo() -> RepoRef:
    return RepoRef(host="gitlab.example.com", namespace="team/ns", name="myrepo")


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    ws = tmp_path / "workspace"
    ws.mkdir()
    return ws


# ---------------------------------------------------------------------------
# 1. Round-trip: store then load
# ---------------------------------------------------------------------------


async def test_store_and_load_round_trip(
    repo: RepoRef, workspace: Path, tmp_path: Path
) -> None:
    outputs = {
        "relevant_files": ["/workspace/src/app.py"],
        "summary": "Found the main module",
    }
    # Write a relevant file so store_context can hash it.
    src = workspace / "workspace" / "src"
    src.mkdir(parents=True)
    (src / "app.py").write_text("print('hello')", encoding="utf-8")

    await store_context(
        repo,
        "PROJ-1",
        outputs,
        workspace=workspace,
        ticket_updated_at="2026-04-22T11:00:00Z",
        cache_root_override=str(tmp_path / "cache"),
    )

    loaded = await load_context(
        repo, "PROJ-1", cache_root_override=str(tmp_path / "cache")
    )

    assert loaded is not None
    assert loaded.ticket_id == "PROJ-1"
    assert loaded.ticket_updated_at == "2026-04-22T11:00:00Z"
    assert loaded.outputs["summary"] == "Found the main module"


# ---------------------------------------------------------------------------
# 2. Miss: ticket not in cache
# ---------------------------------------------------------------------------


async def test_load_returns_none_on_miss(repo: RepoRef, tmp_path: Path) -> None:
    result = await load_context(
        repo, "DOES-NOT-EXIST", cache_root_override=str(tmp_path / "cache")
    )
    assert result is None


# ---------------------------------------------------------------------------
# 3. is_context_fresh — all matches
# ---------------------------------------------------------------------------


def test_is_fresh_on_match(workspace: Path) -> None:
    # Write a file and compute its sha.
    f = workspace / "mod.py"
    f.write_text("x = 1", encoding="utf-8")

    import hashlib
    sha = "sha256:" + hashlib.sha256(b"x = 1").hexdigest()

    cached = CachedContext(
        ticket_id="T-1",
        ticket_updated_at="2026-04-22T10:00:00Z",
        relevant_file_shas={"/mod.py": sha},
        outputs={},
    )

    assert is_context_fresh(cached, "2026-04-22T10:00:00Z", workspace) is True


# ---------------------------------------------------------------------------
# 4. Stale — ticket updated after cache
# ---------------------------------------------------------------------------


def test_stale_when_ticket_updated(workspace: Path) -> None:
    cached = CachedContext(
        ticket_id="T-2",
        ticket_updated_at="2026-04-22T10:00:00Z",
        relevant_file_shas={},
        outputs={},
    )
    # ticket_updated_at is newer than cached
    assert is_context_fresh(cached, "2026-04-22T11:00:00Z", workspace) is False


# ---------------------------------------------------------------------------
# 5. Stale — file content changed
# ---------------------------------------------------------------------------


def test_stale_when_file_changed(workspace: Path) -> None:
    f = workspace / "utils.py"
    f.write_text("y = 2", encoding="utf-8")

    # Store an INCORRECT sha (as if the file had different content).
    wrong_sha = "sha256:" + "a" * 64

    cached = CachedContext(
        ticket_id="T-3",
        ticket_updated_at=None,
        relevant_file_shas={"/utils.py": wrong_sha},
        outputs={},
    )

    assert is_context_fresh(cached, None, workspace) is False


# ---------------------------------------------------------------------------
# 6. Stale — file no longer exists
# ---------------------------------------------------------------------------


def test_stale_when_file_missing(workspace: Path) -> None:
    # File tracked in cache but not present on disk.
    cached = CachedContext(
        ticket_id="T-4",
        ticket_updated_at=None,
        relevant_file_shas={"/gone.py": "sha256:" + "b" * 64},
        outputs={},
    )

    assert is_context_fresh(cached, None, workspace) is False


# ---------------------------------------------------------------------------
# 7. No ticket timestamps — file-only check still works
# ---------------------------------------------------------------------------


def test_stale_when_no_ticket_timestamp_and_file_unchanged(workspace: Path) -> None:
    f = workspace / "core.py"
    content = b"def foo(): pass\n"
    f.write_bytes(content)

    import hashlib
    sha = "sha256:" + hashlib.sha256(content).hexdigest()

    cached = CachedContext(
        ticket_id="T-5",
        ticket_updated_at=None,      # no timestamp
        relevant_file_shas={"/core.py": sha},
        outputs={},
    )

    # Both timestamps None → skip timestamp check, only validate files.
    assert is_context_fresh(cached, None, workspace) is True


# ---------------------------------------------------------------------------
# 8. store_context creates directory tree
# ---------------------------------------------------------------------------


async def test_store_creates_directory_tree(
    repo: RepoRef, workspace: Path, tmp_path: Path
) -> None:
    # Use a deeply nested cache root that doesn't exist yet.
    deep_cache = tmp_path / "a" / "b" / "c" / "cache"
    assert not deep_cache.exists()

    outputs = {"relevant_files": [], "summary": "ok"}
    await store_context(
        repo,
        "DEEP-1",
        outputs,
        workspace=workspace,
        ticket_updated_at=None,
        cache_root_override=str(deep_cache),
    )

    path = context_cache_path(repo, "DEEP-1", cache_root_override=str(deep_cache))
    assert path.exists(), f"Expected cache file at {path}"
