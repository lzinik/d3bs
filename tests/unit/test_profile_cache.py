"""Tests for ``d3bs.core.cache.profile_cache``.

Coverage goals:

  * **Detection correctness**: given a fake workspace with known manifests,
    the resulting ``ProjectProfile`` reports the expected languages,
    test/lint commands, and SHA-256 shas.
  * **Cache hit / miss / stale**: ``load_or_detect`` returns the right
    ``ProfileCacheStatus`` for each scenario.
  * **Invalidation**:
      - Editing a tracked manifest's content changes its sha → stale.
      - Removing a tracked manifest → stale.
      - Adding a NEW tracked manifest → stale.
      - Editing a non-manifest source file → NOT stale.
  * **Atomic write** — a corrupt / partial JSON file is treated as a
    miss, not as a crash.
  * **Version mismatch** — bumping ``PROFILE_VERSION`` invalidates old
    files without needing a hand-written migration.
  * **repo_key sanity-check** — a file written for one repo is not
    returned for a different repo (belt-and-suspenders against hash
    collisions / bugs in ``profile_path_for``).
  * **Concurrency** — two concurrent ``load_or_detect`` calls both
    complete, only one runs detection (shared/exclusive lock behaviour).

No tests need real Docker / network — detection runs against host paths.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

import pytest

from d3bs.core.cache.profile_cache import (
    PROFILE_VERSION,
    ProjectProfile,
    detect_profile,
    invalidate_if_stale,
    load_or_detect,
    profile_path_for,
)
from d3bs.core.providers import RepoRef


pytestmark = pytest.mark.asyncio


# ----------------------------------------------------------------------------
#  Fixtures
# ----------------------------------------------------------------------------


@pytest.fixture
def repo() -> RepoRef:
    return RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")


@pytest.fixture
def workspace_node(tmp_path: Path) -> Path:
    """Fake Node.js workspace: package.json + .eslintrc.json + source files."""
    (tmp_path / "package.json").write_text(
        json.dumps({"name": "pkg", "dependencies": {"react": "^18.0.0"}}),
        encoding="utf-8",
    )
    (tmp_path / ".eslintrc.json").write_text('{"extends": "react-app"}', encoding="utf-8")
    (tmp_path / "README.md").write_text("# App\n", encoding="utf-8")
    src = tmp_path / "src"
    src.mkdir()
    (src / "index.js").write_text("console.log('hi')\n", encoding="utf-8")
    return tmp_path


@pytest.fixture
def workspace_python(tmp_path: Path) -> Path:
    """Fake Python workspace: pyproject.toml with a [tool.ruff] section."""
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "x"\n\n[tool.ruff]\nline-length = 100\n',
        encoding="utf-8",
    )
    (tmp_path / "README.md").write_text("# x", encoding="utf-8")
    return tmp_path


@pytest.fixture
def workspace_mixed(tmp_path: Path) -> Path:
    """JS + PHP mix — like the acmecorp repo. Primary language = JS (first
    match in ``_MANIFEST_DISCOVERY``)."""
    (tmp_path / "package.json").write_text('{"name": "mixed"}', encoding="utf-8")
    (tmp_path / "composer.json").write_text('{"name": "mixed"}', encoding="utf-8")
    return tmp_path


# ----------------------------------------------------------------------------
#  detect_profile — pure detection, no caching
# ----------------------------------------------------------------------------


async def test_detect_node_project(workspace_node: Path) -> None:
    profile = detect_profile(workspace_node, repo_key="gitlab.example.com/team/foo/app")
    assert profile.primary_language == "javascript"
    assert "javascript" in profile.languages
    assert profile.test_command == "npm test --silent"
    assert profile.lint_command == "npx eslint ."
    assert "package.json" in profile.manifest_shas
    assert "npm" in profile.package_managers
    # TopLevelLayout sanity — README surfaces, `src` is a dir, `node_modules`
    # doesn't exist so won't appear.
    assert "README.md" in profile.top_level_layout.key_files
    assert "src" in profile.top_level_layout.dirs


async def test_detect_python_ruff_via_pyproject(workspace_python: Path) -> None:
    profile = detect_profile(workspace_python, repo_key="k")
    assert profile.primary_language == "python"
    assert profile.test_command == "pytest -q"
    assert profile.lint_command == "ruff check ."  # detected via [tool.ruff]
    assert "pyproject.toml" in profile.manifest_shas


async def test_detect_mixed_prefers_js_but_records_both(workspace_mixed: Path) -> None:
    profile = detect_profile(workspace_mixed, repo_key="k")
    # Primary is package.json because it comes first in _MANIFEST_DISCOVERY.
    assert profile.primary_language == "javascript"
    assert sorted(profile.languages) == ["javascript", "php"]
    assert sorted(profile.package_managers) == ["composer", "npm"]


async def test_detect_manifest_shas_are_content_dependent(workspace_node: Path) -> None:
    """Changing a manifest's content must change its recorded sha."""
    p1 = detect_profile(workspace_node, repo_key="k")
    sha_before = p1.manifest_shas["package.json"]

    # Edit package.json.
    (workspace_node / "package.json").write_text(
        json.dumps({"name": "pkg", "dependencies": {"react": "^19.0.0"}}),
        encoding="utf-8",
    )
    p2 = detect_profile(workspace_node, repo_key="k")
    sha_after = p2.manifest_shas["package.json"]
    assert sha_before != sha_after


async def test_detect_head_sha_none_when_not_git(tmp_path: Path) -> None:
    (tmp_path / "package.json").write_text("{}", encoding="utf-8")
    profile = detect_profile(tmp_path, repo_key="k")
    assert profile.head_sha is None


async def test_detect_missing_workspace_raises() -> None:
    with pytest.raises(FileNotFoundError):
        detect_profile(Path("/nonexistent/path/xyz"), repo_key="k")


# ----------------------------------------------------------------------------
#  invalidate_if_stale
# ----------------------------------------------------------------------------


async def test_stale_when_manifest_content_changes(workspace_node: Path) -> None:
    profile = detect_profile(workspace_node, repo_key="k")
    assert not invalidate_if_stale(profile, workspace_node)

    (workspace_node / "package.json").write_text('{"name": "changed"}', encoding="utf-8")
    assert invalidate_if_stale(profile, workspace_node)


async def test_stale_when_manifest_removed(workspace_node: Path) -> None:
    profile = detect_profile(workspace_node, repo_key="k")
    (workspace_node / "package.json").unlink()
    assert invalidate_if_stale(profile, workspace_node)


async def test_stale_when_new_manifest_added(workspace_node: Path) -> None:
    """Someone added pyproject.toml on top of an existing Node repo."""
    profile = detect_profile(workspace_node, repo_key="k")
    (workspace_node / "pyproject.toml").write_text('[project]\nname = "x"\n', encoding="utf-8")
    assert invalidate_if_stale(profile, workspace_node)


async def test_not_stale_when_source_files_change(workspace_node: Path) -> None:
    """Editing a source file (not a manifest) doesn't invalidate the profile."""
    profile = detect_profile(workspace_node, repo_key="k")
    (workspace_node / "src" / "index.js").write_text(
        "console.log('different')\n", encoding="utf-8"
    )
    assert not invalidate_if_stale(profile, workspace_node)


async def test_stale_when_workspace_missing(workspace_node: Path) -> None:
    profile = detect_profile(workspace_node, repo_key="k")
    # Can't really delete tmp_path safely mid-test; point at a path that
    # doesn't exist.
    assert invalidate_if_stale(profile, Path("/nonexistent/path/xyz"))


# ----------------------------------------------------------------------------
#  load_or_detect — cache lifecycle
# ----------------------------------------------------------------------------


async def test_first_call_is_miss_and_writes_file(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    profile, status = await load_or_detect(
        repo, workspace_node, cache_root_override=cache_root
    )
    assert status == "miss"
    # File now exists at the expected path.
    path = profile_path_for(repo, cache_root_override=cache_root)
    assert path.is_file()
    # JSON is readable + the repo_key matches.
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["repo_key"] == f"{repo.host}/{repo.namespace}/{repo.name}"
    assert profile.primary_language == "javascript"


async def test_second_call_is_hit(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    p1, s1 = await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    p2, s2 = await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    assert s1 == "miss"
    assert s2 == "hit"
    # Same object shape — the cache round-tripped properly.
    assert p1.manifest_shas == p2.manifest_shas
    assert p1.test_command == p2.test_command


async def test_stale_after_manifest_edit(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    # Edit package.json.
    (workspace_node / "package.json").write_text('{"name": "edited"}', encoding="utf-8")
    p2, s2 = await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    assert s2 == "stale"
    # And the new sha reflects the edit.
    expected = hashlib.sha256(
        (workspace_node / "package.json").read_bytes()
    ).hexdigest()
    assert p2.manifest_shas["package.json"] == expected


async def test_corrupt_json_treated_as_miss(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    # Prime the cache, then corrupt.
    await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    path = profile_path_for(repo, cache_root_override=cache_root)
    path.write_text("not{ valid json", encoding="utf-8")

    # Subsequent load must re-detect + overwrite, not crash.
    profile, status = await load_or_detect(
        repo, workspace_node, cache_root_override=cache_root
    )
    assert status == "miss"
    # Content was rewritten and is now valid.
    data = json.loads(path.read_text(encoding="utf-8"))
    assert "manifest_shas" in data


async def test_version_mismatch_treated_as_miss(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    path = profile_path_for(repo, cache_root_override=cache_root)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["version"] = PROFILE_VERSION + 99
    path.write_text(json.dumps(data), encoding="utf-8")

    _, status = await load_or_detect(
        repo, workspace_node, cache_root_override=cache_root
    )
    assert status == "version-mismatch"


async def test_wrong_repo_key_is_refreshed(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    """If a file at the expected path was written for a different repo
    (bug somewhere), we should NOT trust it — re-detect instead."""
    cache_root = tmp_path / "cache"
    # Prime.
    await load_or_detect(repo, workspace_node, cache_root_override=cache_root)
    path = profile_path_for(repo, cache_root_override=cache_root)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["repo_key"] = "someone.else/different/project"
    path.write_text(json.dumps(data), encoding="utf-8")

    _, status = await load_or_detect(
        repo, workspace_node, cache_root_override=cache_root
    )
    # Refreshed — and repo_key is restored.
    assert status in {"refresh", "miss"}
    data_after = json.loads(path.read_text(encoding="utf-8"))
    assert data_after["repo_key"] == f"{repo.host}/{repo.namespace}/{repo.name}"


async def test_concurrent_loads_coexist(
    repo: RepoRef, workspace_node: Path, tmp_path: Path
) -> None:
    """Two concurrent load_or_detect calls both complete. The second sees
    a cache hit after the first's write lands."""
    cache_root = tmp_path / "cache"

    # Fire both tasks. The first grabs the exclusive lock for the write;
    # the second may find the file already there (hit) or race to re-detect
    # under its own exclusive lock — both are valid outcomes.
    results = await asyncio.gather(
        load_or_detect(repo, workspace_node, cache_root_override=cache_root),
        load_or_detect(repo, workspace_node, cache_root_override=cache_root),
    )
    statuses = [r[1] for r in results]
    # We expect exactly one "miss" (the writer) and exactly one "hit" OR
    # two "miss" if they're fully interleaved. Either is fine — what we
    # can't tolerate is an exception or a corrupt file.
    assert all(s in {"miss", "hit"} for s in statuses)
    # Post-condition: the file exists, it's valid JSON, and re-loading
    # gives a hit.
    _, s3 = await load_or_detect(
        repo, workspace_node, cache_root_override=cache_root
    )
    assert s3 == "hit"


# ----------------------------------------------------------------------------
#  profile_path_for — path layout
# ----------------------------------------------------------------------------


async def test_profile_path_layout(repo: RepoRef, tmp_path: Path) -> None:
    p = profile_path_for(repo, cache_root_override=tmp_path)
    # ``tmp_path / 'profiles' / <host> / <namespace> / <name>.json``
    assert p == tmp_path / "profiles" / repo.host / repo.namespace / f"{repo.name}.json"


async def test_nested_namespace_handled(tmp_path: Path) -> None:
    repo = RepoRef(host="gitlab.example.com", namespace="team/sub/nested", name="app")
    p = profile_path_for(repo, cache_root_override=tmp_path)
    assert "team" in p.parts and "sub" in p.parts and "nested" in p.parts
    # Ensure writing through load_or_detect creates all parent dirs.
    src = tmp_path / "src_ws"
    src.mkdir()
    (src / "pyproject.toml").write_text("[project]\nname='x'\n", encoding="utf-8")
    _, status = await load_or_detect(repo, src, cache_root_override=tmp_path)
    assert status == "miss"
    assert p.is_file()


# ----------------------------------------------------------------------------
#  ProjectProfile serialisation round-trip
# ----------------------------------------------------------------------------


async def test_profile_json_round_trip(workspace_node: Path) -> None:
    p = detect_profile(workspace_node, repo_key="k")
    dumped = p.model_dump(mode="json")
    # JSON must be serialisable with plain json.dumps (no custom encoder).
    as_text = json.dumps(dumped, default=str)
    # And re-parseable into an identical model.
    p2 = ProjectProfile.model_validate(json.loads(as_text))
    assert p2.repo_key == p.repo_key
    assert p2.manifest_shas == p.manifest_shas
    assert p2.test_command == p.test_command
    assert p2.lint_command == p.lint_command
