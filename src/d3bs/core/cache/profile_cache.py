"""Tier 2 cache — per-repo **project profile**: the stuff that doesn't change per run.

Motivation
----------
Every ``d3bs solve`` today re-runs the same "what's the tech stack?"
detection inside the sandbox:

  * ``ls`` for ``package.json`` / ``pyproject.toml`` / ``Cargo.toml`` / ``go.mod``.
  * ``ls`` for ``.eslintrc.*`` / ``ruff.toml`` / ``[tool.ruff]`` in
    ``pyproject.toml``.
  * The context_gatherer then re-reads those same files in its Pass 0 to
    "orient itself" — burning ~400-800 tokens before any ticket-specific
    work begins.

The results don't change between runs unless someone edits a manifest.
Caching them on the host (outside the sandbox) lets the orchestrator skip
that orientation step for every subsequent run.

Design
------
One JSON file per repo at ``<cache_root>/profiles/<host>/<namespace>/<name>.json``.
The file is written atomically (write-to-``.tmp``, ``fsync``, ``rename``) so
a crash mid-write can never leave a half-truncated JSON that a later reader
would fail to parse.

Invalidation is **content-addressed**, not time-based:

  * We SHA-256 each top-level manifest when we detect (``manifest_shas``).
  * On subsequent load, we SHA-256 the same files on disk and compare.
  * Any diff → re-detect. Everything the same → cache hit.

This means editing ``README.md`` does NOT invalidate the profile (a routine
source-level change); editing ``package.json``'s dependencies DOES. That's
the right trade-off — most of what the profile captures is driven by the
manifests.

Tracked manifests
-----------------
The list is intentionally small and language-defining. Adding more would
inflate the hit rate (every source edit could invalidate) without a
corresponding gain, since actual source code doesn't change the detected
test/lint command.

  * package.json           — JavaScript / TypeScript / Node
  * pyproject.toml         — Python (PEP-517)
  * composer.json          — PHP
  * Cargo.toml             — Rust
  * go.mod                 — Go
  * pom.xml                — Java (Maven)
  * build.gradle{,.kts}    — Java / Kotlin (Gradle)
  * .eslintrc.{json,js,yml}  — JS lint
  * ruff.toml              — Python lint

Locking
-------
Two concurrent solves on the same repo race on the profile file:

  * Reads take a **shared** lock — so two cache-hit paths don't serialise.
  * Writes take an **exclusive** lock — serialises detection.

If a writer and a reader collide, the reader waits (fast — typically <1s
for detection). If the exclusive lock times out, the caller falls back to
detecting without writing the cache, paying the token cost for this one
run. This is better than blocking indefinitely.

Public API
----------
``ProjectProfile``           — Pydantic model, JSON serialisable.
``detect_profile()``         — run detection against a host workspace path.
``load_or_detect()``         — the main entrypoint; handles cache hit/miss.
``invalidate_if_stale()``    — helper for "force a re-detect next time".
``profile_path_for()``       — map ``RepoRef`` → cache file path.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, ValidationError

from ..providers import RepoRef
from . import subdir
from .locks import LockTimeoutError, flock_ctx

_log = logging.getLogger(__name__)


# Current schema version. Bump whenever the fields change in a way that
# would break older readers. A stored profile with a stale version is
# treated as a cache miss and re-detected.
PROFILE_VERSION = 1

# The subdirectory under <cache_root> where profiles live. Kept as a
# constant so tests / admin scripts can import it.
PROFILES_SUBDIR = "profiles"

# ----------------------------------------------------------------------------
#  Manifest discovery
# ----------------------------------------------------------------------------

# Ordered list of (glob, language_hint, package_manager_hint). Order matters
# ONLY for tie-breaking the "primary_language" pick — a repo with both
# package.json and pyproject.toml is classified by whichever appears first
# in this list. The other language still ends up in `languages`.
_MANIFEST_DISCOVERY: tuple[tuple[str, str, str], ...] = (
    # language-defining
    ("package.json", "javascript", "npm"),
    ("pyproject.toml", "python", "pip"),
    ("composer.json", "php", "composer"),
    ("Cargo.toml", "rust", "cargo"),
    ("go.mod", "go", "go"),
    ("pom.xml", "java", "maven"),
    ("build.gradle", "java", "gradle"),
    ("build.gradle.kts", "kotlin", "gradle"),
    # lint-configuring (don't bump the primary_language, only add to
    # manifest_shas). Tracked so a lint-config change invalidates.
    (".eslintrc.json", "", ""),
    (".eslintrc.js", "", ""),
    (".eslintrc.yml", "", ""),
    ("ruff.toml", "", ""),
)


# ----------------------------------------------------------------------------
#  Pydantic data model
# ----------------------------------------------------------------------------


class TopLevelLayout(BaseModel):
    """Structural snapshot of the repo root — broad context for agents."""

    dirs: list[str] = Field(
        default_factory=list,
        description="Top-level directory names, sorted. No file names.",
    )
    key_files: list[str] = Field(
        default_factory=list,
        description=(
            "Top-level file names that look significant (config files, "
            "readme, CI definitions). Sorted, deduplicated."
        ),
    )


class ProjectProfile(BaseModel):
    """Per-repo profile — cached tech-stack detection result.

    This object is JSON-serialised to ``<cache>/profiles/<...>.json``. Every
    field is written; consumers check ``version`` first to know whether to
    accept the file.
    """

    version: int = PROFILE_VERSION
    repo_key: str = Field(
        ...,
        description=(
            "Stable identifier for this repo: "
            "``<host>/<namespace>/<name>``. Used both as the on-disk path "
            "component and as a value inside the JSON for sanity-checking."
        ),
    )
    detected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="UTC timestamp of this detection run. Informational.",
    )
    head_sha: str | None = Field(
        default=None,
        description=(
            "The git HEAD SHA at detection time. Not used for invalidation "
            "(``manifest_shas`` is) — informational only. ``None`` when "
            "detection ran against a path that isn't a git worktree."
        ),
    )
    manifest_shas: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Filename → hex SHA-256 of contents. Only includes manifests "
            "that were actually present. Cache invalidation compares this "
            "against the current state."
        ),
    )
    languages: list[str] = Field(
        default_factory=list,
        description=(
            "All languages detected, sorted. Primary language is the first "
            "matching ``_MANIFEST_DISCOVERY`` entry found."
        ),
    )
    primary_language: str = Field(
        default="",
        description="First match in ``_MANIFEST_DISCOVERY`` order.",
    )
    test_command: str = Field(
        default="",
        description=(
            "Auto-detected test command. Mirrors the logic in "
            "``tool_server._detect_test_command`` and "
            "``runners/validator._detect_test_command`` so the cached "
            "value matches what those would produce live."
        ),
    )
    lint_command: str = Field(
        default="",
        description=(
            "Auto-detected lint command. Empty string when no lint "
            "configuration is found — callers silently skip the lint step."
        ),
    )
    package_managers: list[str] = Field(
        default_factory=list,
        description="Unique, sorted list of package managers inferred from manifests.",
    )
    top_level_layout: TopLevelLayout = Field(default_factory=TopLevelLayout)
    architectural_notes: str = Field(
        default="",
        description=(
            "Free-form prose the context_gatherer accumulates across runs. "
            "Seeded empty; future runs may overwrite or append. Not used "
            "for invalidation — a ``notes`` update is never stale."
        ),
    )


# ----------------------------------------------------------------------------
#  Detection (host filesystem, not sandbox)
# ----------------------------------------------------------------------------


def _sha256_of_file(path: Path) -> str:
    """SHA-256 hex digest of a file. Used for manifest invalidation keys."""
    h = hashlib.sha256()
    # Stream in 64 KiB chunks so a huge manifest (never should be, but —
    # defensive) doesn't balloon memory.
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(64 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _safe_read_head_sha(workspace: Path) -> str | None:
    """Best-effort read of the current HEAD SHA from ``.git/``.

    Avoids spawning ``git rev-parse`` — we parse ``.git/HEAD`` and the
    refs file directly. Returns None if:
      * The path isn't a git worktree (no ``.git``).
      * HEAD points at a ref we can't resolve (dangling / unusual layout).
      * Any IO error — the SHA is informational, not required.
    """
    git_dir = workspace / ".git"
    head_file = git_dir / "HEAD"
    if not head_file.is_file():
        return None
    try:
        head_content = head_file.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    if head_content.startswith("ref: "):
        ref_path = git_dir / head_content[len("ref: "):].strip()
        if not ref_path.is_file():
            # Packed refs — parse .git/packed-refs rather than bail out.
            packed = git_dir / "packed-refs"
            if packed.is_file():
                ref_name = head_content[len("ref: "):].strip()
                try:
                    for line in packed.read_text(encoding="utf-8").splitlines():
                        if line.startswith("#") or not line.strip():
                            continue
                        parts = line.split()
                        if len(parts) == 2 and parts[1] == ref_name:
                            return parts[0]
                except OSError:
                    return None
            return None
        try:
            return ref_path.read_text(encoding="utf-8").strip() or None
        except OSError:
            return None
    # Detached HEAD — content IS the sha.
    return head_content or None


def _collect_top_level_layout(workspace: Path) -> TopLevelLayout:
    """Scan the workspace root, one level deep, and bin entries into
    directories vs key-file candidates.

    "Key files" are filtered by a small allowlist + anything that matches
    a tracked manifest — keeps the list focused instead of dumping every
    file in the root. The goal is "broad enough to feed an LLM pass-0
    prompt without being a listing of 200 files".
    """
    dirs: list[str] = []
    key_files: list[str] = []
    # Set of filenames we always want to surface when present.
    always_key = {
        "README.md",
        "README",
        "LICENSE",
        "Dockerfile",
        "docker-compose.yml",
        "Makefile",
        ".gitignore",
        ".editorconfig",
        ".github",
        ".gitlab-ci.yml",
    }
    manifest_names = {glob for glob, *_ in _MANIFEST_DISCOVERY}
    try:
        entries = sorted(workspace.iterdir(), key=lambda p: p.name)
    except OSError as e:
        _log.warning("Could not iterate workspace %s: %s", workspace, e)
        return TopLevelLayout()

    for entry in entries:
        name = entry.name
        if name.startswith(".") and name not in always_key and name not in manifest_names:
            # Hidden entries we don't explicitly care about — skip.
            continue
        if entry.is_dir():
            dirs.append(name)
        elif entry.is_file():
            if name in always_key or name in manifest_names:
                key_files.append(name)

    return TopLevelLayout(dirs=dirs, key_files=sorted(set(key_files)))


def _detect_test_command(present_manifests: set[str]) -> str:
    """Mirrors ``tool_server._detect_test_command`` but on host paths."""
    if "package.json" in present_manifests:
        return "npm test --silent"
    if "Cargo.toml" in present_manifests:
        return "cargo test --quiet"
    if "go.mod" in present_manifests:
        return "go test ./..."
    if "pom.xml" in present_manifests:
        return "mvn test"
    if "build.gradle" in present_manifests or "build.gradle.kts" in present_manifests:
        return "./gradlew test"
    # Python fallback — same default as the online detector.
    return "pytest -q"


def _detect_lint_command(workspace: Path, present_manifests: set[str]) -> str:
    """Mirrors ``runners/validator._detect_lint_command`` but on host paths."""
    for eslintrc in (".eslintrc.json", ".eslintrc.js", ".eslintrc.yml"):
        if eslintrc in present_manifests:
            return "npx eslint ."
    if "ruff.toml" in present_manifests:
        return "ruff check ."
    # Secondary signal: [tool.ruff] inside pyproject.toml.
    if "pyproject.toml" in present_manifests:
        try:
            py = workspace / "pyproject.toml"
            text = py.read_text(encoding="utf-8", errors="replace")
            if "[tool.ruff" in text:
                return "ruff check ."
        except OSError:
            pass
    return ""


def detect_profile(workspace: Path, *, repo_key: str) -> ProjectProfile:
    """Run a full detection against ``workspace`` and return a fresh ``ProjectProfile``.

    This is the I/O-bound path — it opens manifest files, SHA-256s them,
    reads ``pyproject.toml`` for a ``[tool.ruff]`` marker, scans the repo
    root for its layout, and reads the git HEAD. Typical cost: <100 ms on
    a local SSD for a 60k-file monorepo (we never walk beyond the root).

    Parameters
    ----------
    workspace:
        Host filesystem path to the repo's working tree. Must exist and be
        a directory.
    repo_key:
        Stable key for the repo (``<host>/<namespace>/<name>``). Written
        into the profile JSON for sanity checking.

    Returns
    -------
    A freshly-constructed ``ProjectProfile`` with no I/O state retained.
    Caller is responsible for persisting (see ``load_or_detect``).
    """
    if not workspace.is_dir():
        raise FileNotFoundError(
            f"detect_profile: workspace {workspace!s} is not a directory"
        )

    manifest_shas: dict[str, str] = {}
    languages: list[str] = []
    package_managers: list[str] = []
    primary_language = ""

    present_manifests: set[str] = set()

    for filename, lang_hint, pm_hint in _MANIFEST_DISCOVERY:
        candidate = workspace / filename
        if not candidate.is_file():
            continue
        try:
            manifest_shas[filename] = _sha256_of_file(candidate)
        except OSError as e:
            _log.warning(
                "Skipping manifest %s for profile (read failed: %s)", candidate, e
            )
            continue
        present_manifests.add(filename)
        if lang_hint and lang_hint not in languages:
            if not primary_language:
                primary_language = lang_hint
            languages.append(lang_hint)
        if pm_hint and pm_hint not in package_managers:
            package_managers.append(pm_hint)

    languages.sort()
    package_managers.sort()

    return ProjectProfile(
        repo_key=repo_key,
        head_sha=_safe_read_head_sha(workspace),
        manifest_shas=manifest_shas,
        languages=languages,
        primary_language=primary_language,
        test_command=_detect_test_command(present_manifests),
        lint_command=_detect_lint_command(workspace, present_manifests),
        package_managers=package_managers,
        top_level_layout=_collect_top_level_layout(workspace),
        architectural_notes="",
    )


# ----------------------------------------------------------------------------
#  Persistence
# ----------------------------------------------------------------------------


def profile_path_for(
    repo: RepoRef, *, cache_root_override: str | os.PathLike[str] | None = None
) -> Path:
    """Map a ``RepoRef`` to its cached profile path.

    Layout: ``<cache_root>/profiles/<host>/<namespace>/<name>.json``. The
    structure mirrors the ``RepoRef`` identity so an admin inspecting the
    cache directory can recognise what's in it without cross-referencing a
    manifest.

    Notes on the namespace path component: GitLab groups can be nested
    (``team/subteam/project``), so namespace may contain ``/``. We pass it
    through verbatim — the filesystem treats it as real subdirectories,
    which is what we want.
    """
    host = repo.host.lower()
    root = subdir(PROFILES_SUBDIR, cache_root_override=cache_root_override)
    # Build: profiles/<host>/<namespace>/<name>.json
    # Use Path operations explicitly so ``namespace`` with slashes works.
    return root / host / repo.namespace / f"{repo.name}.json"


def _repo_key(repo: RepoRef) -> str:
    """Stable string identifier for a repo — also matches the on-disk path."""
    return f"{repo.host.lower()}/{repo.namespace}/{repo.name}"


def _atomic_write_json(path: Path, payload: dict) -> None:
    """Write ``payload`` to ``path`` atomically.

    Uses tempfile in the same directory + ``os.replace`` so the rename is a
    single syscall on POSIX. ``fsync`` on the file ensures the data is on
    disk before we rename (prevents "rename succeeded but bytes not
    flushed" after a power loss — not strictly needed for our cache, but
    makes the guarantee trivial to explain).
    """
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Use `delete=False` + manual close so `os.replace` can take over.
    tmp_fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True, indent=2, default=str)
            fh.flush()
            os.fsync(fh.fileno())
        # Lock mode down BEFORE the rename — the old file (if any) had
        # 0o600; we want the new one to match.
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, path)
    except BaseException:
        # Clean up the tempfile on any failure path. We never leak partial
        # files into the cache dir.
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _load_json(path: Path) -> dict | None:
    """Read JSON from ``path``. Returns ``None`` for any failure (missing
    file, corrupt JSON, permission error, etc.) — callers treat it as a
    cache miss.
    """
    try:
        with path.open("r", encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as e:
        _log.warning(
            "Profile cache file %s is unreadable (%s); treating as miss.",
            path,
            e,
        )
        return None


# Explicit result statuses for observability — callers log which path hit.
ProfileCacheStatus = Literal["hit", "miss", "stale", "version-mismatch", "refresh"]


def invalidate_if_stale(profile: ProjectProfile, workspace: Path) -> bool:
    """Return True if any tracked manifest differs from the cached SHA.

    Does NOT modify the profile or the file — purely a predicate.
    Separate function so callers can log "why is the profile stale?" by
    inspecting the before/after manifest shas themselves.

    Missing manifests (tracked in profile but no longer present) count as
    stale: someone removed a dependency manifest.
    """
    if not workspace.is_dir():
        # Can't check — treat as stale to force a re-detect on next load.
        return True
    for filename, cached_sha in profile.manifest_shas.items():
        candidate = workspace / filename
        if not candidate.is_file():
            return True
        try:
            if _sha256_of_file(candidate) != cached_sha:
                return True
        except OSError:
            return True
    # Check the reverse: are there NEW manifests present that weren't in
    # the profile? (e.g. someone just added `pyproject.toml`.)
    for filename, *_ in _MANIFEST_DISCOVERY:
        if (workspace / filename).is_file() and filename not in profile.manifest_shas:
            return True
    return False


async def load_or_detect(
    repo: RepoRef,
    workspace: Path,
    *,
    cache_root_override: str | os.PathLike[str] | None = None,
    lock_timeout_seconds: float = 30.0,
) -> tuple[ProjectProfile, ProfileCacheStatus]:
    """Return the cached profile if fresh; otherwise detect, persist, return.

    Flow (annotated):

      1. Compute cache path for ``repo``.
      2. Shared-lock the lock file, read + validate JSON.
         * Hit → return ``(profile, "hit")``.
         * Stale (manifest sha mismatch) → fall through.
         * Missing / corrupt / version-mismatch → fall through.
      3. Exclusive-lock, run detection, write atomically, return
         ``(fresh, "miss" | "stale" | "version-mismatch" | "refresh")``.

      If either lock times out, fall back to "detect but don't cache"
      rather than block — a single expensive run is much better than a
      frozen pipeline. Returns ``(fresh, "miss")`` in that case.
    """
    cache_path = profile_path_for(repo, cache_root_override=cache_root_override)
    lock_path = cache_path.with_suffix(".lock")
    repo_key = _repo_key(repo)

    # ---------- try cache hit under shared lock ----------
    try:
        async with flock_ctx(
            lock_path, exclusive=False, timeout_seconds=lock_timeout_seconds
        ):
            raw = _load_json(cache_path)
    except LockTimeoutError:
        _log.warning(
            "Profile shared-lock timed out on %s; re-detecting without cache.",
            lock_path,
        )
        return detect_profile(workspace, repo_key=repo_key), "miss"

    hit_status: ProfileCacheStatus | None = None
    if raw is not None:
        try:
            profile = ProjectProfile.model_validate(raw)
        except ValidationError as e:
            _log.warning(
                "Profile cache %s fails schema validation (%s); re-detecting.",
                cache_path,
                e,
            )
            hit_status = "version-mismatch"
        else:
            if profile.version != PROFILE_VERSION:
                hit_status = "version-mismatch"
            elif profile.repo_key != repo_key:
                # Path-vs-content collision — don't trust the file.
                _log.warning(
                    "Profile cache %s has repo_key=%r (expected %r); re-detecting.",
                    cache_path,
                    profile.repo_key,
                    repo_key,
                )
                hit_status = "refresh"
            elif invalidate_if_stale(profile, workspace):
                hit_status = "stale"
            else:
                return profile, "hit"

    # Either no file, file invalid, version mismatch, or stale — we're on
    # the re-detect path. Mark why so the caller's log shows it.
    if hit_status is None:
        hit_status = "miss"

    # ---------- re-detect under exclusive lock + write ----------
    try:
        async with flock_ctx(
            lock_path, exclusive=True, timeout_seconds=lock_timeout_seconds
        ):
            # Another writer may have raced us; re-read once we hold the
            # exclusive lock. This collapses duplicate work when N solves
            # start simultaneously.
            raw_after = _load_json(cache_path)
            if raw_after is not None:
                try:
                    after = ProjectProfile.model_validate(raw_after)
                    if (
                        after.version == PROFILE_VERSION
                        and after.repo_key == repo_key
                        and not invalidate_if_stale(after, workspace)
                    ):
                        return after, "hit"
                except ValidationError:
                    pass

            fresh = detect_profile(workspace, repo_key=repo_key)
            _atomic_write_json(cache_path, fresh.model_dump(mode="json"))
            return fresh, hit_status
    except LockTimeoutError:
        _log.warning(
            "Profile exclusive-lock timed out on %s; re-detecting without cache.",
            lock_path,
        )
        return detect_profile(workspace, repo_key=repo_key), "miss"


__all__ = [
    "PROFILE_VERSION",
    "PROFILES_SUBDIR",
    "ProfileCacheStatus",
    "ProjectProfile",
    "TopLevelLayout",
    "detect_profile",
    "invalidate_if_stale",
    "load_or_detect",
    "profile_path_for",
]
