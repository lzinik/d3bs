"""Provider contracts: the ABCs every ticket/repo integration must satisfy.

Why separate `TicketProvider` and `RepoProvider`?
  - Ticket systems (Jira, ClickUp, Notion) have a common shape: fetch a ticket
    by id, comment on it, transition state.
  - Repo systems (GitLab, GitHub) have a different shape: clone, push, open
    MR/PR, read/reply to review comments.

Keeping them separate means a user with Jira + GitLab has exactly one of each
wired up; adding GitHub later is a new `RepoProvider` impl with zero churn to
existing ticket code.

All methods that perform network I/O are async. Providers MUST be safe to share
across many pipeline runs (no per-run mutable state on the client).
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

from pydantic import BaseModel, Field, field_validator

# ----------------------------------------------------------------------------
#  Errors + shared validators (Phase 0.4 — H1/H3/M4 hardening)
# ----------------------------------------------------------------------------
#
# These are deliberately provider-agnostic and dependency-free (no httpx, no
# workflow-engine imports) so both `GitLabClient` and `GitHubClient` — and
# any future `RepoProvider` — can share exactly one implementation of "is
# this host/branch/id/sha safe to put in a URL path or a git argv". Putting
# the checks here (rather than in the callers, e.g. `builtin_actions.py`)
# means every call path — engine actions, the legacy orchestrator, and the
# export sidecar — inherits the same guarantee for free.


class ProviderError(ValueError):
    """Raised when a provider client refuses to perform an operation for
    safety reasons: a repo host that doesn't match the credentials'
    configured host (H1), or a branch/MR-id/SHA that doesn't look like one
    (H3, M4). Subclasses `ValueError` so existing `except ValueError` call
    sites (and `pytest.raises(ValueError, ...)`) keep working unchanged.
    """


def host_of(url: str) -> str:
    """Extract the bare, lowercased hostname (no scheme, no port) from a URL.

    Accepts both full URLs (``https://host:443/path``) and bare
    ``host[:port]`` strings — mirrors the tolerant parsing the orchestrator's
    S1 guard (`d3bs.orchestrator._host_of`) and the workflow path's
    `ProviderRouter` already do, so all three stay in agreement about what
    "the configured host" means for a given `ProviderConfig.url`.
    """
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.hostname or "").lower()
    if not host:
        raise ProviderError(f"could not determine hostname from URL: {url!r}")
    return host


def require_host_match(repo: RepoRef, configured_host: str, *, provider_name: str) -> None:
    """H1: refuse to touch a repo whose host isn't the one we hold credentials
    for. `repo.host` is attacker-controllable (workflow `with:` args, webhook
    trigger mappings); `configured_host` comes only from `ProviderConfig.url`,
    which is operator-configured. Call this at the top of every provider
    method that receives a `RepoRef`, before any network I/O or subprocess.
    """
    if repo.host.lower() != configured_host.lower():
        raise ProviderError(
            f"repo.host {repo.host!r} does not match the configured "
            f"{provider_name} host {configured_host!r}; refusing to send "
            "credentials to an untrusted host"
        )


# H3: git ref-format subset, enforced defensively (mirrors
# `git check-ref-format --branch` semantics). The character class alone
# already excludes control chars, space, and every metacharacter git's own
# rules call out (`: + ~ ^ ? * [ \`) plus `@` (so `@{` can't occur) — the
# explicit checks below catch the shape violations the class can't (a
# leading `.` is legal *mid-string* per the class but not per-component,
# consecutive `..`/`//`, and disallowed trailing sequences).
_BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$")


def validate_branch_name(name: str) -> str:
    """H3: reject anything that isn't a safe, single git ref name.

    Rejects refspec syntax (`:main`, `+HEAD:...`), option-injection shapes
    (`--force`), and structurally-invalid ref names (`a..b`, `a//b`,
    `x.lock`, `x/`, `.hidden`) before the value ever reaches a git argv or a
    provider URL path.
    """
    if not isinstance(name, str) or not _BRANCH_RE.fullmatch(name):
        raise ProviderError(
            f"invalid branch name (must match {_BRANCH_RE.pattern}): {name!r}"
        )
    if ".." in name:
        raise ProviderError(f"invalid branch name (contains '..'): {name!r}")
    if "//" in name:
        raise ProviderError(f"invalid branch name (contains '//'): {name!r}")
    if "@{" in name:
        raise ProviderError(f"invalid branch name (contains '@{{'): {name!r}")
    if name.endswith("/") or name.endswith("."):
        raise ProviderError(
            f"invalid branch name (ends with '/' or '.'): {name!r}"
        )
    for component in name.split("/"):
        if component.startswith("."):
            raise ProviderError(
                f"invalid branch name (component {component!r} starts with "
                f"'.'): {name!r}"
            )
        if component.endswith(".lock"):
            raise ProviderError(
                f"invalid branch name (component {component!r} ends with "
                f"'.lock'): {name!r}"
            )
    return name


_MR_ID_RE = re.compile(r"^\d{1,12}$")


def validate_mr_id(value: object) -> str:
    """M4: MR/PR ids are path segments in every provider URL. Digits only —
    rejects request-steering shapes like ``"5/merge?x="`` or ``"../../7"``.
    """
    s = str(value)
    if not _MR_ID_RE.fullmatch(s):
        raise ProviderError(f"invalid MR/PR id (must be digits only): {value!r}")
    return s


_SHA_RE = re.compile(r"^[0-9a-f]{7,64}$")


def validate_sha(value: object) -> str:
    """M4: commit SHAs interpolated into URL paths — lowercase hex, 7-64
    chars (short SHA through full SHA-256).
    """
    s = str(value)
    if not _SHA_RE.fullmatch(s):
        raise ProviderError(f"invalid commit SHA: {value!r}")
    return s


# ----------------------------------------------------------------------------
#  Data models
# ----------------------------------------------------------------------------


class Ticket(BaseModel):
    """Normalized ticket/issue across providers."""

    id: str  # provider-native id (e.g. "PROJ-123", "abc123")
    title: str
    body: str = ""
    labels: list[str] = Field(default_factory=list)
    assignee: str | None = None
    status: str | None = None
    url: str | None = None
    # Provider-specific fields, opaque to the pipeline.
    extras: dict[str, object] = Field(default_factory=dict)


class RepoRef(BaseModel):
    """Identifies a repo on a RepoProvider.

    GitLab example: `RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")`
    GitHub example: `RepoRef(host="github.com", namespace="acme", name="app")`
    """

    host: str
    namespace: str  # owner or group/subgroup path
    name: str
    default_branch: str = "main"

    @field_validator("host")
    @classmethod
    def _validate_host(cls, v: str) -> str:
        """M4: defence-in-depth hostname validation.

        The orchestrator already checks `repo.host` against the configured
        GitLab URL host before doing anything networked. This Pydantic-level
        validator catches obvious abuse at construction time (e.g. a test
        factory building `RepoRef(host="evil.com/..@host")`), so malformed
        hosts can't even be represented.
        """
        if not isinstance(v, str):
            raise ValueError("host must be a string")
        v = v.strip().lower()
        if not v:
            raise ValueError("host must not be empty")
        if "://" in v:
            raise ValueError(
                f"host must be a bare hostname, not a URL (got {v!r})"
            )
        # Block anything that could forge a different URL shape.
        for bad in ("/", "@", " ", "\t", "\n", "?", "#", "\\"):
            if bad in v:
                raise ValueError(
                    f"host contains forbidden character {bad!r}: {v!r}"
                )
        return v

    @field_validator("namespace", "name")
    @classmethod
    def _validate_path_segment(cls, v: str) -> str:
        """Reject path-escape characters in namespace / repo name."""
        if not isinstance(v, str) or not v:
            raise ValueError("namespace and name must be non-empty strings")
        v = v.strip("/").strip()
        if not v:
            raise ValueError("namespace/name cannot be empty after trimming slashes")
        for bad in ("..", "\0", "\n", "\r", "?", "#"):
            if bad in v:
                raise ValueError(
                    f"namespace/name contains forbidden sequence {bad!r}: {v!r}"
                )
        return v

    @property
    def full_path(self) -> str:
        """e.g. `team/foo/app`"""
        return f"{self.namespace}/{self.name}"

    @property
    def clone_url_ssh(self) -> str:
        return f"git@{self.host}:{self.full_path}.git"

    @property
    def clone_url_https(self) -> str:
        return f"https://{self.host}/{self.full_path}.git"


class MR(BaseModel):
    """Merge/pull request."""

    id: str  # IID (internal project id) or number
    url: str
    title: str
    body: str
    source_branch: str
    target_branch: str
    state: str  # "opened" / "merged" / "closed"


class ReviewComment(BaseModel):
    """A single reviewer comment on an MR/PR diff or thread."""

    id: str
    discussion_id: str | None = None  # GitLab's discussion thread id, if applicable
    body: str
    author: str
    file_path: str | None = None  # None = general MR comment, not diff-anchored
    line: int | None = None
    created_at: datetime
    resolved: bool = False


# ----------------------------------------------------------------------------
#  Ticket provider
# ----------------------------------------------------------------------------


class TicketProvider(ABC):
    """Contract for ticket/issue systems (Jira, ClickUp, Notion, ...)."""

    name: str  # e.g. "jira", "clickup" — used in logs and references

    @abstractmethod
    async def fetch(self, ticket_id: str) -> Ticket:
        """Fetch a ticket by its provider-native id."""

    @abstractmethod
    async def post_comment(self, ticket_id: str, body: str) -> None:
        """Post a comment on the ticket. Used by `mr_author` to link the MR."""

    @abstractmethod
    async def update_status(self, ticket_id: str, status: str) -> None:
        """Transition the ticket to a new status. Optional in MVP flows."""


# ----------------------------------------------------------------------------
#  Repo provider
# ----------------------------------------------------------------------------


class RepoProvider(ABC):
    """Contract for git hosting systems (GitLab, GitHub, ...)."""

    name: str  # e.g. "gitlab", "github"

    # --- repo access --------------------------------------------------------

    @abstractmethod
    async def clone(
        self,
        repo: RepoRef,
        dest: Path,
        branch: str | None = None,
    ) -> None:
        """Clone `repo` into `dest`. If `branch` given, check out that branch."""

    # --- branch naming ------------------------------------------------------

    def branch_name(self, ticket: Ticket, max_slug_len: int = 40) -> str:
        """Canonical d3bs branch name for a given ticket.

        Format: `d3bs/{ticket_id_lower}-{slug}`. Kept as a concrete method
        on the ABC so every provider uses the same convention — session/branch
        reconciliation in daemon mode depends on this being deterministic.
        """
        import re

        slug = re.sub(r"[^a-zA-Z0-9]+", "-", ticket.title.lower()).strip("-")
        slug = slug[:max_slug_len].rstrip("-")
        return f"d3bs/{ticket.id.lower()}-{slug}" if slug else f"d3bs/{ticket.id.lower()}"

    # --- MR operations ------------------------------------------------------

    @abstractmethod
    async def create_mr(
        self,
        repo: RepoRef,
        *,
        source_branch: str,
        target_branch: str,
        title: str,
        body: str,
        draft: bool = False,
    ) -> MR:
        """Open a new MR/PR."""

    @abstractmethod
    async def update_mr(
        self,
        repo: RepoRef,
        mr_id: str,
        *,
        title: str | None = None,
        body: str | None = None,
    ) -> MR:
        """Update an existing MR's title/body."""

    @abstractmethod
    async def list_review_comments(
        self,
        repo: RepoRef,
        mr_id: str,
        *,
        only_unresolved: bool = True,
    ) -> list[ReviewComment]:
        """Return review comments on the MR.

        If `only_unresolved=True`, returns only comments whose thread is not
        marked resolved — the typical input to the comment_handler stage.
        """

    @abstractmethod
    async def reply_to_review_comment(
        self,
        repo: RepoRef,
        mr_id: str,
        comment: ReviewComment,
        body: str,
    ) -> None:
        """Post a reply to a specific review comment (threaded)."""

    @abstractmethod
    async def post_mr_comment(
        self,
        repo: RepoRef,
        mr_id: str,
        body: str,
    ) -> None:
        """Post a general (non-thread) comment on the MR. Used for escalations."""
