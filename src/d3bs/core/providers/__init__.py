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

from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel, Field, field_validator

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
