"""Minimal GitHub client — the CI-babysitter surface only (Phase 1).

Exposes the same method names and the same *GitLab-vocabulary* return
values as ``GitLabClient``'s watcher methods, so provider-routed
``repo.*`` workflow actions work identically against either host:

- ``latest_pipeline_status``  -> pulls head SHA -> check-runs, normalized
- ``fetch_mr_state``          -> pulls; ``state`` merged/opened/closed
- ``post_mr_comment``         -> issue comments (PR-level comment)

The full ``RepoProvider`` surface (clone/push/MR-create/review threads)
is deliberately NOT implemented yet — GitHub as a first-class repo
provider is later-phase work; this exists so watcher workflows can
babysit GitHub PRs (dogfood: d3bs's own).
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import quote

import httpx

from ..config import ProviderConfig
from ..http_retry import request_with_retry
from . import RepoRef, host_of, require_host_match, validate_mr_id, validate_sha

_log = logging.getLogger(__name__)

_API_VERSION = "2022-11-28"


def _repo_host_of(base_url: str) -> str:
    """H1: derive the repo host GitHub PRs/issues live at from the API
    base URL.

    Public GitHub's API is served from `api.github.com`, but repos (and
    the `RepoRef.host` a workflow/webhook names) live at `github.com` — so
    the "configured host" for credential purposes is `github.com`, not the
    API host. GitHub Enterprise Server serves both the API (under
    `/api/v3`) and the web UI off the *same* hostname, so stripping a
    leading `api.` there would be wrong — but GHE hostnames don't start
    with `api.` in the first place (that prefix is reserved for
    github.com's own API), so the same rule handles both. This mirrors
    `ProviderRouter._normalize_provider_host` in
    `core/workflow/actions.py`, kept in sync by convention rather than
    a shared import (that module isn't in this PR's owned-file set).
    """
    host = host_of(base_url)
    if host.startswith("api."):
        return host[len("api.") :]
    return host


class GitHubClient:
    """Watcher-surface GitHub client. Auth: PAT as Bearer."""

    name = "github"

    def __init__(
        self,
        config: ProviderConfig,
        *,
        client: httpx.AsyncClient | None = None,
        timeout: float = 20.0,
    ) -> None:
        if not config.auth.token:
            raise ValueError("GitHub auth requires a token.")
        self._config = config
        self._base_url = config.url.rstrip("/")
        self._timeout = timeout
        self._client = client
        self._token = config.auth.token
        # H1: the only host this client will send credentials for.
        self._configured_host = _repo_host_of(self._base_url)

    def _check_host(self, repo: RepoRef) -> None:
        """H1: refuse to act on a repo whose host we don't hold credentials
        for. Called at the top of every method that takes a `RepoRef`.
        """
        require_host_match(repo, self._configured_host, provider_name="GitHub")

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                timeout=self._timeout,
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "Accept": "application/vnd.github+json",
                    "X-GitHub-Api-Version": _API_VERSION,
                },
            )
        return self._client

    @staticmethod
    def _repo_path(repo: RepoRef) -> str:
        # owner/repo, plain segments — no %2F encoding on GitHub.
        return repo.full_path

    async def _get(self, path: str, *, label: str) -> httpx.Response:
        client = self._get_client()
        resp = await request_with_retry(lambda: client.get(path), label=label)
        resp.raise_for_status()
        return resp

    # ------------------------------------------------------------------
    #  Watcher surface (GitLab vocabulary)
    # ------------------------------------------------------------------

    async def _pull(self, repo: RepoRef, mr_id: str) -> dict[str, Any]:
        # H1 + M4: host + id validated once here — both `latest_pipeline_status`
        # and `fetch_mr_state` route through this, so they inherit the guard.
        self._check_host(repo)
        mr_id = validate_mr_id(mr_id)
        resp = await self._get(
            f"/repos/{self._repo_path(repo)}/pulls/{quote(mr_id, safe='')}",
            label=f"github pull {repo.full_path}#{mr_id}",
        )
        data: dict[str, Any] = resp.json()
        return data

    async def latest_pipeline_status(self, repo: RepoRef, *, mr_id: str) -> str | None:
        """Aggregate check-runs on the PR head into GitLab status vocabulary.

        queued/in_progress anywhere      -> "running"
        any failure/timed_out/action_required -> "failed"
        any cancelled                    -> "canceled"
        all success/neutral/skipped      -> "success"
        zero check runs                  -> None (no pipeline yet)
        """
        pull = await self._pull(repo, mr_id)
        head_sha = (pull.get("head") or {}).get("sha")
        if not head_sha:
            return None
        # M4: defence in depth — `head_sha` comes from GitHub's own response,
        # not directly from the caller, but validate it anyway before it
        # lands in a URL path (a compromised/MITM'd upstream is exactly the
        # case this is meant to catch).
        head_sha = validate_sha(head_sha)
        resp = await self._get(
            f"/repos/{self._repo_path(repo)}/commits/"
            f"{quote(head_sha, safe='')}/check-runs?per_page=100",
            label=f"github check-runs {repo.full_path}@{head_sha[:8]}",
        )
        runs: list[dict[str, Any]] = resp.json().get("check_runs", [])
        if not runs:
            return None
        conclusions: set[str | None] = set()
        for run in runs:
            if run.get("status") in ("queued", "in_progress", "waiting", "pending"):
                return "running"
            conclusions.add(run.get("conclusion"))
        if conclusions & {"failure", "timed_out", "action_required", "startup_failure"}:
            return "failed"
        if "cancelled" in conclusions:
            return "canceled"
        if conclusions <= {"success", "neutral", "skipped", None}:
            return "success"
        _log.warning("github: unrecognized check conclusions %s", conclusions)
        return "failed"

    async def fetch_mr_state(self, repo: RepoRef, *, mr_id: str) -> dict[str, Any]:
        """-> {state, has_conflicts, merge_status, approved} (GitLab shape).

        ``approved`` is None — the reviews endpoint is deferred; the
        watcher decision matrix doesn't consume it.
        """
        pull = await self._pull(repo, mr_id)
        if pull.get("merged_at"):
            state = "merged"
        elif pull.get("state") == "open":
            state = "opened"
        else:
            state = "closed"
        return {
            "state": state,
            # mergeable is a tri-state: None = still computing. Only an
            # explicit False means conflicts.
            "has_conflicts": pull.get("mergeable") is False,
            "merge_status": pull.get("mergeable_state") or "unknown",
            "approved": None,
        }

    async def post_mr_comment(self, repo: RepoRef, mr_id: str, body: str) -> None:
        """PR-level comment via the issues API."""
        self._check_host(repo)
        mr_id = validate_mr_id(mr_id)
        client = self._get_client()
        resp = await request_with_retry(
            lambda: client.post(
                f"/repos/{self._repo_path(repo)}/issues/{quote(mr_id, safe='')}/comments",
                json={"body": body},
            ),
            label=f"github comment {repo.full_path}#{mr_id}",
        )
        resp.raise_for_status()

    async def member_role(self, repo: RepoRef, username: str) -> str | None:
        """Resolve `username`'s effective permission on `repo` (H6: comment
        authorship must not be treated as authorisation without this
        check).

        Uses `/repos/{owner}/{repo}/collaborators/{username}/permission`,
        which returns an effective permission level even for a
        non-collaborator (e.g. `"read"` on a public repo everyone can
        read, `"none"` otherwise) — this endpoint itself requires the
        caller to hold push access to the repo, which the bot's PAT does.

        Returns:
          - ``"member"``     — permission is `admin`, `maintain`, or
            `write` (push access — the rough GitHub analog of GitLab's
            Developer-and-above access level).
          - ``"non_member"`` — permission is `triage`, `read`, `none`, or
            the user isn't found (404).
          - ``None``         — the lookup itself failed (network error,
            non-2xx, unexpected shape). Callers MUST treat `None` the
            same as `"non_member"` — fail closed.
        """
        self._check_host(repo)
        try:
            client = self._get_client()
            resp = await request_with_retry(
                lambda: client.get(
                    f"/repos/{self._repo_path(repo)}/collaborators/"
                    f"{quote(username, safe='')}/permission"
                ),
                label=f"github member_role {repo.full_path}",
            )
            if resp.status_code == 404:
                return "non_member"
            resp.raise_for_status()
            permission = str(resp.json().get("permission") or "").lower()
            return "member" if permission in {"admin", "maintain", "write"} else "non_member"
        except Exception as e:  # noqa: BLE001 — fail closed, never raise into a security gate
            _log.warning(
                "github member_role lookup failed for %r on %s: %s",
                username, repo.full_path, e,
            )
            return None
