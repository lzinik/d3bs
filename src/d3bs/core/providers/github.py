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

import httpx

from ..config import ProviderConfig
from ..http_retry import request_with_retry
from . import RepoRef

_log = logging.getLogger(__name__)

_API_VERSION = "2022-11-28"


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
        resp = await self._get(
            f"/repos/{self._repo_path(repo)}/pulls/{mr_id}",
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
        resp = await self._get(
            f"/repos/{self._repo_path(repo)}/commits/{head_sha}/check-runs?per_page=100",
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
        client = self._get_client()
        resp = await request_with_retry(
            lambda: client.post(
                f"/repos/{self._repo_path(repo)}/issues/{mr_id}/comments",
                json={"body": body},
            ),
            label=f"github comment {repo.full_path}#{mr_id}",
        )
        resp.raise_for_status()
