"""GitLab REST API client implementing `RepoProvider`.

Supports both gitlab.com and self-hosted GitLab. Uses httpx directly rather
than `python-gitlab` so we stay async-native and get a single consistent
mocking story across providers.

The project is addressed by its URL-encoded `namespace/name` path; we never
need to look up numeric project ids.

Auth:
  - `token`: Personal Access Token via `PRIVATE-TOKEN` header.
  - `bearer`: OAuth access token via `Authorization: Bearer`.
  - `basic`: not supported by GitLab for most endpoints; rejected at init.

The client accepts an optional pre-built `httpx.AsyncClient` for testing.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import TypeAdapter

from ..config import ProviderConfig
from ..http_retry import request_with_retry
from . import MR, RepoProvider, RepoRef, ReviewComment

_log = logging.getLogger(__name__)


# Env vars `git` may legitimately read. Attacker-controllable names like
# GIT_SSH_COMMAND, GIT_PROXY_COMMAND, GIT_EXTERNAL_DIFF, GIT_PAGER, GIT_EDITOR
# are explicitly EXCLUDED (they can run arbitrary commands).
_GIT_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "HOME",
        "LANG",
        "LC_ALL",
        # Force-set below:
        # "GIT_TERMINAL_PROMPT"
    }
)


def _minimal_git_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k in _GIT_ENV_ALLOWLIST}
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


# Accepts the two git remote URL forms git itself produces:
#   * HTTPS: https://host[:port]/ns/sub/name[.git][/]
#     (port + trailing slash optional; the .git suffix is what git clones
#     into a `.git` dir, but most user-facing URLs omit it)
#   * SSH :  git@host:ns/sub/name[.git]          (scp-like form)
#     ssh://git@host[:port]/ns/sub/name[.git]    (URI form)
#
# Both deliberately allow nested namespace segments (`ns/sub/deeper/...`)
# — GitLab groups can nest arbitrarily and d3bs's `RepoRef.namespace`
# string already embeds the slashes verbatim.
#
# Regexes are intentionally strict (no `.*` wildcards) so a malformed
# URL fails parsing rather than silently producing a garbage RepoRef.
_HTTPS_URL_RE = re.compile(
    r"""
    ^
    https?://                  # scheme
    (?P<host>[^/:\s]+)         # host (no colons for port; captured separately)
    (?::\d+)?                  # optional :port (discarded)
    /
    (?P<path>[^\s]+?)          # repo path — non-greedy so the .git suffix matches
    (?:\.git)?                 # optional .git suffix
    /?                         # optional trailing slash
    $
    """,
    re.VERBOSE,
)
_SSH_URL_RE = re.compile(
    r"""
    ^
    (?:ssh://)?                # optional ssh:// scheme
    (?:[^@\s]+@)?              # optional user@ (typically `git@`)
    (?P<host>[^:/\s]+)         # host
    (?::\d+)?                  # optional :port (ssh URI form)
    [:/]                       # scp-like `:` or URI-style `/`
    (?P<path>[^\s]+?)
    (?:\.git)?
    /?
    $
    """,
    re.VERBOSE,
)


def parse_remote_url(url: str) -> RepoRef:
    """Parse a git remote URL into a :class:`RepoRef`.

    Used by the CLI's auto-detect flow: when the user runs
    ``d3bs solve ABC-928`` inside a working copy, we shell out to
    ``git remote get-url origin`` and feed the result here to avoid
    making them type ``--repo group/name``.

    Accepted forms:

    - ``https://gitlab.example.com/team/sub/app.git``
    - ``https://gitlab.example.com:8443/team/app``
    - ``git@gitlab.example.com:team/app.git`` (scp-like)
    - ``ssh://git@gitlab.example.com:22/team/app.git`` (URI)

    The ``.git`` suffix and any trailing ``/`` are stripped. The
    returned ``RepoRef.default_branch`` is ``"main"`` — the caller can
    override via ``.model_copy(update={"default_branch": ...})``.

    Raises
    ------
    ValueError
        The URL doesn't match either form, or decomposes into a path
        without at least one ``/`` (so no namespace).
    """
    stripped = url.strip()
    if not stripped:
        raise ValueError("remote URL is empty")

    # Reject obviously-unsupported schemes early. Without this guard the
    # SSH regex is permissive enough that ``file:///foo/bar`` etc. can
    # sneak through (the scheme keyword matches ``host``, the ``://``
    # matches the port-or-separator alternative, and the path matches).
    if not (
        stripped.startswith(("http://", "https://", "ssh://"))
        or stripped.startswith("git@")
    ):
        raise ValueError(
            f"unsupported scheme in remote URL (need http://, https://, "
            f"ssh://, or git@host:...): {url!r}"
        )

    m = _HTTPS_URL_RE.match(stripped) or _SSH_URL_RE.match(stripped)
    if m is None:
        raise ValueError(
            f"remote URL does not look like https:// or git@/ssh://: {url!r}"
        )

    host = m.group("host").lower()
    # Trim any leading slashes then split; GitLab groups nest arbitrarily
    # so everything except the last segment is the namespace.
    path = m.group("path").strip("/")
    parts = path.split("/")
    if len(parts) < 2:
        raise ValueError(
            f"remote URL has no namespace (need `<ns>/<name>`): {url!r}"
        )
    return RepoRef(
        host=host,
        namespace="/".join(parts[:-1]),
        name=parts[-1],
    )


def _bare_https_url(repo: RepoRef) -> str:
    """Credential-free HTTPS URL for a repo."""
    return f"https://{repo.host}/{repo.full_path}.git"


def _auth_url_from_bare(bare_url: str, token: str) -> str:
    """Insert `oauth2:<token>@` into a bare HTTPS URL. Used for clone only."""
    prefix = "https://"
    assert bare_url.startswith(prefix), f"expected https URL, got {bare_url!r}"
    return f"{prefix}oauth2:{token}@{bare_url[len(prefix):]}"


class _PrivateTokenAuth(httpx.Auth):
    def __init__(self, token: str) -> None:
        self._token = token

    def auth_flow(self, request: httpx.Request):  # noqa: ANN201
        request.headers["PRIVATE-TOKEN"] = self._token
        yield request


class _BearerAuth(httpx.Auth):
    def __init__(self, token: str) -> None:
        self._token = token

    def auth_flow(self, request: httpx.Request):  # noqa: ANN201
        request.headers["Authorization"] = f"Bearer {self._token}"
        yield request


def _auth_for(cfg: ProviderConfig) -> httpx.Auth:
    a = cfg.auth
    if a.type == "token":
        if not a.token:
            raise ValueError("GitLab token auth requires a token.")
        return _PrivateTokenAuth(a.token)
    if a.type == "bearer":
        if not a.token:
            raise ValueError("GitLab bearer auth requires a token.")
        return _BearerAuth(a.token)
    raise ValueError(f"Unsupported GitLab auth type: {a.type}")


def _project_path(repo: RepoRef) -> str:
    """URL-encode the `namespace/name` path as GitLab expects (%2F, not /)."""
    return quote(repo.full_path, safe="")


_review_comment_list_adapter = TypeAdapter(list[ReviewComment])


class GitLabClient(RepoProvider):
    """Minimal GitLab client for the MR flow."""

    name = "gitlab"

    def __init__(
        self,
        config: ProviderConfig,
        *,
        client: httpx.AsyncClient | None = None,
        timeout: float = 20.0,
    ) -> None:
        self._config = config
        self._base_url = config.url.rstrip("/")
        self._timeout = timeout
        self._client = client
        self._auth = _auth_for(config)
        self._token = config.auth.token  # kept for clone URL auth

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                auth=self._auth,
                timeout=self._timeout,
                headers={"Accept": "application/json", "Content-Type": "application/json"},
            )
        return self._client

    # ---------------------------------------------------------------- clone

    async def clone(
        self,
        repo: RepoRef,
        dest: Path,
        branch: str | None = None,
    ) -> None:
        """Clone the repo and scrub credentials from `.git/config`.

        We use token-embedded HTTPS for the clone step only; immediately
        after the clone succeeds we rewrite `remote.origin.url` back to the
        bare form so the token is not left on disk (and, critically, not
        visible to an LLM agent doing `cat .git/config` from inside the
        sandbox — which would otherwise ship the token to Anthropic as
        conversation context).

        Subsequent pushes must go through `push_branch()`, which re-attaches
        the token via `http.extraHeader` on a host-level git invocation that
        the sandbox (and therefore the LLM) never sees.
        """
        if not self._token:
            raise ValueError("GitLab clone requires a token in the ProviderConfig.")

        bare_url = _bare_https_url(repo)
        auth_url = _auth_url_from_bare(bare_url, self._token)

        argv = ["git", "clone", "--quiet"]
        if branch is not None:
            argv += ["--branch", branch]
        argv += [auth_url, str(dest)]

        await self._run_git(argv, label="git clone")

        # H2 fix: scrub credentials from .git/config. A freshly-cloned repo
        # has `remote.origin.url = https://oauth2:<token>@host/...` — remove
        # the credential.
        await self._run_git(
            ["git", "-C", str(dest), "remote", "set-url", "origin", bare_url],
            label="git remote set-url",
        )

    async def push_branch(
        self,
        repo: RepoRef,
        workspace: Path,
        branch: str,
    ) -> None:
        """Push a branch from the host — token stays out of the sandbox.

        Since we stripped the token from `.git/config` after clone (see
        `clone` above), a plain `git push` would fail with 401. We re-attach
        the token only on this single invocation via `-c http.extraHeader`,
        from the orchestrator (host) — the sandbox / LLM never see it.
        """
        if not self._token:
            raise ValueError("GitLab push requires a token in the ProviderConfig.")

        argv = [
            "git",
            "-C",
            str(workspace),
            "-c",
            f"http.extraHeader=PRIVATE-TOKEN: {self._token}",
            "push",
            "-u",
            "origin",
            branch,
        ]
        await self._run_git(argv, label="git push")

    async def fetch_origin(
        self,
        workspace: Path,
        *,
        prune: bool = True,
        refspec: str | None = None,
    ) -> None:
        """Fetch ``origin`` from the host, injecting the PAT via header.

        Companion to :meth:`clone` and :meth:`push_branch`. Used by the
        warm-clone cache (:mod:`d3bs.core.cache.clone_cache`) to keep
        a cached working tree up to date without having to re-clone.

        Same security posture as ``push_branch``: the PAT is attached via
        ``-c http.extraHeader=...`` for this single invocation only; the
        cached repo's ``.git/config`` still has the bare URL (no creds
        on disk, no creds visible to any sandbox that later copies the
        directory).

        Parameters
        ----------
        workspace:
            Host path to the cached repo (must contain ``.git``).
        prune:
            When True (default) pass ``--prune`` so deleted remote
            branches are cleaned up locally.
        refspec:
            Optional refspec to fetch (e.g. ``"main"`` or
            ``"+refs/heads/*:refs/remotes/origin/*"``). ``None`` fetches
            the default set configured on ``origin`` — usually what you
            want.

        Raises
        ------
        ValueError:
            ``self._token`` is empty — fetch needs authentication for
            private GitLab repos, and our cache use case is always
            private.
        RuntimeError:
            Underlying ``git fetch`` failed; error message is
            token-redacted before being raised.
        """
        if not self._token:
            raise ValueError("GitLab fetch requires a token in the ProviderConfig.")

        argv = [
            "git",
            "-C",
            str(workspace),
            "-c",
            f"http.extraHeader=PRIVATE-TOKEN: {self._token}",
            "fetch",
        ]
        if prune:
            argv.append("--prune")
        argv.append("origin")
        if refspec:
            argv.append(refspec)
        await self._run_git(argv, label="git fetch")

    async def _run_git(self, argv: list[str], *, label: str) -> None:
        """Run a git subprocess with the minimal env + token-redacted errors."""
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=_minimal_git_env(),
        )
        _, stderr = await proc.communicate()
        if proc.returncode != 0:
            msg = stderr.decode("utf-8", errors="replace")
            if self._token:
                msg = msg.replace(self._token, "<redacted>")
            raise RuntimeError(
                f"{label} failed (exit={proc.returncode}): {msg.strip()}"
            )

    # ------------------------------------------------------------ MR ops

    async def create_mr(
        self,
        repo: RepoRef,
        *,
        source_branch: str,
        target_branch: str,
        title: str,
        body: str,
        draft: bool = False,
        labels: list[str] | None = None,
    ) -> MR:
        """Open a merge request on the project.

        Parameters
        ----------
        labels:
            Optional list of label names. Passed to GitLab as a comma-
            separated string (both v4 request formats accept strings;
            list-of-strings is version-specific). Non-existent label
            names are silently ignored by GitLab's `labels=` parameter
            — we do NOT pre-check existence, since the typical d3bs
            label (`d3bs`, `needs-human`) is pre-provisioned on each
            project and a missing one is non-fatal.
        """
        client = self._get_client()
        path = f"/api/v4/projects/{_project_path(repo)}/merge_requests"
        title_full = f"Draft: {title}" if draft else title
        payload: dict[str, Any] = {
            "source_branch": source_branch,
            "target_branch": target_branch,
            "title": title_full,
            "description": body,
            "remove_source_branch": True,
        }
        # Deduplicate + preserve input order. Empty list → skip the field
        # entirely (GitLab defaults to no labels).
        if labels:
            seen: set[str] = set()
            clean: list[str] = []
            for name in labels:
                if name in seen:
                    continue
                seen.add(name)
                clean.append(name)
            payload["labels"] = ",".join(clean)
        resp = await request_with_retry(
            lambda: client.post(path, json=payload),
            label=f"gitlab create_mr {repo.full_path}",
        )
        resp.raise_for_status()
        return _mr_from_json(resp.json())

    async def update_mr(
        self,
        repo: RepoRef,
        mr_id: str,
        *,
        title: str | None = None,
        body: str | None = None,
    ) -> MR:
        client = self._get_client()
        path = f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}"
        payload: dict[str, Any] = {}
        if title is not None:
            payload["title"] = title
        if body is not None:
            payload["description"] = body
        if not payload:
            raise ValueError("update_mr called with nothing to change")
        resp = await request_with_retry(
            lambda: client.put(path, json=payload),
            label=f"gitlab update_mr {mr_id}",
        )
        resp.raise_for_status()
        return _mr_from_json(resp.json())

    async def list_review_comments(
        self,
        repo: RepoRef,
        mr_id: str,
        *,
        only_unresolved: bool = True,
    ) -> list[ReviewComment]:
        client = self._get_client()
        path = f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}/discussions"
        all_discussions: list[dict[str, Any]] = []
        next_path: str | None = path + "?per_page=100"
        while next_path:
            current = next_path
            # Bind `current` via default arg so the lambda captures the
            # current iteration's value, not the loop-variable's binding.
            # Without this, B023 fires and a future refactor that defers the
            # lambda's evaluation would silently fetch the wrong page.
            # Annotate the default arg explicitly so mypy can infer the
            # lambda's return type (httpx.Response) without ambiguity.
            def _send(c: str = current) -> Any:
                return client.get(c)
            resp = await request_with_retry(
                _send,
                label=f"gitlab discussions {mr_id}",
            )
            resp.raise_for_status()
            all_discussions.extend(resp.json())
            next_page = resp.headers.get("X-Next-Page", "").strip()
            next_path = path + f"?per_page=100&page={next_page}" if next_page else None

        comments: list[ReviewComment] = []
        for disc in all_discussions:
            disc_id = disc.get("id")
            notes = disc.get("notes", [])
            for note in notes:
                if note.get("system"):
                    continue  # skip system notes (e.g. "changed title")
                resolved = bool(note.get("resolved"))
                if only_unresolved and resolved:
                    continue
                position = note.get("position") or {}
                comments.append(
                    ReviewComment(
                        id=str(note["id"]),
                        discussion_id=str(disc_id) if disc_id else None,
                        body=note.get("body", ""),
                        author=(note.get("author") or {}).get("username", "unknown"),
                        file_path=position.get("new_path") or position.get("old_path"),
                        line=position.get("new_line") or position.get("old_line"),
                        created_at=note["created_at"],
                        resolved=resolved,
                    )
                )
        return comments

    async def reply_to_review_comment(
        self,
        repo: RepoRef,
        mr_id: str,
        comment: ReviewComment,
        body: str,
    ) -> None:
        if not comment.discussion_id:
            raise ValueError(
                "Cannot reply to comment without discussion_id (likely a general "
                "MR comment, not a diff thread). Use post_mr_comment instead."
            )
        client = self._get_client()
        path = (
            f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}"
            f"/discussions/{comment.discussion_id}/notes"
        )
        resp = await request_with_retry(
            lambda: client.post(path, json={"body": body}),
            label=f"gitlab reply_to_comment {mr_id}",
        )
        resp.raise_for_status()

    async def post_mr_comment(
        self,
        repo: RepoRef,
        mr_id: str,
        body: str,
    ) -> None:
        client = self._get_client()
        path = f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}/notes"
        resp = await request_with_retry(
            lambda: client.post(path, json={"body": body}),
            label=f"gitlab mr_comment {mr_id}",
        )
        resp.raise_for_status()

    # ------------------------------------------------------------------
    # MR followup endpoints (consumed by d3bs.core.followup tasks)
    # ------------------------------------------------------------------
    #
    # The followup subsystem (CIWatcher / RebaseWatcher / MergeReadiness)
    # polls these methods on intervals to babysit open MRs through to
    # merge / close. The methods are deliberately tight in scope — each
    # returns only the fields the corresponding watcher needs.

    async def latest_pipeline_status(
        self,
        repo: RepoRef,
        *,
        mr_id: str,
    ) -> str | None:
        """Return the latest pipeline status for the MR, or None if absent.

        Possible return values: ``"success"``, ``"failed"``, ``"running"``,
        ``"pending"``, ``"created"``, ``"canceled"``, ``"skipped"``,
        ``"manual"``, ``"preparing"``, ``"waiting_for_resource"``.

        Returns ``None`` when the MR has no pipeline yet (common right
        after MR creation, before push triggers the first build).
        """
        client = self._get_client()
        path = (
            f"/api/v4/projects/{_project_path(repo)}/merge_requests/"
            f"{mr_id}/pipelines"
        )

        def _get() -> Any:
            return client.get(path, params={"per_page": 1})

        resp = await request_with_retry(_get, label=f"gitlab mr_pipelines {mr_id}")
        resp.raise_for_status()
        data = resp.json()
        if not isinstance(data, list) or not data:
            return None
        latest = data[0]
        return latest.get("status") if isinstance(latest, dict) else None

    async def commits_behind_target(
        self,
        repo: RepoRef,
        *,
        mr_id: str,
    ) -> int:
        """Return the count of commits the MR's target branch has that the
        source branch doesn't (i.e. how far the source has drifted behind).

        Implemented via the GitLab compare endpoint, comparing
        ``source_branch...target_branch`` and counting the returned commits
        (these are commits in target NOT in source).
        """
        client = self._get_client()
        # Fetch the MR to learn source/target branch names.
        mr_path = (
            f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}"
        )

        def _get_mr() -> Any:
            return client.get(mr_path)

        mr_resp = await request_with_retry(_get_mr, label=f"gitlab mr {mr_id}")
        mr_resp.raise_for_status()
        mr = mr_resp.json()
        source = mr.get("source_branch")
        target = mr.get("target_branch", "main")
        if not source:
            return 0

        compare_path = f"/api/v4/projects/{_project_path(repo)}/repository/compare"

        def _get_compare() -> Any:
            return client.get(
                compare_path, params={"from": source, "to": target}
            )

        cmp_resp = await request_with_retry(
            _get_compare, label=f"gitlab compare {source}...{target}"
        )
        cmp_resp.raise_for_status()
        compare = cmp_resp.json()
        commits = compare.get("commits") or []
        return len(commits)

    async def fetch_mr_state(
        self,
        repo: RepoRef,
        *,
        mr_id: str,
    ) -> dict[str, Any]:
        """Return a small dict summarising the MR's mergeability state.

        Keys returned:

          - ``state``: "opened" | "merged" | "closed" | "locked"
          - ``has_conflicts``: bool
          - ``merge_status``: "can_be_merged" | "cannot_be_merged" |
            "checking" | "unchecked"
          - ``approved``: bool (only meaningful on GitLab Premium+)

        The followup MergeReadiness task uses this to decide between
        terminate / noop / auto-merge.
        """
        client = self._get_client()
        path = (
            f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}"
        )

        def _get() -> Any:
            return client.get(path)

        resp = await request_with_retry(_get, label=f"gitlab mr_state {mr_id}")
        resp.raise_for_status()
        data = resp.json()
        return {
            "state": data.get("state", "opened"),
            "has_conflicts": bool(data.get("has_conflicts", False)),
            "merge_status": data.get("detailed_merge_status")
            or data.get("merge_status"),
            "approved": bool(data.get("approved", False)),
        }


def _mr_from_json(data: dict[str, Any]) -> MR:
    return MR(
        id=str(data.get("iid") or data.get("id")),
        url=data.get("web_url", ""),
        title=data.get("title", ""),
        body=data.get("description", "") or "",
        source_branch=data.get("source_branch", ""),
        target_branch=data.get("target_branch", ""),
        state=data.get("state", "opened"),
    )
