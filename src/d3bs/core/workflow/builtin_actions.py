"""Builtin action library — the orchestrator's deterministic verbs, unbundled.

Each action is a thin, journaled wrapper over code that already exists
(provider clients, sandbox, caches). Everything here is SDK-free.

Conventions:

- repo-addressed actions take ``repo_host`` + ``repo_path`` (+ optional
  ``default_branch``); ``repo.*`` actions route to the provider whose
  configured URL matches the host (ProviderRouter — unmatched refuses).
- results are JSON-serializable dicts (they are journaled verbatim).
- failures raise ``ActionError`` (routable via edges) — including the git
  failures that the legacy ``_finalize_mr`` surfaced as bare
  ``RuntimeError`` with no needs-human comment.
"""

from __future__ import annotations

import asyncio
import json
import posixpath
import re
import shlex
import socket
import time
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from ..outbound_text import sanitize_provider_text
from ..providers import RepoRef
from ..urlpolicy import (
    EgressPolicy,
    OutboundURLError,
    assert_resolved_ip_allowed,
    validate_outbound_url,
)
from .actions import ActionContext, ActionError, ActionRegistry, Idempotency

# git_commit_all only: shape check on ctx.run_id (engine/state-assigned,
# e.g. "exp-<hex>" from the export sidecar or the engine's own run ids).
# Belt-and-braces on top of the shlex.quote below — see C1.
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


def _repo_ref(args: dict[str, Any]) -> RepoRef:
    host = args.get("repo_host")
    path = args.get("repo_path")
    if not host or not path:
        raise ActionError("repo_host and repo_path are required")
    namespace, _, name = str(path).rpartition("/")
    if not namespace or not name:
        raise ActionError(f"repo_path {path!r} must look like 'namespace/name'")
    return RepoRef(
        host=str(host),
        namespace=namespace,
        name=name,
        default_branch=str(args.get("default_branch") or "main"),
    )


# ---------------------------------------------------------------------------
#  workspace.*
# ---------------------------------------------------------------------------


async def workspace_setup(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Sandbox start + warm-clone (cold fallback) + git identity.

    Mirrors orchestrator steps 7-11. Cache failures degrade to a cold
    clone — the cache must never fail a run.
    """
    from ..cache.clone_cache import copy_into, ensure_warm_clone

    repo = _repo_ref(args)
    gitlab = ctx.provider("gitlab")
    use_cache = bool(args.get("use_cache", True))
    refresh = bool(args.get("refresh_cache", False))

    # H14: record the handle before start() so that any cleanup path keyed
    # off ctx.state["workspace_handle"] can find it even if start() raises.
    # The primary defense against a leaked container is inside
    # DockerSandbox.start() itself (it self-destroys on failure after
    # `docker run` succeeds) — this ordering is cheap, additional safety.
    sandbox = ctx.sandbox_factory()
    ctx.state["workspace_handle"] = sandbox
    await sandbox.start()
    workspace = sandbox.workspace_path()

    cloned = False
    if use_cache:
        try:
            cached_path, cache_status = await ensure_warm_clone(
                repo,
                gitlab,
                cache_root_override=ctx.config.sandbox.cache_root,
                refresh=refresh,
            )
            if cache_status != "bypass":
                from pathlib import Path

                await copy_into(cached_path, Path(workspace))
                cloned = True
        except Exception as e:  # noqa: BLE001 - cache degrades, never kills the run
            ctx.log.warning("warm-clone cache failed (%s); falling back to cold clone", e)
    if not cloned:
        from pathlib import Path

        await gitlab.clone(repo, dest=Path(workspace), branch=repo.default_branch)

    author_name = str(args.get("commit_author_name") or "d3bs-bot")
    author_email = str(args.get("commit_author_email") or "d3bs-bot@example.com")
    ident = await sandbox.exec(
        f"git config user.email {shlex.quote(author_email)} && "
        f"git config user.name {shlex.quote(author_name)}"
    )
    if not ident.ok:
        raise ActionError(f"git identity setup failed: {ident.stderr.strip()}")
    return {"workspace": workspace, "warm_cache": cloned}


async def workspace_teardown(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:  # noqa: ARG001 - action-handler signature contract; every action takes (ctx, args)
    sandbox = ctx.state.pop("workspace_handle", None)
    if sandbox is not None:
        await sandbox.destroy()
        return {"destroyed": True}
    return {"destroyed": False}


# ---------------------------------------------------------------------------
#  git.*  (run inside the live workspace sandbox)
# ---------------------------------------------------------------------------


async def git_create_branch(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    branch = args.get("branch")
    if not branch:
        raise ActionError("branch is required")
    sandbox = ctx.require_workspace()
    result = await sandbox.exec(f"git checkout -b {shlex.quote(str(branch))}")
    if not result.ok:
        # Legacy _finalize_mr raised a bare RuntimeError here and no
        # needs-human comment was ever posted. As an ActionError this is
        # a routable node failure — the doc sends it to the escalation path.
        raise ActionError(f"git checkout -b failed: {result.stderr.strip()}")
    return {"branch": branch}


async def git_commit_all(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    message = args.get("message")
    if not message:
        raise ActionError("message is required")
    # run_id is engine state, never a caller-supplied argument (C1: an
    # unquoted, action-args-controlled run_id was a host shell-injection
    # reachable from the export sidecar's run_action escape hatch).
    if "run_id" in args:
        raise ActionError("run_id is not an action argument")
    run_id = str(ctx.run_id)
    if not _RUN_ID_RE.match(run_id):
        raise ActionError(
            f"invalid run_id {run_id!r}: must match {_RUN_ID_RE.pattern}"
        )
    sandbox = ctx.require_workspace()
    status = await sandbox.exec("git status --porcelain")
    if not status.stdout.strip():
        # Porcelain-clean: either nothing to commit (loud failure — an MR
        # with no changes is a doc/agent bug upstream) or a retry after a
        # successful commit (idempotent success).
        head = await sandbox.exec("git log -1 --pretty=%B")
        if f"D3bs-Run-Id: {run_id}" in head.stdout:
            return {"committed": False, "already_committed": True}
        raise ActionError("nothing to commit: working tree is clean")
    # shlex.quote the trailer too, belt-and-braces on top of the run_id
    # shape check above (C1).
    trailer = shlex.quote(f"D3bs-Run-Id: {run_id}")
    result = await sandbox.exec(
        f"git add -A && git commit -m {shlex.quote(str(message))} -m {trailer}"
    )
    if not result.ok:
        raise ActionError(f"git commit failed: {result.stderr.strip()}")
    return {"committed": True, "already_committed": False}


# ---------------------------------------------------------------------------
#  jira.*
# ---------------------------------------------------------------------------


async def jira_fetch_ticket(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    ticket_id = args.get("ticket_id")
    if not ticket_id:
        raise ActionError("ticket_id is required")
    jira = ctx.provider("jira")
    ticket = await jira.fetch(str(ticket_id))
    return {"ticket": ticket.model_dump(mode="json")}


async def jira_post_comment(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    ticket_id, body = args.get("ticket_id"), args.get("body")
    if not ticket_id or not body:
        raise ActionError("ticket_id and body are required")
    await ctx.provider("jira").post_comment(str(ticket_id), str(body))
    return {"posted": True}


async def jira_link_mr(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Legacy _finalize_mr's ticket link-back, text preserved verbatim."""
    ticket_id, mr_url = args.get("ticket_id"), args.get("mr_url")
    if not ticket_id or not mr_url:
        raise ActionError("ticket_id and mr_url are required")
    draft = bool(args.get("draft", False))
    body = (
        f"d3bs opened MR: {mr_url}\n\n"
        f"{'(draft — tests did not pass)' if draft else ''}"
    ).strip()
    await ctx.provider("jira").post_comment(str(ticket_id), body)
    return {"posted": True}


# ---------------------------------------------------------------------------
#  gitlab.*  (explicit-provider actions used by ticket_to_mr)
# ---------------------------------------------------------------------------


async def gitlab_push_branch(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    from pathlib import Path

    branch = args.get("branch")
    if not branch:
        raise ActionError("branch is required")
    repo = _repo_ref(args)
    sandbox = ctx.require_workspace()
    # Host-side push: the PAT re-attaches via http.extraHeader and never
    # enters the sandbox (the H2 invariant, unchanged).
    await ctx.provider("gitlab").push_branch(
        repo, workspace=Path(sandbox.workspace_path()), branch=str(branch)
    )
    return {"pushed": True, "branch": branch}


async def gitlab_create_mr(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    repo = _repo_ref(args)
    required = ("source_branch", "title", "body")
    missing = [k for k in required if not args.get(k)]
    if missing:
        raise ActionError(f"missing required args: {missing}")
    # L13: `labels` must be a list. A bare string (a workflow author
    # writing `labels: "urgent"` instead of `labels: ["urgent"]`) used to
    # pass the `"d3bs" not in labels` substring check and then get
    # spread character-by-character by `[*labels]` — silently turning
    # one label into `["d3bs", 'u', 'r', 'g', 'e', 'n', 't']`.
    raw_labels = args.get("labels")
    if raw_labels is None:
        labels: list[str] = []
    elif isinstance(raw_labels, str):
        labels = [raw_labels]
    elif isinstance(raw_labels, list) and all(isinstance(x, str) for x in raw_labels):
        labels = list(raw_labels)
    else:
        raise ActionError(
            f"labels must be a string or a list of strings, got {raw_labels!r}"
        )
    if "d3bs" not in labels:
        labels = ["d3bs", *labels]
    gitlab = ctx.provider("gitlab")
    source_branch = str(args["source_branch"])
    # M13/decision #8: `create_mr` has no external idempotency key of its
    # own (GitLab hands back a new MR id on every POST), so a re-run
    # after an unknown-state crash (the earlier attempt's response never
    # made it back, or the process died between the POST and the journal
    # write) would open a duplicate MR. Look the MR up by source branch
    # first — GitLab enforces at most one *open* MR per source branch per
    # target project, so this lookup IS the idempotency key. Only a fresh
    # POST when none is found.
    existing = await gitlab.find_mr_by_source_branch(repo, source_branch)
    if existing is not None:
        return {
            "mr_id": existing.id,
            "mr_url": existing.url,
            "title": existing.title,
            "already_created": True,
        }
    mr = await gitlab.create_mr(
        repo,
        source_branch=source_branch,
        target_branch=str(args.get("target_branch") or repo.default_branch),
        title=str(args["title"]),
        body=str(args["body"]),
        draft=bool(args.get("draft", False)),
        labels=labels,
    )
    return {"mr_id": mr.id, "mr_url": mr.url, "title": mr.title, "already_created": False}


async def gitlab_post_mr_comment(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    mr_id, body = args.get("mr_id"), args.get("body")
    if not mr_id:
        raise ActionError("mr_id is required")
    if not body:
        return {"posted": False, "reason": "empty body"}
    # H6: model-authored text posted verbatim to a provider — neutralise
    # quick-action lines / mass mentions / control chars before it can
    # reach the note-creation API (defense-in-depth alongside the
    # recorder-model validators in `d3bs.core.tools`, which most of this
    # text should already have passed through).
    safe_body = sanitize_provider_text(str(body), provider="gitlab")
    await ctx.provider("gitlab").post_mr_comment(_repo_ref(args), str(mr_id), safe_body)
    return {"posted": True}


# ---------------------------------------------------------------------------
#  repo.*  (provider-routed: gitlab or github by repo host)
# ---------------------------------------------------------------------------


async def repo_check_mr(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Aggregate MR/PR state for watcher workflows.

    Returns ``{provider, mr_state, ci_status, has_conflicts, approved,
    behind_count}`` in GitLab vocabulary regardless of provider.
    """
    repo = _repo_ref(args)
    mr_id = args.get("mr_id")
    if not mr_id:
        raise ActionError("mr_id is required")
    name, client = ctx.router.resolve(repo.host)
    state = await client.fetch_mr_state(repo, mr_id=str(mr_id))
    ci_status = await client.latest_pipeline_status(repo, mr_id=str(mr_id))
    behind: int | None = None
    if hasattr(client, "commits_behind_target"):
        try:
            behind = await client.commits_behind_target(repo, mr_id=str(mr_id))
        except Exception:  # noqa: BLE001 - advisory metric, never fail the check on it
            behind = None
    return {
        "provider": name,
        "mr_state": state.get("state"),
        "ci_status": ci_status,
        "has_conflicts": bool(state.get("has_conflicts")),
        "approved": state.get("approved"),
        "behind_count": behind,
    }


async def repo_post_mr_comment(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    repo = _repo_ref(args)
    mr_id, body = args.get("mr_id"), args.get("body")
    if not mr_id:
        raise ActionError("mr_id is required")
    if not body:
        return {"posted": False, "reason": "empty body"}
    name, client = ctx.router.resolve(repo.host)
    # H6: see gitlab_post_mr_comment — same sanitisation, provider-routed.
    safe_body = sanitize_provider_text(str(body), provider=name)
    await client.post_mr_comment(repo, str(mr_id), safe_body)
    return {"posted": True}


# ---------------------------------------------------------------------------
#  escalate.*
# ---------------------------------------------------------------------------


async def escalate_post_needs_human(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Best-effort needs-human notification. Never fails the run."""
    # H6: `reason` is a deterministic action argument, but it's typically
    # sourced from engine/agent state (e.g. an escalation's reason text)
    # rather than a recorder call this process itself validated — sanitise
    # it the same way a recorder-model field would have been.
    reason = sanitize_provider_text(str(args.get("reason") or "unspecified"))
    body = f"d3bs could not complete this autonomously.\n\nReason: {reason}"
    posted: list[str] = []
    ticket_id = args.get("ticket_id")
    if ticket_id and "jira" in ctx.providers:
        try:
            await ctx.provider("jira").post_comment(str(ticket_id), body)
            posted.append("jira")
        except Exception as e:  # noqa: BLE001 - best-effort notification, never fails the run
            ctx.log.warning("needs-human Jira comment failed: %s", e)
    mr_id = args.get("mr_id")
    if mr_id and args.get("repo_host"):
        try:
            _, client = ctx.router.resolve(str(args["repo_host"]))
            await client.post_mr_comment(_repo_ref(args), str(mr_id), body)
            posted.append("mr")
        except Exception as e:  # noqa: BLE001 - best-effort notification, never fails the run
            ctx.log.warning("needs-human MR comment failed: %s", e)
    return {"posted": posted, "reason": reason}


# ---------------------------------------------------------------------------
#  http.*  (generic HTTP — PR 5.3, plan §3 item 7)
#
#  http.fetch (RETRY_SAFE, GET/HEAD only) and http.request (NEVER_RERUN,
#  any method) share this implementation. Every hop — the initial URL AND
#  every redirect `Location` — goes through the same outbound-URL egress
#  policy `core/urlpolicy.py` uses for LLM/embeddings/provider base URLs
#  (H4), untrusted (never `trusted_operator_config=True`): a workflow
#  document's `url` argument is tenant-controlled, exactly the tier that
#  module's docstring says must get the strict check.
# ---------------------------------------------------------------------------

_HTTP_FETCH_METHODS = frozenset({"GET", "HEAD"})
_HTTP_REQUEST_METHODS = frozenset({"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"})
_HTTP_DEFAULT_TIMEOUT_SECONDS = 30.0
_HTTP_MAX_TIMEOUT_SECONDS = 120.0
_HTTP_DEFAULT_MAX_BYTES = 1_048_576  # 1 MiB
_HTTP_MAX_MAX_BYTES = 4 * 1_048_576  # 4 MiB
_HTTP_MAX_REDIRECTS = 5
_HTTP_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_HTTP_ERROR_BODY_TAIL_CHARS = 512
# Response headers never surfaced to the node's outputs (journaled,
# visible via GET /api/runs/{id}): a Set-Cookie the target chose to send
# back, or an Authorization/Proxy-Authorization a redirect target
# unexpectedly echoed, would otherwise leak into run state.
_HTTP_DROPPED_RESPONSE_HEADERS = frozenset(
    {"set-cookie", "authorization", "proxy-authorization"}
)


def _capped_number(
    args: dict[str, Any], key: str, default: float, cap: float, *, action_name: str
) -> float:
    """Parse a positive numeric arg, clamped (not rejected) to `cap` — the
    brief's own wording for every ceiling in this module ("default N, cap
    M") is a clamp, matching `SandboxConfig`'s existing `max_output_bytes`/
    `orphan_max_age_hours` pattern of "generous default, hard ceiling"."""
    raw = args.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, int | float):
        raise ActionError(f"{action_name}: {key} must be a number")
    value = float(raw)
    if value <= 0:
        raise ActionError(f"{action_name}: {key} must be positive")
    return min(value, cap)


def _validate_str_dict(value: Any, field: str, *, action_name: str) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in value.items()
    ):
        raise ActionError(f"{action_name}: {field} must be a dict[str, str]")
    return dict(value)


def _validate_hop_url(url: str, *, action_name: str, policy: EgressPolicy) -> str:
    """Validate one hop's URL (the initial request, or a redirect
    `Location`) against the outbound egress policy. Returns the hostname
    (for error/log messages — never the full URL, which may carry a
    tenant-supplied query string).

    `validate_outbound_url` rejects any URL carrying a query string or
    fragment outright — H4's defence against a *base* URL that gets
    string-concatenated with a path, letting a stray "?" swallow the
    appended path into the query. That defence doesn't apply here: this
    URL is the full request target, never concatenated onto. So we
    validate the origin alone (scheme + host, no path/query/fragment)
    structurally and via DNS/IP-range resolution, then let httpx send the
    actual `url` (with its own path/query) once the origin clears.

    Second check, `assert_resolved_ip_allowed`: a fresh resolution of the
    same host, run again right before the request for this hop. This is
    the same "narrow, don't claim to close, the DNS-rebinding TOCTOU
    window" pattern `core/drivers/__init__.py::build_driver` already uses
    for LLM base URLs (validate at write time AND at construction time) —
    `core/urlpolicy.py`'s module docstring names a connect-time IP pin as
    the actual close, tracked separately (Phase 2 scope there; out of
    scope here too).
    """
    parsed = urlsplit(url)
    origin = urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))
    try:
        validate_outbound_url(origin, purpose=action_name, config=policy)
    except OutboundURLError as e:
        raise ActionError(str(e)) from e
    host = parsed.hostname or ""
    if not policy.host_allowed(host):
        try:
            infos = socket.getaddrinfo(host, None)
        except OSError as e:
            raise ActionError(f"{action_name}: could not resolve host {host!r}") from e
        for info in infos:
            ip = str(info[4][0])
            try:
                assert_resolved_ip_allowed(host, ip, config=policy)
            except OutboundURLError as e:
                raise ActionError(str(e)) from e
    return host


async def _read_capped(
    response: httpx.Response, max_bytes: int
) -> tuple[bytes, bool]:
    """Stream `response`'s body, stopping (not draining) at `max_bytes` —
    unlike the sandbox's own bounded reader, an HTTP response is under no
    obligation to keep writing into a pipe we stop reading, so there is no
    "reader must keep draining or the writer blocks forever" hazard here.
    Returns `(captured_bytes, truncated)`."""
    chunks: list[bytes] = []
    captured = 0
    truncated = False
    async for chunk in response.aiter_bytes():
        remaining = max_bytes - captured
        if remaining <= 0:
            truncated = True
            break
        take = chunk[:remaining]
        chunks.append(take)
        captured += len(take)
        if len(chunk) > remaining:
            truncated = True
            break
    return b"".join(chunks), truncated


def _clean_response_headers(headers: httpx.Headers) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in _HTTP_DROPPED_RESPONSE_HEADERS:
            continue
        out[lk] = v
    return out


async def _http_call(
    ctx: ActionContext,  # noqa: ARG001 - action-handler signature contract
    args: dict[str, Any],
    *,
    action_name: str,
    allowed_methods: frozenset[str],
    default_method: str | None,
    allow_body: bool,
) -> dict[str, Any]:
    url = args.get("url")
    if not url or not isinstance(url, str):
        raise ActionError(f"{action_name}: url is required")
    raw_method = args.get("method", default_method)
    if not raw_method or not isinstance(raw_method, str):
        raise ActionError(f"{action_name}: method is required")
    method = raw_method.upper()
    if method not in allowed_methods:
        raise ActionError(
            f"{action_name}: method must be one of {sorted(allowed_methods)}, "
            f"got {raw_method!r}"
        )

    headers = _validate_str_dict(args.get("headers"), "headers", action_name=action_name)
    params = _validate_str_dict(args.get("params"), "params", action_name=action_name)
    timeout_seconds = _capped_number(
        args, "timeout_seconds", _HTTP_DEFAULT_TIMEOUT_SECONDS,
        _HTTP_MAX_TIMEOUT_SECONDS, action_name=action_name,
    )
    max_bytes = int(
        _capped_number(
            args, "max_bytes", _HTTP_DEFAULT_MAX_BYTES, _HTTP_MAX_MAX_BYTES,
            action_name=action_name,
        )
    )
    ok_statuses = args.get("ok_statuses")
    if ok_statuses is not None and (
        not isinstance(ok_statuses, list)
        or not all(isinstance(s, int) and not isinstance(s, bool) for s in ok_statuses)
    ):
        raise ActionError(f"{action_name}: ok_statuses must be a list of integers")
    expect_json = bool(args.get("expect_json", False))

    content: bytes | None = None
    if allow_body:
        json_body = args.get("json")
        raw_body = args.get("body")
        if json_body is not None and raw_body is not None:
            raise ActionError(f"{action_name}: json and body are mutually exclusive")
        if json_body is not None:
            content = json.dumps(json_body).encode("utf-8")
            if not any(k.lower() == "content-type" for k in headers):
                headers["Content-Type"] = "application/json"
        elif raw_body is not None:
            if not isinstance(raw_body, str):
                raise ActionError(f"{action_name}: body must be a string")
            content = raw_body.encode("utf-8")

    policy = EgressPolicy.from_env()
    started = time.monotonic()
    current_url = url
    current_method = method
    current_content = content
    current_headers = dict(headers)
    current_params: dict[str, str] | None = params or None

    async with httpx.AsyncClient(
        follow_redirects=False, timeout=httpx.Timeout(timeout_seconds)
    ) as client:
        hop = 0
        while True:
            host = _validate_hop_url(current_url, action_name=action_name, policy=policy)
            try:
                async with client.stream(
                    current_method,
                    current_url,
                    headers=current_headers,
                    params=current_params,
                    content=current_content,
                ) as response:
                    body_bytes, truncated = await _read_capped(response, max_bytes)
                    status = response.status_code
                    resp_headers = _clean_response_headers(response.headers)
                    location = response.headers.get("location")
            except httpx.TimeoutException as e:
                raise ActionError(
                    f"{action_name}: request to {host} timed out after {timeout_seconds}s"
                ) from e
            except httpx.HTTPError as e:
                raise ActionError(
                    f"{action_name}: request to {host} failed: {type(e).__name__}"
                ) from e

            if status in _HTTP_REDIRECT_STATUSES and location and hop < _HTTP_MAX_REDIRECTS:
                hop += 1
                next_url = urljoin(current_url, location)
                prev_host = urlsplit(current_url).hostname or ""
                next_host = urlsplit(next_url).hostname or ""
                cross_host = next_host.lower() != prev_host.lower()
                if status == 303 or (status in (301, 302) and current_method == "POST"):
                    current_method = "GET"
                    current_content = None
                current_url = next_url
                current_params = None  # already folded into next_url, if any
                if cross_host:
                    current_headers = {
                        k: v for k, v in current_headers.items() if k.lower() != "authorization"
                    }
                continue
            break

    elapsed_ms = int((time.monotonic() - started) * 1000)
    body_text = body_bytes.decode("utf-8", errors="replace")
    content_type = resp_headers.get("content-type", "")
    parsed_json: Any = None
    if expect_json or "json" in content_type:
        try:
            parsed_json = json.loads(body_text)
        except ValueError:
            parsed_json = None

    ok = (status in ok_statuses) if ok_statuses is not None else (200 <= status < 300)
    if not ok:
        tail = body_text[:_HTTP_ERROR_BODY_TAIL_CHARS]
        suffix = f": {tail}" if tail else ""
        raise ActionError(f"{action_name}: {status} from {host}{suffix}")

    return {
        "status": status,
        "headers": resp_headers,
        "body_text": body_text,
        "truncated": truncated,
        "json": parsed_json,
        "url_final": current_url,
        "elapsed_ms": elapsed_ms,
    }


async def http_fetch(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    return await _http_call(
        ctx, args,
        action_name="http.fetch",
        allowed_methods=_HTTP_FETCH_METHODS,
        default_method="GET",
        allow_body=False,
    )


async def http_request(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    return await _http_call(
        ctx, args,
        action_name="http.request",
        allowed_methods=_HTTP_REQUEST_METHODS,
        default_method=None,
        allow_body=True,
    )


# ---------------------------------------------------------------------------
#  shell.*  (generic sandboxed shell — PR 5.3, plan §3 item 7)
# ---------------------------------------------------------------------------

# Env var names shell.run may never set inside the sandbox child, even
# though a `docker exec -e` call can never see the HOST's own values for
# them (the sandbox never inherits host env — see `docker.py`): letting a
# workflow author override the CONTAINER's own PATH/HOME/D3BS_*/LD_*/DYLD_*
# is a binary-hijack / dynamic-linker-injection primitive against whatever
# runs next in that shell, image-provided or not.
_SHELL_ENV_NAME_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_SHELL_ENV_DENIED_EXACT = frozenset({"PATH", "HOME", "SHELL"})
_SHELL_ENV_DENIED_PREFIXES = ("D3BS_", "LD_", "DYLD_")
_SHELL_ENV_MAX_VALUE_BYTES = 4096
_SHELL_STDERR_TAIL_CHARS = 2000


def _validate_shell_cwd(cwd: Any) -> str:
    """Normalize `cwd` (a path relative to the workspace root) and reject
    anything that would resolve outside it. Returns "" for the workspace
    root itself, else a normalized relative path with no leading "/"."""
    if not isinstance(cwd, str):
        raise ActionError("shell.run: cwd must be a string")
    if cwd.startswith("/") or cwd.startswith("~"):
        raise ActionError("shell.run: cwd must be relative to the workspace")
    normalized = posixpath.normpath(cwd)
    if normalized == ".":
        return ""
    if normalized == ".." or normalized.startswith("../") or normalized.startswith("/"):
        raise ActionError(f"shell.run: cwd {cwd!r} escapes the workspace")
    return normalized


def _validate_shell_env(env: Any) -> dict[str, str]:
    if env is None:
        return {}
    if not isinstance(env, dict):
        raise ActionError("shell.run: env must be a dict")
    out: dict[str, str] = {}
    for k, v in env.items():
        if not isinstance(k, str) or not _SHELL_ENV_NAME_RE.match(k):
            raise ActionError(f"shell.run: invalid env var name {k!r}")
        if k in _SHELL_ENV_DENIED_EXACT or any(
            k.startswith(p) for p in _SHELL_ENV_DENIED_PREFIXES
        ):
            raise ActionError(f"shell.run: env var {k!r} is not allowed")
        if not isinstance(v, str):
            raise ActionError(f"shell.run: env var {k!r} value must be a string")
        if len(v.encode("utf-8")) > _SHELL_ENV_MAX_VALUE_BYTES:
            raise ActionError(
                f"shell.run: env var {k!r} value exceeds {_SHELL_ENV_MAX_VALUE_BYTES} bytes"
            )
        out[k] = v
    return out


def _truncate_text(text: str, max_bytes: int) -> tuple[str, bool]:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text, False
    return encoded[:max_bytes].decode("utf-8", errors="ignore"), True


async def shell_run(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Run `argv` (never a shell string, never `shell: true`) inside the
    live workspace sandbox — the same boundary `git.*` already runs
    inside, just with an operator-owned tool this action doesn't have to
    understand git itself. `argv` is `shlex.join`-quoted into the single
    command string `Sandbox.exec()` takes (it always executes via the
    container's own `sh -c`) — the same defence `git_commit_all` already
    applies per-token, generalized: every argv element is individually
    shell-quoted, so none of it is ever word-split, glob-expanded, or
    otherwise reinterpreted by that `sh -c` layer.
    """
    argv = args.get("argv")
    if not isinstance(argv, list) or not argv or not all(isinstance(a, str) for a in argv):
        raise ActionError("shell.run: argv must be a non-empty list of strings")

    sandbox = ctx.require_workspace()

    cwd_norm = ""
    if "cwd" in args and args["cwd"] is not None:
        cwd_norm = _validate_shell_cwd(args["cwd"])
    env = _validate_shell_env(args.get("env"))

    sandbox_timeout_cap = ctx.config.sandbox.exec_timeout_seconds
    timeout_seconds = _capped_number(
        args, "timeout_seconds", sandbox_timeout_cap, sandbox_timeout_cap,
        action_name="shell.run",
    )
    sandbox_output_cap = ctx.config.sandbox.max_output_bytes
    max_output_bytes = int(
        _capped_number(
            args, "max_output_bytes", sandbox_output_cap, sandbox_output_cap,
            action_name="shell.run",
        )
    )
    fail_on_nonzero = bool(args.get("fail_on_nonzero", True))

    quoted_argv = shlex.join(argv)
    if cwd_norm:
        target = posixpath.join(sandbox.workspace_path(), cwd_norm)
        command = f"cd {shlex.quote(target)} && {quoted_argv}"
    else:
        command = quoted_argv

    started = time.monotonic()
    result = await sandbox.exec(command, timeout=timeout_seconds, env=env)
    duration_ms = int((time.monotonic() - started) * 1000)

    stdout, stdout_trunc = _truncate_text(result.stdout, max_output_bytes)
    stderr, stderr_trunc = _truncate_text(result.stderr, max_output_bytes)
    truncated = stdout_trunc or stderr_trunc

    if result.exit_code != 0 and fail_on_nonzero:
        tail, _ = _truncate_text(stderr, _SHELL_STDERR_TAIL_CHARS)
        raise ActionError(
            f"shell.run: exit {result.exit_code}" + (f": {tail}" if tail.strip() else "")
        )

    return {
        "exit_code": result.exit_code,
        "stdout": stdout,
        "stderr": stderr,
        "truncated": truncated,
        "duration_ms": duration_ms,
    }


# ---------------------------------------------------------------------------
#  mcp.*  (operator-configured MCP servers — PR 5.3, plan §3 item 7)
# ---------------------------------------------------------------------------

_MCP_ERROR_TEXT_TAIL_CHARS = 512


def _mcp_content_to_dicts(
    content: list[Any], max_output_bytes: int
) -> tuple[list[dict[str, Any]], bool]:
    """Shape an MCP `CallToolResult.content` list into JSON-serializable
    dicts, capped in total encoded size at `max_output_bytes` — mirrors
    `http.fetch`'s byte cap, applied here per-item since MCP content is a
    list of blocks rather than one body stream."""
    out: list[dict[str, Any]] = []
    total = 0
    truncated = False
    for item in content:
        d = item.model_dump(mode="json", exclude_none=True)
        encoded_len = len(json.dumps(d).encode("utf-8"))
        remaining = max_output_bytes - total
        if remaining <= 0:
            truncated = True
            break
        if encoded_len > remaining:
            truncated = True
            text = d.get("text")
            if isinstance(text, str):
                d["text"], _ = _truncate_text(text, remaining)
                out.append(d)
            break
        out.append(d)
        total += encoded_len
    return out, truncated


def _find_action_error(exc: BaseException) -> ActionError | None:
    """Recursively search an (anyio task group) `BaseExceptionGroup` for a
    wrapped `ActionError` — see the comment where this is used in
    `mcp_call` for why one shows up wrapped at all."""
    if isinstance(exc, ActionError):
        return exc
    if isinstance(exc, BaseExceptionGroup):
        for sub in exc.exceptions:
            found = _find_action_error(sub)
            if found is not None:
                return found
    return None


async def mcp_call(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    """Call one tool on an operator-configured MCP server
    (`DevflowConfig.mcp_servers` — see `core/config.py::MCPServerConfig`).
    A workflow document names a server; it can never define one. NEVER_RERUN:
    the tool's side effects are opaque to d3bs by design — there is no
    generic dedup key an arbitrary MCP tool call could be checked against.
    """
    # The mcp SDK's streamable-http transport is built on its own vendored
    # `httpx2` (a separate, already-pinned dependency of `mcp` — see
    # `uv.lock`), not the project's regular `httpx` (used by http.fetch/
    # http.request above and everywhere else): `streamable_http_client`'s
    # `http_client` parameter is typed `httpx2.AsyncClient | None` and
    # rejects a plain `httpx.AsyncClient`.
    import httpx2
    from mcp import ClientSession
    from mcp.client.stdio import StdioServerParameters, stdio_client
    from mcp.client.streamable_http import streamable_http_client

    server_name = args.get("server")
    if not server_name or not isinstance(server_name, str):
        raise ActionError("mcp.call: server is required")
    tool_name = args.get("tool")
    if not tool_name or not isinstance(tool_name, str):
        raise ActionError("mcp.call: tool is required")
    arguments = args.get("arguments")
    if arguments is None:
        arguments = {}
    if not isinstance(arguments, dict):
        raise ActionError("mcp.call: arguments must be a dict")

    server = ctx.config.mcp_servers.get(server_name)
    if server is None:
        raise ActionError(
            f"mcp.call: unknown server {server_name!r} "
            f"(configured: {sorted(ctx.config.mcp_servers) or 'none'})"
        )

    requested_timeout = args.get("timeout_seconds")
    if requested_timeout is None:
        call_timeout = server.timeout_seconds
    else:
        if isinstance(requested_timeout, bool) or not isinstance(
            requested_timeout, int | float
        ):
            raise ActionError("mcp.call: timeout_seconds must be a number")
        if requested_timeout <= 0:
            raise ActionError("mcp.call: timeout_seconds must be positive")
        # Action args may only lower the server's own cap, never raise it.
        call_timeout = min(float(requested_timeout), server.timeout_seconds)

    async def _call_tool(session: Any) -> Any:
        await session.initialize()
        listed = await session.list_tools()
        names = [t.name for t in listed.tools]
        if tool_name not in names:
            raise ActionError(
                f"mcp.call: unknown tool {tool_name!r} on server "
                f"{server_name!r} (available: {sorted(names) or 'none'})"
            )
        return await session.call_tool(tool_name, arguments)

    async def _run_stdio() -> Any:
        assert server.command is not None  # enforced by MCPServerConfig
        params = StdioServerParameters(
            command=server.command, args=list(server.args), env=dict(server.env)
        )
        async with (
            stdio_client(params) as (read_stream, write_stream),
            ClientSession(read_stream, write_stream) as session,
        ):
            return await _call_tool(session)

    async def _run_streamable_http() -> Any:
        assert server.url is not None  # enforced by MCPServerConfig
        # `streamable_http_client` only closes an `http_client` it created
        # itself (`client_provided` in its source) — since we pass our own
        # (to carry `headers`), we must own its lifecycle: open it here,
        # inside the same `async with` that wraps the whole call, so it is
        # always closed even on a mid-call failure.
        async with (
            httpx2.AsyncClient(headers=dict(server.headers)) as http_client,
            streamable_http_client(server.url, http_client=http_client) as (
                read_stream,
                write_stream,
            ),
            ClientSession(read_stream, write_stream) as session,
        ):
            return await _call_tool(session)

    if server.transport == "stdio":
        runner = _run_stdio
    else:
        assert server.url is not None  # enforced by MCPServerConfig
        try:
            validate_outbound_url(
                server.url,
                purpose=f"mcp_servers.{server_name}.url",
                trusted_operator_config=True,
            )
        except OutboundURLError as e:
            raise ActionError(str(e)) from e
        runner = _run_streamable_http

    started = time.monotonic()
    try:
        result = await asyncio.wait_for(runner(), timeout=call_timeout)
    except TimeoutError as e:
        raise ActionError(
            f"mcp.call: {server_name}/{tool_name} timed out after {call_timeout}s"
        ) from e
    except ActionError:
        raise
    except BaseExceptionGroup as eg:
        # `stdio_client`/`streamable_http_client` run the session inside
        # their own anyio task group: an `ActionError` `_call_tool` raises
        # (e.g. the unknown-tool check) propagates OUT of that task
        # group's `async with` and gets wrapped in a `BaseExceptionGroup`
        # by the group's own `__aexit__` — even though it was never a
        # spawned child task's exception. Unwrap to find it (recursively —
        # groups can nest) rather than surface the opaque group text.
        found = _find_action_error(eg)
        if found is not None:
            raise found from eg
        raise ActionError(
            f"mcp.call: server {server_name!r} error: {eg}"
        ) from eg
    except Exception as e:
        raise ActionError(
            f"mcp.call: server {server_name!r} error: {type(e).__name__}: {e}"
        ) from e
    elapsed_ms = int((time.monotonic() - started) * 1000)

    content, truncated = _mcp_content_to_dicts(result.content, server.max_output_bytes)
    is_error = bool(result.is_error)
    output = {
        "content": content,
        "structured": result.structured_content,
        "is_error": is_error,
        "truncated": truncated,
        "elapsed_ms": elapsed_ms,
    }
    if is_error:
        text_parts = [c.get("text", "") for c in content if isinstance(c.get("text"), str)]
        tail = " ".join(text_parts)[:_MCP_ERROR_TEXT_TAIL_CHARS]
        suffix = f": {tail}" if tail else ""
        raise ActionError(f"mcp.call: {server_name}/{tool_name} returned an error{suffix}")
    return output


# ---------------------------------------------------------------------------
#  Registration
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
#  Context store (RAG v0) — hosted-only; backed by ctx.provider("retrieval")
# ---------------------------------------------------------------------------

_MAX_CONTEXT_BYTES = 262_144


def _require_retrieval(ctx: ActionContext) -> Any:
    if "retrieval" not in ctx.providers:
        raise ActionError(
            "context actions need the hosted context store (d3bs serve + "
            "worker); not available in self-hosted web mode in v0"
        )
    return ctx.providers["retrieval"]


async def context_add(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    retrieval = _require_retrieval(ctx)
    doc_id = args.get("doc_id")
    title = args.get("title")
    body = args.get("body")
    if not doc_id or not isinstance(doc_id, str):
        raise ActionError("context.add: doc_id is required")
    if not title or not isinstance(title, str):
        raise ActionError("context.add: title is required")
    if not body or not isinstance(body, str):
        raise ActionError("context.add: body is required")
    if len(body.encode()) > _MAX_CONTEXT_BYTES:
        raise ActionError(
            f"context.add: body exceeds {_MAX_CONTEXT_BYTES} bytes"
        )
    result = await retrieval.add(doc_id, title, body)
    return {
        "doc_id": doc_id,
        "created": bool(result["created"]),
        "embedded": bool(result.get("embedded", False)),
    }


async def context_search(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
    retrieval = _require_retrieval(ctx)
    query = args.get("query")
    if not query or not isinstance(query, str):
        raise ActionError("context.search: query is required")
    limit = args.get("limit", 5)
    if not isinstance(limit, int) or not (1 <= limit <= 20):
        raise ActionError("context.search: limit must be an integer 1..20")
    out = await retrieval.search(query, limit=limit)
    results = out["results"]
    return {"results": results, "count": len(results), "mode": out["mode"]}


def register_builtin_actions(registry: ActionRegistry) -> None:
    """M13 / decision #8: every action below is classified with a
    one-line reason. See `Idempotency` in `.actions` for what each class
    means to the engine's retry and crash-resume logic. Where the class
    is `REPLAY_SAFE`, the comment names the external key that makes a
    replayed invocation notice the side effect already happened."""
    reg = registry.register
    reg("workspace.setup", workspace_setup, idempotency=Idempotency.REPLAY_SAFE,
        description="sandbox start + warm/cold clone + git identity")
    # REPLAY_SAFE: key = the workspace never survives a crash, so a
    # resumed run always starts from a fresh sandbox/clone — nothing
    # stale to duplicate. NOT retry-safe within one live execution
    # though: a retry after `sandbox.start()` succeeded but a later step
    # timed out would leak a second live container (the caller has no
    # way to find/destroy the first one — see H14).
    reg("workspace.teardown", workspace_teardown, idempotency=Idempotency.RETRY_SAFE,
        description="destroy the live workspace sandbox")
    # RETRY_SAFE: `Sandbox.destroy()` nulls out its own container handle
    # after stopping it, and this wrapper pops the handle from run state
    # before calling it — a second call (same execution or after a
    # crash, when the handle is gone entirely) finds nothing to destroy
    # and returns `{"destroyed": False}`. No side effect to duplicate.
    reg("git.create_branch", git_create_branch, idempotency=Idempotency.REPLAY_SAFE,
        description="git checkout -b in the workspace")
    # REPLAY_SAFE: key = the workspace itself (see workspace.setup) — a
    # crash-resumed run replays this against a brand new clone where the
    # branch doesn't exist yet, so re-running is clean. Within a single
    # live execution, retrying `checkout -b` against the SAME workspace
    # after the branch was already created fails loudly (`fatal: a
    # branch named ... already exists`) — a routable failure, not a
    # blind retry.
    reg("git.commit_all", git_commit_all, idempotency=Idempotency.REPLAY_SAFE,
        description="git add -A + commit with D3bs-Run-Id trailer")
    # REPLAY_SAFE: key = the `D3bs-Run-Id: <run_id>` trailer this action
    # itself stamps on the commit it makes — a re-run checks `git log -1`
    # for that trailer first and returns `already_committed: True`
    # instead of re-committing (already implemented above, pre-dating
    # this classification pass).
    reg("jira.fetch_ticket", jira_fetch_ticket, idempotency=Idempotency.RETRY_SAFE,
        description="fetch a ticket as JSON")
    # RETRY_SAFE: a read.
    reg("jira.post_comment", jira_post_comment, idempotency=Idempotency.NEVER_RERUN,
        description="post a ticket comment")
    # NEVER_RERUN: posts a new comment with no dedup key of any kind —
    # a re-run duplicates the comment.
    reg("jira.link_mr", jira_link_mr, idempotency=Idempotency.NEVER_RERUN,
        description="post the opened-MR link-back comment on the ticket")
    # NEVER_RERUN: same shape as jira.post_comment — no dedup key.
    reg("gitlab.push_branch", gitlab_push_branch, idempotency=Idempotency.REPLAY_SAFE,
        description="host-side git push (PAT never enters the sandbox)")
    # REPLAY_SAFE: key = the remote branch ref itself — git's own push
    # protocol is idempotent for a non-force push of the same content
    # (pushing an already-up-to-date branch is a documented no-op, not
    # an error). Not RETRY_SAFE: if the branch has since diverged (a
    # concurrent push, or a retry after amending locally), a non-force
    # push correctly rejects rather than silently overwriting — so a
    # blind in-execution retry could paper over a real conflict.
    reg("gitlab.create_mr", gitlab_create_mr, idempotency=Idempotency.REPLAY_SAFE,
        description="open a merge request (forces the d3bs label); looks up "
        "an existing open MR for the source branch first")
    # REPLAY_SAFE: key = `find_mr_by_source_branch` (GitLab allows at
    # most one open MR per source branch per target project), called
    # before every POST — including on a crash-resumed re-run. Not
    # RETRY_SAFE: the lookup-then-create pair is not atomic, so retrying
    # blindly within one execution could still race a second POST ahead
    # of the next lookup.
    reg("gitlab.post_mr_comment", gitlab_post_mr_comment, idempotency=Idempotency.NEVER_RERUN,
        description="post an MR note (no-op on empty body)")
    # NEVER_RERUN: posts a new note with no dedup key.
    reg("repo.check_mr", repo_check_mr, idempotency=Idempotency.RETRY_SAFE,
        description="aggregate MR/PR + CI state, provider-routed by host")
    # RETRY_SAFE: a read.
    reg("repo.post_mr_comment", repo_post_mr_comment, idempotency=Idempotency.NEVER_RERUN,
        description="post an MR/PR comment, provider-routed by host")
    # NEVER_RERUN: same shape as gitlab.post_mr_comment — no dedup key.
    reg("escalate.post_needs_human", escalate_post_needs_human, idempotency=Idempotency.NEVER_RERUN,
        description="best-effort needs-human comment (never fails the run)")
    # NEVER_RERUN: posts human-facing comments (Jira + MR) with no dedup
    # key; it swallows its OWN provider errors (`ctx.log.warning`, by
    # design — a broken notification must not fail the run) but that is
    # a different failure mode from the engine re-invoking it wholesale
    # after a crash, which would duplicate every comment it already
    # posted. Reclassified from the pre-M13 `idempotent=True` — that
    # value only ever governed crash-resume-escalate-or-not, and marking
    # a fire-and-forget comment poster idempotent was wrong under that
    # rule too; this pass is the first place the distinction matters.
    reg("context.add", context_add, idempotency=Idempotency.NEVER_RERUN,
        description="upsert a context document (hosted context store)")
    # NEVER_RERUN: despite the name, this is an upsert keyed by
    # `doc_id` at the store layer — but the store's own upsert semantics
    # are not something this action layer verifies, and model-authored
    # RAG documents persist across runs with no provenance trail (L9).
    # Treating a doc_id collision as "the same content" would be an
    # unverified assumption; NEVER_RERUN is the strictly safer choice
    # until the store contract is nailed down. Reclassified from
    # `idempotent=True` for the same reason as escalate.post_needs_human.
    reg("context.search", context_search, idempotency=Idempotency.RETRY_SAFE,
        description="full-text search the tenant's context store")
    # RETRY_SAFE: a read.
    reg("http.fetch", http_fetch, idempotency=Idempotency.RETRY_SAFE,
        description="http.fetch: GET/HEAD a URL (RETRY_SAFE); per-hop egress "
        "policy, response capped and header-scrubbed")
    # RETRY_SAFE: GET/HEAD carry no side effects by HTTP's own contract —
    # safe to retry within a live execution and to replay after an
    # unknown-state crash. (This is a trust statement about the HTTP verb,
    # not about the target: a misbehaving server that mutates state on a
    # GET is the target's bug, not something this classification can see.)
    reg("http.request", http_request, idempotency=Idempotency.NEVER_RERUN,
        description="http.request: any method (GET/HEAD/POST/PUT/PATCH/DELETE), "
        "NEVER_RERUN; per-hop egress policy, response capped and header-scrubbed")
    # NEVER_RERUN: unlike gitlab.create_mr / gitlab.push_branch (which have
    # a provider-specific idempotency key this action layer looks up
    # first), an arbitrary POST/PUT/PATCH/DELETE against a workflow-
    # author-chosen URL has no such key available generically. A retry —
    # in-execution or crash-resumed — could duplicate an arbitrary side
    # effect on a third-party API; treat every call as unrepeatable.
    reg("shell.run", shell_run, idempotency=Idempotency.REPLAY_SAFE,
        description="shell.run: run argv (no shell, no shell:true) inside the "
        "live workspace sandbox")
    # REPLAY_SAFE: same argument as workspace.setup / git.create_branch —
    # key = the workspace itself, which never survives park or crash, so a
    # crash-resumed run always replays against a fresh sandbox with
    # nothing stale to duplicate. NOT retry-safe within one live
    # execution: retrying against the SAME workspace after the command
    # already ran once can repeat whatever side effect the command itself
    # performed (write a file twice, `git commit` twice, …) — the
    # workflow author, not this action, decides whether their command is
    # safe to run twice.
    reg("mcp.call", mcp_call, idempotency=Idempotency.NEVER_RERUN,
        description="mcp.call: call a tool on an operator-configured MCP server "
        "(NEVER_RERUN — tool side effects are opaque to d3bs)")
    # NEVER_RERUN: an MCP tool can wrap literally anything, so its side
    # effects are opaque to d3bs by design — no generic dedup key exists.
    # A re-run (in-execution retry or crash-resume) could repeat an
    # arbitrary, possibly irreversible action on the far side.
