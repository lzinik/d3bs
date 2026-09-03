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

import re
import shlex
from typing import Any

from ..outbound_text import sanitize_provider_text
from ..providers import RepoRef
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
