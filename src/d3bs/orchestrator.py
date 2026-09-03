"""Top-level orchestrator: ticket id → open MR.

This is the function the CLI and the daemon both call. It:

  1. Loads the built-in `solve_ticket` pipeline (plus any user YAML overlay).
  2. Instantiates `JiraClient` + `GitLabClient` from config.
  3. Fetches the ticket.
  4. Starts a `DockerSandbox` and clones the repo into it.
  5. Builds per-stage agents with overlay support.
  6. Runs the pipeline via `DefaultStageRunner` + `make_runner_dispatcher`.
  7. On success, performs the terminal deterministic actions: commit+push
     the branch, create the MR on GitLab, post the MR link back to Jira.
  8. On escalation, posts a "needs human" comment on Jira and stops.

Everything that touches the network (post_comment, create_mr, push) is in
this file — the LLM agents never call networked tools. This is the
"no-chat, structured action" principle made concrete.
"""

from __future__ import annotations

import logging
import shlex
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .core.agent_loader import AgentSpec, load_agent
from .core.cache.clone_cache import (
    copy_into as _copy_cache_into,
)
from .core.cache.clone_cache import (
    ensure_warm_clone as _ensure_warm_clone,
)
from .core.cache.context_cache import (
    is_context_fresh,
    load_context,
    store_context,
)
from .core.cache.profile_cache import (
    ProjectProfile,
)
from .core.cache.profile_cache import (
    load_or_detect as _load_or_detect_profile,
)
from .core.config import ConfigError, DevflowConfig
from .core.log import log_event
from .core.outbound_text import sanitize_provider_text
from .core.pipeline import (
    PipelineResult,
    PipelineSpec,
    load_pipeline,
    make_runner_dispatcher,
    run_pipeline,
)
from .core.providers import MR, RepoRef, ReviewComment, Ticket
from .core.providers.gitlab import GitLabClient
from .core.providers.jira import JiraClient
from .core.runners.diff_capture import make_diff_capture_runner
from .core.runners.validator import make_validator_runner
from .core.sandbox.docker import DockerSandbox
from .core.stage_runner import DefaultStageRunner

_log = logging.getLogger(__name__)


class _PrefixAdapter(logging.LoggerAdapter):
    """Logger that prefixes every message with a short correlation id.

    Needed for daemon mode, where many pipelines run concurrently in one
    asyncio loop and their log lines interleave. We inject
    ``[<ticket_id>]`` (or ``[MR#<mr_id>]``) in front of every record so a
    grep over a shared log file can still follow a single pipeline's
    lifecycle.

    Implementation note: we insert the prefix into ``msg`` itself rather
    than relying on the logging Formatter to pick up an ``extra`` field.
    This keeps the adapter format-agnostic — any handler (stderr,
    ``RotatingFileHandler``, structlog bridge, …) picks the prefix up
    without configuration.
    """

    def process(self, msg, kwargs):  # noqa: ANN001 — matches LoggerAdapter signature
        prefix = self.extra.get("prefix") if self.extra else None
        return (f"[{prefix}] {msg}" if prefix else msg, kwargs)


def _ticket_log(ticket_id: str) -> _PrefixAdapter:
    """Return a LoggerAdapter that tags every message with ``[<ticket_id>]``."""
    return _PrefixAdapter(_log, {"prefix": ticket_id})


def _mr_log(mr_id: str) -> _PrefixAdapter:
    """Return a LoggerAdapter that tags every message with ``[MR#<mr_id>]``."""
    return _PrefixAdapter(_log, {"prefix": f"MR#{mr_id}"})


# ----------------------------------------------------------------------------
#  Results
# ----------------------------------------------------------------------------


@dataclass
class SolveResult:
    ticket_id: str
    status: str  # "merged-ready" | "escalated" | "failed"
    mr: MR | None = None
    pipeline_result: PipelineResult | None = None
    error: str | None = None


# ----------------------------------------------------------------------------
#  Orchestrator
# ----------------------------------------------------------------------------


async def solve_ticket(
    ticket_id: str,
    *,
    repo: RepoRef,
    config: DevflowConfig,
    jira: JiraClient | None = None,
    gitlab: GitLabClient | None = None,
    overrides_dir: Path | None = None,
    sandbox_image: str | None = None,
    commit_author_name: str = "d3bs-bot",
    commit_author_email: str = "d3bs-bot@example.com",
    skip_tests: bool = False,
    use_cache: bool = True,
    refresh_cache: bool = False,
) -> SolveResult:
    """Run the solve_ticket pipeline end-to-end.

    Parameters
    ----------
    ticket_id:
        Provider-native ticket id (e.g. `PROJ-123`).
    repo:
        Target repo (`RepoRef`). The implementer edits a clone of this.
    config:
        Loaded `DevflowConfig` (from `config_from_env()` or `load_config()`).
    jira, gitlab:
        Pre-built clients. If omitted, constructed from `config.providers`.
    overrides_dir:
        Optional directory containing `agents/*.yaml` and/or
        `pipelines/*.yaml` overlays. None = pure built-ins.
    sandbox_image:
        Override the sandbox image. Defaults to `config.sandbox.image`.
    skip_tests:
        When True, the validator stage is skipped and the implementer is
        told not to call `run_tests`. The resulting MR is always a draft
        and is labelled `needs-human`. Use when the sandbox image doesn't
        include the project's test runtime (e.g. Python sandbox on a
        Node/PHP repo) and you still want a partial MR for review.
    use_cache:
        When True (default), use the Tier-1 warm-clone cache: maintain a
        persistent clone per repo at
        ``<cache_root>/clones/<host>/<ns>/<name>/`` and ``cp -a`` it into
        the sandbox instead of a cold ``git clone`` every time. Saves
        ~2.5 min per run on a 60k-file monorepo. Set False to bypass
        entirely (equivalent to the planned ``--no-cache`` CLI flag).
        Cache failures degrade gracefully — a bypass never fails a run.
    refresh_cache:
        When True, honour the cache but force a fetch-and-reset even if
        the cache already holds the same refs (equivalent to the planned
        ``--refresh-cache`` flag). Useful after a manual
        ``rm -rf ~/.cache/d3bs`` or a CI step that wants a known-
        clean starting state without discarding the cache entirely.
    """
    jira_cfg = config.providers.get("jira")
    gitlab_cfg = config.providers.get("gitlab")

    # S1 fix: validate repo.host matches the configured GitLab host BEFORE
    # instantiating clients or sending any request. A caller passing
    # `RepoRef(host="evil.com", ...)` would otherwise see our token leaked
    # to `evil.com` via `git clone`'s Basic-auth-in-URL form.
    if gitlab_cfg is None:
        raise ConfigError("No GitLab provider configured.")
    expected_host = _host_of(gitlab_cfg.url)
    if _normalize_host(repo.host) != expected_host:
        raise ConfigError(
            f"repo.host {repo.host!r} does not match configured GitLab host "
            f"{expected_host!r}. Refusing to send credentials to an untrusted host."
        )

    # Correlation-id log adapter. Every subsequent log line inside
    # `solve_ticket` uses this so daemon-mode interleaved output remains
    # greppable by ticket id. Direct `_log.<level>` calls elsewhere
    # (helpers that embed `ticket.id` in the message themselves) are left
    # alone — they're already identifiable.
    log = _ticket_log(ticket_id)
    _solve_t0 = time.monotonic()
    log_event(
        _log, logging.INFO, "solve.start",
        ticket_id=ticket_id,
        repo=repo.full_path,
    )

    # Track which clients we own so we only aclose() ours (T5 fix).
    owned_jira = False
    owned_gitlab = False
    if jira is None:
        if jira_cfg is None:
            raise ConfigError("No Jira provider configured.")
        jira = JiraClient(jira_cfg)
        owned_jira = True
    if gitlab is None:
        gitlab = GitLabClient(gitlab_cfg)
        owned_gitlab = True

    log.info("Fetching ticket")
    ticket = await jira.fetch(ticket_id)

    # Note: we used to compute a deterministic branch name via
    # `gitlab.branch_name(ticket)` here and pass it down. As of the
    # mr_author-owned-branch refactor, the branch name is produced by the
    # mr_author agent (validated against MRMetadataArgs to start with
    # `d3bs/` and follow the session-reconciliation convention). The
    # deterministic helper `gitlab.branch_name(ticket)` is still available
    # for fallback paths (e.g. a future `--branch-name` override) but
    # `solve_ticket` itself no longer needs it.
    log.info(
        "Branch name will be proposed by mr_author; starting from %s",
        repo.default_branch,
    )

    # Load the pipeline spec with overlay support.
    pipe_overlay = _overlay_path(overrides_dir, "pipelines", "solve_ticket.yaml")
    pipeline_spec = load_pipeline("solve_ticket", override_yaml=pipe_overlay)

    # ----- Sandbox lifecycle ------------------------------------------------

    sandbox = DockerSandbox(
        image=sandbox_image or config.sandbox.image,
        image_digest=config.sandbox.image_digest,
        run_root=config.sandbox.run_root,
        memory_limit=config.sandbox.memory_limit,
        cpu_limit=config.sandbox.cpu_limit,
        pids_limit=config.sandbox.pids_limit,
        network_mode=config.sandbox.network_mode,
    )
    try:
        log.info("Starting sandbox")
        await sandbox.start()

        # Clone the repo INTO the sandbox at the repo's default branch.
        #
        # `branch=repo.default_branch` (typically "main") is passed
        # explicitly so the sandbox always starts from a known, up-to-
        # date main — never from whatever HEAD the GitLab server
        # happens to point at. This gives us:
        #   (a) deterministic starting state for the implementer (no
        #       surprise "why is my branch diverged from main?" failures);
        #   (b) the branch the orchestrator later creates via mr_author's
        #       `branch_name` is always a proper new branch off main,
        #       matching the user's "always create a separated branch
        #       from the main one" constraint.
        #
        # Two dispatch paths below:
        #   - Warm-clone cache (Tier 1, default): uses a persistent
        #     clone under the cache root and `cp -a`s it into the
        #     sandbox. Saves the cold-clone cost on every subsequent
        #     run. On any cache failure we fall back to the cold-clone
        #     path — a broken cache must never fail a solve.
        #   - Cold clone: the original path, used when `use_cache=False`
        #     or when the cache layer couldn't give us a usable tree.
        sandbox_workspace = Path(sandbox.workspace_path())
        cold_clone = True
        if use_cache:
            try:
                cached_path, cache_status = await _ensure_warm_clone(
                    repo,
                    gitlab,
                    cache_root_override=config.sandbox.cache_root,
                    refresh=refresh_cache,
                )
                if cache_status != "bypass":
                    log_event(
                        _log, logging.INFO, "solve.cache",
                        tier="clone", status=cache_status,
                        ticket_id=ticket_id, repo=repo.full_path,
                    )
                    await _copy_cache_into(cached_path, sandbox_workspace)
                    cold_clone = False
                else:
                    log_event(
                        _log, logging.WARNING, "solve.cache",
                        tier="clone", status="bypass",
                        ticket_id=ticket_id, repo=repo.full_path,
                    )
            except Exception as e:  # noqa: BLE001 — never fail solve on cache
                log_event(
                    _log, logging.WARNING, "solve.cache",
                    tier="clone", status="error", error=str(e),
                    ticket_id=ticket_id, repo=repo.full_path,
                )
        if cold_clone:
            log.info(
                "Cloning %s at branch %s into sandbox",
                repo.full_path,
                repo.default_branch,
            )
            await gitlab.clone(
                repo,
                dest=sandbox_workspace,
                branch=repo.default_branch,
            )

        # Configure git identity inside the sandbox so commits are well-formed.
        await sandbox.exec(
            f"git config user.email {shlex.quote(commit_author_email)} && "
            f"git config user.name {shlex.quote(commit_author_name)}"
        )
        # NOTE: we deliberately do NOT run `git checkout -b <branch>` here.
        # The branch name is now produced by the mr_author agent (see
        # MRMetadataArgs.branch_name in core/tools/__init__.py). The
        # implementer works directly on the checked-out default branch
        # with an uncommitted working tree; `_finalize_mr` below creates
        # the real branch, commits, and pushes it at the very end.

        # ----- Project profile (Tier-2 cache) -----------------------------
        #
        # Detect tech-stack facts ONCE per solve (languages, test/lint
        # commands, top-level layout) and thread them through the pipeline.
        # The detection runs on the HOST against the 1:1-mapped workspace
        # path — no sandbox I/O needed — so it's fast (~50ms fresh, ~1ms
        # on a cache hit). The profile is written to
        # <cache_root>/profiles/<host>/<namespace>/<name>.json and
        # invalidated content-addressedly on manifest-sha change. See
        # core/cache/profile_cache.py for the full rationale.
        #
        # When the profile is available, two downstream optimisations fire:
        #   1. The validator's non-LLM runner and the implementer's
        #      `run_tests` tool are seeded with `profile.test_command` so
        #      they skip their own `ls`-based detection inside the sandbox
        #      (~5 round-trips saved per run).
        #   2. The context_gatherer prompt includes a pre-known-facts
        #      block in its Pass 0, collapsing a grep+read orientation
        #      phase into a one-line verification.
        #
        # If detection raises (bad filesystem, permission, corrupt cache
        # that even the re-detect path couldn't recover), we log and fall
        # back to the pre-cache behaviour rather than failing the run.
        try:
            # Distinct variable from the clone-cache `cache_status` above:
            # the profile cache uses its own Literal enum (hit/miss/stale/...).
            profile, profile_cache_status = await _load_or_detect_profile(
                repo,
                Path(sandbox.workspace_path()),
                cache_root_override=config.sandbox.cache_root,
            )
            log.info(
                "profile cache: %s (test=%r, lint=%r, langs=%s)",
                profile_cache_status,
                profile.test_command,
                profile.lint_command or "(skipped)",
                ",".join(profile.languages) or "(none)",
            )
        except Exception as e:  # noqa: BLE001 — never fail a solve on cache issues
            log.warning(
                "Profile detection failed (%s); proceeding without a cached "
                "project profile.",
                e,
            )
            profile = None

        # ----- Build agents with overlay support --------------------------

        agents = _build_agents(
            ticket=ticket,
            workspace=sandbox.workspace_path(),
            overrides_dir=overrides_dir,
            pipeline_spec=pipeline_spec,
            skip_tests=skip_tests,
            project_profile=profile,
        )

        # ----- Runners + dispatcher --------------------------------------

        # H1: collect every provider token so the `scrub_secrets` PostToolUse
        # hook can redact them from tool output before the LLM sees it. A
        # token leaking through tool output would otherwise land in the next
        # turn's context and ship to Anthropic.
        # Walrus + truthy filter narrows from `str | None` to `str`.
        known_secrets: list[str] = [
            s
            for p in config.providers.values()
            if (s := p.auth.token or p.auth.password)
        ]
        # Seed the run_tests tool's detection cache from the profile so
        # the first `run_tests` call doesn't spend sandbox round-trips
        # re-detecting what we already know. The validator runner below
        # gets the same value via `default_test_command=...`.
        preferred_test_command = (profile.test_command if profile else "") or ""
        llm_runner = DefaultStageRunner(
            default_model=config.default_model,
            known_secrets=known_secrets,
            preferred_test_command=preferred_test_command,
        )
        # Non-LLM runners must be constructed fresh per pipeline run (they
        # can close over state like detection caches). The dispatcher routes
        # each stage's `runner:` string to the matching factory output.
        #
        # The validator factory accepts `default_*_command=` kwargs — when
        # the profile cache knows the tech stack, we pass it through so
        # the validator skips its own sandbox `ls`-based detection. Empty
        # string = fall back to live detection (equivalent to old
        # behaviour).
        dispatcher = make_runner_dispatcher(
            llm_runner,
            non_llm_runners={
                "builtin:validator": make_validator_runner(
                    default_test_command=preferred_test_command,
                    default_lint_command=(profile.lint_command if profile else ""),
                ),
                "builtin:diff_capture": make_diff_capture_runner(),
            },
        )

        # ----- Event envelope the pipeline sees --------------------------

        event: dict[str, Any] = {
            "ticket": ticket,
            "repo": repo,
            "workspace": sandbox.workspace_path(),
            # Referenced by validator.skip_if and by implementer/mr_author
            # inputs via `$event.skip_tests`. Always present (False by
            # default) so skip_if evaluation never hits StrictUndefined.
            "skip_tests": skip_tests,
        }

        # ----- Context cache (Tier 3) -----------------------------------------
        # If the context_gatherer output is cached and still fresh (ticket
        # unchanged, referenced files unchanged), inject it as a pre-computed
        # stage result so the pipeline skips the real context_gatherer LLM call.
        ticket_updated_at: str | None = getattr(ticket, "updated_at", None)
        if ticket_updated_at and hasattr(ticket_updated_at, "isoformat"):
            ticket_updated_at = ticket_updated_at.isoformat()
        context_cache_hit: dict | None = None
        if use_cache:
            try:
                cached_ctx = await load_context(
                    repo,
                    ticket_id,
                    cache_root_override=config.sandbox.cache_root,
                )
                if cached_ctx and is_context_fresh(
                    cached_ctx,
                    ticket_updated_at,
                    Path(sandbox.workspace_path()),
                ):
                    log_event(
                        _log, logging.INFO, "solve.cache",
                        tier="context", status="hit",
                        ticket_id=ticket_id, repo=repo.full_path,
                    )
                    context_cache_hit = cached_ctx.outputs
                else:
                    _ctx_status = "stale" if cached_ctx else "miss"
                    log_event(
                        _log, logging.INFO, "solve.cache",
                        tier="context", status=_ctx_status,
                        ticket_id=ticket_id, repo=repo.full_path,
                    )
            except Exception as e:  # noqa: BLE001
                log_event(
                    _log, logging.WARNING, "solve.cache",
                    tier="context", status="error", error=str(e),
                    ticket_id=ticket_id, repo=repo.full_path,
                )

        pipeline_result = await run_pipeline(
            pipeline_spec,
            event=event,
            agents=agents,
            runner=dispatcher,
            sandbox=sandbox,
            pre_computed_stages=(
                {"context_gatherer": context_cache_hit} if context_cache_hit else None
            ),
        )

        # ----- Store context_gatherer outputs to Tier-3 cache on success -----
        if use_cache and pipeline_result.status == "ok":
            ctx_stage = pipeline_result.stages.get("context_gatherer")
            if ctx_stage and ctx_stage.outputs:
                try:
                    await store_context(
                        repo,
                        ticket_id,
                        ctx_stage.outputs,
                        workspace=Path(sandbox.workspace_path()),
                        ticket_updated_at=ticket_updated_at,
                        cache_root_override=config.sandbox.cache_root,
                    )
                    log_event(
                        _log, logging.INFO, "solve.cache",
                        tier="context", status="stored",
                        ticket_id=ticket_id, repo=repo.full_path,
                    )
                except Exception as e:  # noqa: BLE001
                    log_event(
                        _log, logging.WARNING, "solve.cache",
                        tier="context", status="store_error", error=str(e),
                        ticket_id=ticket_id, repo=repo.full_path,
                    )

        # ----- Terminal side effects -------------------------------------

        if pipeline_result.status == "escalated":
            reason = pipeline_result.error or "pipeline escalated"
            await _post_needs_human(jira, ticket, reason)
            log_event(
                _log, logging.WARNING, "solve.complete",
                ticket_id=ticket_id, repo=repo.full_path,
                status="escalated", error=reason,
                duration_ms=int((time.monotonic() - _solve_t0) * 1000),
            )
            return SolveResult(
                ticket_id=ticket_id,
                status="escalated",
                pipeline_result=pipeline_result,
                error=reason,
            )

        if pipeline_result.status != "ok":
            err = pipeline_result.error or "unknown failure"
            await _post_needs_human(jira, ticket, err)
            log_event(
                _log, logging.ERROR, "solve.complete",
                ticket_id=ticket_id, repo=repo.full_path,
                status="failed", error=err,
                duration_ms=int((time.monotonic() - _solve_t0) * 1000),
            )
            return SolveResult(
                ticket_id=ticket_id,
                status="failed",
                pipeline_result=pipeline_result,
                error=err,
            )

        # `requires_human=true` path: ticket_reader (or context_gatherer)
        # flagged the whole ticket as inexecutable. Every subsequent stage
        # is skipped via `skip_if`, so pipeline.status is still "ok" but
        # mr_author never ran — there's nothing to publish. Route this
        # through the same needs-human channel an explicit escalation uses,
        # rather than letting `_finalize_mr` crash on missing outputs.
        mr_stage = pipeline_result.stages.get("mr_author")
        if mr_stage is None or mr_stage.status == "skipped":
            reader_out = pipeline_result.stages.get("ticket_reader")
            reason = (
                (reader_out.outputs.get("requires_human_reason") or "").strip()
                if reader_out and reader_out.outputs
                else ""
            ) or "upstream stage flagged requires_human=true"
            log.info("Ticket flagged requires_human=true; escalating without MR.")
            await _post_needs_human(jira, ticket, reason)
            log_event(
                _log, logging.WARNING, "solve.complete",
                ticket_id=ticket_id, repo=repo.full_path,
                status="escalated", error=reason,
                duration_ms=int((time.monotonic() - _solve_t0) * 1000),
            )
            return SolveResult(
                ticket_id=ticket_id,
                status="escalated",
                pipeline_result=pipeline_result,
                error=reason,
            )

        # Commit any uncommitted changes, push, create MR, link from Jira.
        # `_finalize_mr` reads branch_name + commit_message straight out of
        # the mr_author stage's outputs (guaranteed present — they're
        # required fields on MRMetadataArgs and the pipeline would have
        # escalated earlier otherwise).
        mr = await _finalize_mr(
            sandbox=sandbox,
            gitlab=gitlab,
            jira=jira,
            ticket=ticket,
            repo=repo,
            pipeline_result=pipeline_result,
        )
        log_event(
            _log, logging.INFO, "solve.complete",
            ticket_id=ticket_id, repo=repo.full_path,
            status="ok", mr_url=mr.url if mr else None,
            duration_ms=int((time.monotonic() - _solve_t0) * 1000),
        )
        return SolveResult(
            ticket_id=ticket_id,
            status="merged-ready",
            mr=mr,
            pipeline_result=pipeline_result,
        )

    finally:
        log.info("Destroying sandbox")
        await sandbox.destroy()
        # T5 fix: only close clients we created. Caller-supplied clients
        # are not ours to close — they may be reused across many pipelines.
        if owned_jira:
            await jira.aclose()
        if owned_gitlab:
            await gitlab.aclose()


# ----------------------------------------------------------------------------
#  Helpers
# ----------------------------------------------------------------------------


def _overlay_path(
    overrides_dir: Path | None, subdir: str, name: str
) -> Path | None:
    if overrides_dir is None:
        return None
    candidate = overrides_dir / subdir / name
    return candidate if candidate.is_file() else None


def _host_of(url: str) -> str:
    """Extract the bare hostname (no port, no scheme, lowercased) from a URL."""
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.hostname or "").lower()
    if not host:
        raise ConfigError(f"Could not determine hostname from URL: {url!r}")
    return host


def _normalize_host(raw: str) -> str:
    """Normalize a RepoRef host for comparison against a URL host."""
    # Accept forms like `gitlab.example.com`, `https://gitlab.example.com`,
    # or `gitlab.example.com:8443`.
    return _host_of(raw)


def _build_agents(
    *,
    ticket: Ticket,
    workspace: str,
    overrides_dir: Path | None,
    pipeline_spec: PipelineSpec,
    skip_tests: bool = False,
    project_profile: ProjectProfile | None = None,
) -> dict[str, AgentSpec]:
    """Instantiate the `AgentSpec` for every agent referenced by the pipeline.

    Parameters for each agent's template come from a shared dict; agents that
    don't reference a given key ignore it (StrictUndefined only fires on
    referenced-but-missing).

    `project_profile` (when not None) is exposed to prompt templates so
    e.g. `context_gatherer.md` can collapse its Pass-0 orientation into
    a one-line verification against known facts. Prompts must gate on
    `{% if project_profile|default(false) %}` so this remains optional.
    """
    shared = {
        "ticket": ticket,
        "workspace": workspace,
        # Later stages receive their upstream stage's outputs via the
        # pipeline's $stages ref at runtime. But the prompt template renders
        # at agent-construction time (before pipeline runs), so we feed
        # placeholders — the render just prints the structure. The runner
        # re-renders each stage with live inputs per run.
        "ticket_summary": {
            "summary": "",
            "acceptance_criteria": [],
            "entities": [],
        },
        "context": {
            "acceptance_criteria": [],
            "proposed_approach": "",
            "relevant_files": [],
            "in_scope": [],
            "out_of_scope": [],
            "enriched_description": "",
            "architectural_pattern": "",
        },
        "diff": "",
        "validation": {"passed": True, "skipped": False},
        # Forwarded to implementer + mr_author templates so their `{% if
        # skip_tests %}...` blocks resolve during initial render too.
        "skip_tests": skip_tests,
        # Tier-2 project profile (see core/cache/profile_cache.py). None
        # when detection failed or cache was bypassed — prompt templates
        # must tolerate that via `|default(false)`.
        #
        # We pass the .model_dump() rather than the Pydantic object so
        # Jinja2's sandbox doesn't trip on protected-attribute access
        # (e.g. `__pydantic_fields_set__`). The dump shape is the same
        # structure downstream code expects via `.get()`.
        "project_profile": (
            project_profile.model_dump(mode="json") if project_profile else None
        ),
    }

    agents: dict[str, AgentSpec] = {}
    for stage in pipeline_spec.stages:
        if stage.agent is None:
            continue
        if stage.agent in agents:
            continue  # already built
        overlay = _overlay_path(overrides_dir, "agents", f"{stage.agent}.yaml")
        agents[stage.agent] = load_agent(
            stage.agent, parameters=shared, override_yaml=overlay
        )
    return agents


async def _finalize_mr(
    *,
    sandbox: DockerSandbox,
    gitlab: GitLabClient,
    jira: JiraClient,
    ticket: Ticket,
    repo: RepoRef,
    pipeline_result: PipelineResult,
) -> MR:
    """Create the branch, commit mr_author's message, push, open the MR, link back.

    Flow (post-mr_author refactor):
      1. Read `branch_name` + `commit_message` from the mr_author stage.
         Both are regex-validated on MRMetadataArgs, so they are guaranteed
         to exist, follow the `d3bs/*` branch convention, and conform to
         Conventional Commits (≤72 chars). If mr_author succeeded they're
         present; if not, the pipeline escalated earlier and we never got
         here.
      2. Create the branch inside the sandbox from the current HEAD — which
         is the default branch the orchestrator cloned at the start. This
         guarantees "always branch off main".
      3. Commit uncommitted changes with the conventional subject, plus a
         `D3bs-Run-Id:` trailer (machine-readable provenance for daemon-
         mode branch reconciliation).
      4. Push the branch on the HOST (not in the sandbox). This keeps the
         PAT out of the container — an LLM can't read a token that never
         enters its process space (the H2 security invariant).
      5. Create the MR, post the optional follow-up comment, link back on
         the ticket.
    """
    # Fail fast if the mr_author stage didn't succeed — nothing to publish.
    mr_stage = pipeline_result.stages.get("mr_author")
    if mr_stage is None or mr_stage.status != "ok":
        raise RuntimeError("mr_author stage did not produce metadata")

    meta = mr_stage.outputs

    # ── Required fields (regex-validated on MRMetadataArgs) ────────────
    branch_name = meta.get("branch_name", "").strip()
    commit_message = meta.get("commit_message", "").strip()
    if not branch_name or not commit_message:
        # This should be unreachable — MRMetadataArgs declares both as
        # required with regex validators. But we defend explicitly so a
        # future schema regression produces a sharp, narrowly-scoped error
        # instead of `git commit -m ''` + a cryptic push failure.
        raise RuntimeError(
            "mr_author stage succeeded but branch_name or commit_message is "
            "missing from outputs — schema regression? Stage outputs keys: "
            f"{sorted(meta.keys())}"
        )

    # ── 1. Create the branch (from the currently checked-out default) ──
    #
    # We use `git checkout -b` which both creates and switches. If the
    # branch somehow already exists locally (re-run of the same ticket in
    # the same sandbox — shouldn't happen, sandbox is per-run) the command
    # fails with exit 128; we surface that rather than silently clobbering.
    checkout_result = await sandbox.exec(
        f"git checkout -b {shlex.quote(branch_name)}"
    )
    if not checkout_result.ok:
        raise RuntimeError(
            f"git checkout -b {branch_name!r} failed "
            f"(exit={checkout_result.exit_code}): "
            f"{checkout_result.stderr.strip() or checkout_result.stdout.strip()}"
        )

    # ── 2. Commit (only if there's anything to commit) ─────────────────
    status = await sandbox.exec("git status --porcelain")
    if status.stdout.strip():
        # Two -m flags: first is the subject (conventional-commit format
        # from mr_author), second is the `D3bs-Run-Id:` trailer. git
        # separates them with a blank line, which is the standard
        # subject/body split — trailers parse cleanly downstream.
        commit_result = await sandbox.exec(
            f"git add -A && git commit -m {shlex.quote(commit_message)} "
            f"-m 'D3bs-Run-Id: {sandbox.container_id}'"
        )
        if not commit_result.ok:
            raise RuntimeError(
                f"git commit failed: {commit_result.stderr.strip()}"
            )
    else:
        # No edits — unusual but possible (e.g. the context_gatherer
        # determined the ticket was already resolved and mr_author still
        # wrote metadata for a documentation-only MR). We skip the commit
        # here; the push will fail with "nothing to push" and the caller
        # surfaces a clear error. In practice mr_author should flag this
        # as `requires_human` upstream.
        _log.info(
            "No uncommitted changes in sandbox; proceeding to push an "
            "empty branch (push will likely fail cleanly)."
        )

    # ── 3. Push the new branch from the HOST ───────────────────────────
    #
    # H2 security invariant: the PAT is injected as a `http.extraHeader`
    # on a host-side `git push`, NEVER written into the sandbox's
    # `.git/config`. See GitLabClient.push_branch for the mechanism.
    await gitlab.push_branch(
        repo,
        workspace=Path(sandbox.workspace_path()),
        branch=branch_name,
    )

    # ── 4. Open the MR on GitLab ───────────────────────────────────────
    # H6: mr_author's title/body already passed MRMetadataArgs' recorder
    # validators (which REJECT quick-action/mass-mention shapes), but this
    # is the deterministic action boundary — sanitise here too, defense in
    # depth, and it's the only thing standing between the fallback text
    # (`ticket.title`, itself untrusted Jira content) and the provider.
    title = sanitize_provider_text(meta.get("title") or f"{ticket.id}: {ticket.title}")
    body = sanitize_provider_text(meta.get("body") or f"Closes {ticket.id}")
    # `labels` now flows through to GitLab's merge-request create API.
    # Always ensure `d3bs` is present — it's the label we filter on
    # for daemon webhooks and MR listings. mr_author's default is
    # `["d3bs"]`; it only adds `"needs-human"` or similar on top.
    labels = list(meta.get("labels") or [])
    if "d3bs" not in labels:
        labels.insert(0, "d3bs")
    draft = bool(meta.get("draft", False))

    mr = await gitlab.create_mr(
        repo,
        source_branch=branch_name,
        target_branch=repo.default_branch,
        title=title,
        body=body,
        draft=draft,
        labels=labels,
    )
    _log.info("Opened MR: %s with labels=%s", mr.url, labels)

    # Post the mr_author's optional follow-up comment. Used mainly when the
    # change was partial scope — the comment highlights what's NOT covered
    # and who should pick it up, more visibly than a section in the body.
    follow_up = sanitize_provider_text((meta.get("follow_up_comment") or "").strip())
    if follow_up:
        try:
            await gitlab.post_mr_comment(repo, mr.id, follow_up)
            _log.info("Posted follow-up comment on MR %s", mr.id)
        except Exception as e:  # noqa: BLE001
            _log.warning("Failed to post follow-up comment on MR %s: %s", mr.id, e)

    # Link back on the ticket.
    await jira.post_comment(
        ticket.id,
        f"d3bs opened MR: {mr.url}\n\n{'(draft — tests did not pass)' if draft else ''}".strip(),
    )
    return mr


async def _post_needs_human(
    jira: JiraClient, ticket: Ticket, reason: str
) -> None:
    """Post an escalation note on the Jira ticket."""
    safe_reason = sanitize_provider_text(reason)
    try:
        await jira.post_comment(
            ticket.id,
            f"d3bs could not complete this autonomously.\n\nReason: {safe_reason}",
        )
    except Exception as e:  # noqa: BLE001
        _log.warning("Failed to post needs-human comment on %s: %s", ticket.id, e)


# ============================================================================
#  handle_comments — process review comments on an MR
# ============================================================================


@dataclass
class HandleCommentsResult:
    mr_id: str
    status: str  # "resolved" | "partial" | "escalated" | "no_comments" | "failed"
    decisions: list[dict[str, Any]]
    pushed: bool = False  # True if we committed + pushed code changes
    escalation_reason: str | None = None
    error: str | None = None


async def handle_comments(
    mr_id: str,
    *,
    repo: RepoRef,
    config: DevflowConfig,
    gitlab: GitLabClient | None = None,
    overrides_dir: Path | None = None,
    sandbox_image: str | None = None,
    commit_author_name: str = "d3bs-bot",
    commit_author_email: str = "d3bs-bot@example.com",
) -> HandleCommentsResult:
    """Process all unresolved review comments on an MR.

    Flow:
      1. Validate `repo.host` matches the configured GitLab host (S1 fix).
      2. Fetch the MR + its unresolved discussion notes from GitLab.
      3. If no unresolved comments → return early with status `no_comments`.
      4. Start a Docker sandbox + clone the repo at the MR's source branch.
      5. Run the `handle_comments` pipeline (single stage: `comment_handler`).
      6. Deterministic post-agent actions (all networked, never LLM-driven):
         - For each decision → reply on the MR or note human escalation.
         - If any `code_change` or `disagreement_stylistic` → commit + push.
    """
    gitlab_cfg = config.providers.get("gitlab")
    if gitlab_cfg is None:
        raise ConfigError("No GitLab provider configured.")

    # S1 fix: host-match check.
    expected_host = _host_of(gitlab_cfg.url)
    if _normalize_host(repo.host) != expected_host:
        raise ConfigError(
            f"repo.host {repo.host!r} does not match configured GitLab host "
            f"{expected_host!r}. Refusing to send credentials to an untrusted host."
        )

    # Correlation-id adapter scoped to this MR's pipeline run. Parallel
    # worker reasoning: same reason as `solve_ticket` — daemon mode will
    # interleave many `handle_comments` events.
    log = _mr_log(mr_id)

    owned_gitlab = False
    if gitlab is None:
        gitlab = GitLabClient(gitlab_cfg)
        owned_gitlab = True

    log.info("handle_comments on %s", repo.full_path)

    try:
        # Fetch MR + comments.
        mr = await _fetch_mr(gitlab, repo, mr_id)
        comments = await gitlab.list_review_comments(
            repo, mr_id, only_unresolved=True
        )

        if not comments:
            log.info("No unresolved comments")
            return HandleCommentsResult(
                mr_id=mr_id, status="no_comments", decisions=[]
            )

        log.info("Fetched %d unresolved comment(s)", len(comments))

        # H6: resolve each comment's author's project role from the
        # provider's membership API — never from the comment text itself.
        # A lookup failure maps to "unknown", which every downstream
        # consumer (the prompt, `_apply_comment_decisions`) treats
        # identically to "non_member" (fail closed).
        comment_roles = await _resolve_comment_roles(gitlab, repo, comments)

        # Sandbox + clone at the MR's source branch.
        sandbox = DockerSandbox(
            image=sandbox_image or config.sandbox.image,
            image_digest=config.sandbox.image_digest,
            run_root=config.sandbox.run_root,
            memory_limit=config.sandbox.memory_limit,
            cpu_limit=config.sandbox.cpu_limit,
            pids_limit=config.sandbox.pids_limit,
            network_mode=config.sandbox.network_mode,
        )
        try:
            await sandbox.start()
            await gitlab.clone(
                repo,
                dest=Path(sandbox.workspace_path()),
                branch=mr.source_branch,
            )
            await sandbox.exec(
                f"git config user.email {shlex.quote(commit_author_email)} && "
                f"git config user.name {shlex.quote(commit_author_name)}"
            )

            # Build the comment_handler agent + run the pipeline.
            pipe_overlay = _overlay_path(
                overrides_dir, "pipelines", "handle_comments.yaml"
            )
            pipeline_spec = load_pipeline(
                "handle_comments", override_yaml=pipe_overlay
            )
            agents = _build_comment_agents(
                mr=mr,
                comments=comments,
                workspace=sandbox.workspace_path(),
                overrides_dir=overrides_dir,
                pipeline_spec=pipeline_spec,
                comment_roles=comment_roles,
            )

            known_secrets: list[str] = [
                s
                for p in config.providers.values()
                if (s := p.auth.token or p.auth.password)
            ]
            llm_runner = DefaultStageRunner(
                default_model=config.default_model,
                known_secrets=known_secrets,
            )
            dispatcher = make_runner_dispatcher(llm_runner, non_llm_runners={})

            event: dict[str, Any] = {
                "mr": mr,
                "comments": comments,
                "workspace": sandbox.workspace_path(),
                "repo": repo,
                "comment_roles": comment_roles,
            }
            pipeline_result = await run_pipeline(
                pipeline_spec,
                event=event,
                agents=agents,
                runner=dispatcher,
                sandbox=sandbox,
            )

            # Extract decisions + handle escalation.
            stage = pipeline_result.stages.get("comment_handler")
            if stage is None:
                raise RuntimeError("comment_handler stage did not run")

            decisions: list[dict[str, Any]] = stage.outputs.get("decisions", [])

            if stage.status == "escalated":
                reason = stage.outputs.get(
                    "escalation_reason", stage.error or "unknown"
                )
                await _post_mr_needs_human(gitlab, repo, mr_id, reason)
                return HandleCommentsResult(
                    mr_id=mr_id,
                    status="escalated",
                    decisions=decisions,
                    escalation_reason=reason,
                )

            if stage.status != "ok":
                err = stage.error or "comment_handler failed"
                await _post_mr_needs_human(gitlab, repo, mr_id, err)
                return HandleCommentsResult(
                    mr_id=mr_id,
                    status="failed",
                    decisions=decisions,
                    error=err,
                )

            # Apply deterministic actions (post replies, commit+push changes).
            pushed = await _apply_comment_decisions(
                gitlab=gitlab,
                repo=repo,
                mr=mr,
                sandbox=sandbox,
                decisions=decisions,
                comment_roles=comment_roles,
            )

            # Summary status.
            any_escalation = any(
                d.get("classification") == "disagreement_safety"
                for d in decisions
            )
            status = "partial" if any_escalation else "resolved"
            return HandleCommentsResult(
                mr_id=mr_id,
                status=status,
                decisions=decisions,
                pushed=pushed,
            )
        finally:
            await sandbox.destroy()
    finally:
        if owned_gitlab:
            await gitlab.aclose()


# ----- helpers specific to handle_comments --------------------------------


async def _fetch_mr(
    gitlab: GitLabClient, repo: RepoRef, mr_id: str
) -> MR:
    """Fetch the MR metadata from GitLab."""
    from .core.http_retry import request_with_retry
    from .core.providers.gitlab import _mr_from_json, _project_path

    client = gitlab._get_client()
    path = f"/api/v4/projects/{_project_path(repo)}/merge_requests/{mr_id}"
    resp = await request_with_retry(
        lambda: client.get(path),
        label=f"gitlab fetch_mr {mr_id}",
    )
    resp.raise_for_status()
    return _mr_from_json(resp.json())


async def _resolve_comment_roles(
    gitlab: GitLabClient, repo: RepoRef, comments: list[ReviewComment]
) -> dict[str, str]:
    """comment_id -> "member" | "non_member" | "unknown".

    H6: comment authorship is not authorisation. Resolved via
    `GitLabClient.member_role` from each comment's author *username*, as
    carried in the provider payload (`ReviewComment.author`) — never from
    the comment text. One lookup per distinct author (comments on the
    same MR frequently share one). A failed lookup (`member_role`
    returning `None`) maps to `"unknown"`, which every downstream
    consumer treats identically to `"non_member"` — fail closed.
    """
    role_by_author: dict[str, str] = {}
    roles: dict[str, str] = {}
    for c in comments:
        if c.author not in role_by_author:
            resolved = await gitlab.member_role(repo, c.author)
            role_by_author[c.author] = resolved or "unknown"
        roles[c.id] = role_by_author[c.author]
    return roles


def _build_comment_agents(
    *,
    mr: MR,
    comments: list[ReviewComment],
    workspace: str,
    overrides_dir: Path | None,
    pipeline_spec: PipelineSpec,
    comment_roles: dict[str, str],
) -> dict[str, AgentSpec]:
    """Instantiate the `comment_handler` agent with real MR + comments."""
    shared = {
        "mr": mr,
        "comments": comments,
        "workspace": workspace,
        "comment_roles": comment_roles,
    }
    agents: dict[str, AgentSpec] = {}
    for stage in pipeline_spec.stages:
        if stage.agent is None or stage.agent in agents:
            continue
        overlay = _overlay_path(overrides_dir, "agents", f"{stage.agent}.yaml")
        agents[stage.agent] = load_agent(
            stage.agent, parameters=shared, override_yaml=overlay
        )
    return agents


#: H6 / Decision 5: comment authorship is not authorisation. A decision
#: whose author role isn't "member" can still be RECORDED (the agent may
#: propose a change in `reply_body`), but these two classifications are
#: never auto-applied (files edited + committed + pushed) on a
#: non-member's/unknown's say-so — only replied to, proposing the change
#: and asking a maintainer to confirm it.
_APPLY_CLASSIFICATIONS = {"code_change", "disagreement_stylistic"}

_GATED_REPLY_SUFFIX = (
    "\n\n⚠ **Not applied** — this comment's author is not a recognised "
    "project member, so d3bs did not apply this automatically. A "
    "maintainer can apply it directly or ask d3bs to."
)


async def _apply_comment_decisions(
    *,
    gitlab: GitLabClient,
    repo: RepoRef,
    mr: MR,
    sandbox: DockerSandbox,
    decisions: list[dict[str, Any]],
    comment_roles: dict[str, str],
) -> bool:
    """Deterministically act on each decision; commit + push if any code changed.

    Returns True if we pushed changes, False otherwise.

    H6: `classification` alone is model output and is NOT trusted to mean
    "go ahead and push this" — a `code_change`/`disagreement_stylistic`
    decision only counts toward `any_change` (and therefore toward the
    commit+push below) when `comment_roles` says its comment's author is
    a project `"member"`. A `non_member`/`unknown` author's proposal
    always gets a reply instead, never a silent push. Note this is a
    per-DECISION gate, not a per-EDIT one: the agent shares one sandbox
    working tree across every comment in the batch, so if it disobeyed
    its prompt instruction not to touch files for a non-member comment,
    a *different*, legitimately-member-authored `code_change` in the
    same batch would still sweep those edits into the same commit. The
    prompt (comment_handler.md) is the primary control for that case;
    this gate is what stops a non-member comment from being the thing
    that authorises a push by itself.
    """
    # 1. Post replies / escalations on each comment.
    any_change = False
    for d in decisions:
        classification = d.get("classification")
        comment_id = str(d.get("comment_id", "?"))
        reply_body = sanitize_provider_text(str(d.get("reply_body", "")))
        role = comment_roles.get(comment_id, "unknown")
        is_member = role == "member"
        # Build a lightweight ReviewComment to pass to reply_to_review_comment.
        # We don't have the full object here, only the id; reply needs the
        # discussion_id. We fetch it by re-listing (cheap for the common
        # case of few comments). Alternatively the decision could carry it,
        # but keeping the agent's decision output tiny is more valuable.
        if classification in _APPLY_CLASSIFICATIONS:
            if is_member:
                any_change = True
                # Code change applied in the sandbox — no reply needed;
                # downstream push + MR comment communicates it. (For
                # disagreement_stylistic the agent's reply_body explains
                # the applied change, so it's still posted.)
                if classification == "disagreement_stylistic":
                    await _reply_to_comment(gitlab, repo, mr.id, comment_id, reply_body)
                _log.info(
                    "Applied %s for comment %s (author: member)",
                    classification, comment_id,
                )
            else:
                gated = (reply_body or "(no proposal text provided)") + _GATED_REPLY_SUFFIX
                await _reply_to_comment(gitlab, repo, mr.id, comment_id, gated)
                _log.info(
                    "Gated %s for comment %s (author role: %s) — reply "
                    "posted, no edit applied", classification, comment_id, role,
                )
        elif classification == "question":
            await _reply_to_comment(gitlab, repo, mr.id, comment_id, reply_body)
        elif classification == "disagreement_safety":
            # Agent should have escalated via `record_escalation_decision`;
            # defensively handle this path too.
            await gitlab.post_mr_comment(
                repo,
                mr.id,
                sanitize_provider_text(
                    f"⚠ **Needs human review** — comment {comment_id}\n\n"
                    f"d3bs identified a safety concern and did not apply the "
                    f"requested change.\n\nReason: {reply_body or '(no reason)'}"
                ),
            )
        else:
            _log.warning("Unknown classification %r on comment %s", classification, comment_id)

    # 2. If any change was applied, commit + push.
    if not any_change:
        return False

    status = await sandbox.exec("git status --porcelain")
    if not status.stdout.strip():
        _log.info("No file changes after decisions; skipping commit/push.")
        return False

    msg = f"d3bs: address review comments on MR !{mr.id}"
    commit_result = await sandbox.exec(
        f"git add -A && git commit -m {shlex.quote(msg)} "
        f"-m 'D3bs-Run-Id: {sandbox.container_id}'"
    )
    if not commit_result.ok:
        raise RuntimeError(
            f"git commit failed: {commit_result.stderr.strip()}"
        )

    # Push from host (H2 fix — token never enters sandbox).
    await gitlab.push_branch(
        repo,
        workspace=Path(sandbox.workspace_path()),
        branch=mr.source_branch,
    )
    _log.info("Pushed updates to %s", mr.source_branch)
    return True


async def _reply_to_comment(
    gitlab: GitLabClient,
    repo: RepoRef,
    mr_id: str,
    comment_id: str,
    body: str,
) -> None:
    """Reply to a specific review comment by re-fetching its discussion id."""
    if not body:
        _log.debug("Empty reply body for comment %s; skipping.", comment_id)
        return
    safe_body = sanitize_provider_text(body)
    # Re-list to find the comment's discussion_id. Cheap — MRs usually have
    # a handful of comments.
    all_comments = await gitlab.list_review_comments(
        repo, mr_id, only_unresolved=False
    )
    target = next((c for c in all_comments if c.id == str(comment_id)), None)
    if target is None:
        _log.warning("Comment %s not found on MR %s; skipping reply.", comment_id, mr_id)
        return
    if target.discussion_id is None:
        # General MR comment — post as a new MR note referencing the original.
        await gitlab.post_mr_comment(
            repo, mr_id, f"(re: comment {comment_id}) {safe_body}"
        )
        return
    await gitlab.reply_to_review_comment(repo, mr_id, target, safe_body)


async def _post_mr_needs_human(
    gitlab: GitLabClient, repo: RepoRef, mr_id: str, reason: str
) -> None:
    """Post an escalation note on the MR when the pipeline fails."""
    safe_reason = sanitize_provider_text(reason)
    try:
        await gitlab.post_mr_comment(
            repo,
            mr_id,
            f"⚠ **Needs human review**\n\n"
            f"d3bs could not autonomously process the review comments.\n\n"
            f"Reason: {safe_reason}",
        )
    except Exception as e:  # noqa: BLE001
        _log.warning("Failed to post needs-human on MR %s: %s", mr_id, e)


__all__ = [
    "SolveResult",
    "solve_ticket",
    "HandleCommentsResult",
    "handle_comments",
]
