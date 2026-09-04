"""`d3bs legacy` — the frozen fixed ticket→MR pipeline (removed in v0.3).

Decision #2 (2026-09-02 review, plan §5 Phase 3.1): the legacy pipeline
is FROZEN now and DELETED at v0.3. Every command that only drives the
fixed orchestrator/daemon lives under `d3bs legacy ...`; the old
top-level names keep working as hidden aliases (so existing scripts
don't break this release) but every invocation — alias or canonical —
prints a deprecation notice to stderr exactly once. New work goes
through graph workflows (`d3bs workflow ...` / `d3bs web`) instead —
see docs/legacy-pipeline.md.

Implementation note: each moved command is defined as a plain function
(no `@app.command()`/`@legacy_app.command()` decorator) and then
registered on BOTH the new `legacy_app` (or a nested legacy sub-app,
all built HERE) and the original top-level (or `agent`/`daemon`
sub-app) location — same function object, two entry points. The
top-level/hidden registrations (`app.command(..., hidden=True)`,
`app.add_typer(agent_app, ...)`, `app.add_typer(daemon_app, ...)`,
`app.add_typer(legacy_app, name="legacy")`) happen in `cli/__init__.py`
— see that module's docstring for why registration order matters and
is centralized there instead of here. The deprecation notice is
printed from inside the function body, not the registration, so it
fires regardless of which entry point was used.

`agent_app` and `daemon_app` (the HIDDEN top-level `agent`/`daemon`
groups) live here rather than in `platform.py` because their only
purpose is hosting these legacy aliases (`d3bs agent run`, `d3bs
daemon start|status`) — unrelated to the unhidden `d3bs agents`
command (`platform.py`'s `list_agents`).
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import typer

from ..core.config import ConfigError, resolve_config
from ..core.providers import RepoRef
from ..orchestrator import handle_comments, solve_ticket
from ._common import _setup_logging

_LEGACY_DEPRECATION_MSG = (
    "deprecated: the fixed ticket→MR pipeline is frozen and will be "
    "removed in v0.3; use graph workflows (d3bs workflow ...) — see "
    "docs/legacy-pipeline.md"
)


def _legacy_notice() -> None:
    """Print the standard legacy-pipeline deprecation line to stderr."""
    typer.secho(_LEGACY_DEPRECATION_MSG, fg=typer.colors.YELLOW, err=True)


legacy_app = typer.Typer(
    # Keep this short enough that "(deprecated, removed in v0.3)" survives
    # at 80 columns — the width Rich falls back to with no terminal (CI, a
    # pipe), and the one most terminals still default to. The longer
    # original truncated mid-note there, leaving a dangling "removed in"
    # with no version on exactly the readers who most need it.
    help="Frozen ticket→MR pipeline (deprecated, removed in v0.3) — see "
    "docs/legacy-pipeline.md.",
)
legacy_agent_app = typer.Typer(
    help="Run individual legacy agents outside the full pipeline."
)
legacy_app.add_typer(legacy_agent_app, name="agent")
legacy_daemon_app = typer.Typer(
    help="Run the legacy pipeline as a background webhook server."
)
legacy_app.add_typer(legacy_daemon_app, name="daemon")

# Hidden top-level homes for the pre-Phase-3 `d3bs agent run` / `d3bs
# daemon start|status` aliases — registered onto the root `app` (hidden)
# by `cli/__init__.py`.
agent_app = typer.Typer(help="Run individual agents outside the full pipeline.")
daemon_app = typer.Typer(help="Run d3bs as a background webhook server.")


def _parse_repo(repo_str: str, default_host: str | None = None) -> RepoRef:
    """Parse `host:group/subgroup/name` or `group/name` into a RepoRef.

    Examples:
      - `gitlab.example.com:team/foo/app` → host=gitlab.example.com, ns=team/foo, name=app
      - `team/foo/app` (with GITLAB_URL set)     → host derived from GITLAB_URL
    """
    if ":" in repo_str:
        prefix, rest = repo_str.split(":", 1)
        # Accept as `host:path` only if the prefix looks like a hostname
        # (no slashes, contains a dot or is `localhost`).
        if "/" not in prefix and ("." in prefix or prefix == "localhost"):
            host = prefix
        else:
            host = default_host or _host_from_env_gitlab_url()
            rest = repo_str
    else:
        host = default_host or _host_from_env_gitlab_url()
        rest = repo_str

    parts = rest.strip("/").split("/")
    if len(parts) < 2:
        raise typer.BadParameter(
            f"Expected `group/name` or `host:group/.../name`, got {repo_str!r}"
        )
    namespace = "/".join(parts[:-1])
    name = parts[-1]
    return RepoRef(host=host, namespace=namespace, name=name)


def _host_from_env_gitlab_url() -> str:
    """Derive the GitLab host from (in order): env var, YAML config, keyring.

    Callers typically pass `default_host` when they already know the host;
    this function is the fallback path. It tries all three credential
    sources so `d3bs run X --repo group/name` works whether the user
    set env vars or used `d3bs auth login`.
    """
    url = os.environ.get("GITLAB_URL", "")
    if not url:
        # Fall back to the configured GitLab provider (YAML > keyring).
        try:
            from ..core.config import resolve_config

            cfg = resolve_config()
            gl = cfg.providers.get("gitlab")
            if gl and gl.url:
                url = gl.url
        except Exception:
            pass

    if not url:
        raise typer.BadParameter(
            "No host in repo argument and no GitLab URL configured. "
            "Use `host:group/name`, or set GITLAB_URL, "
            "or run `d3bs auth login`."
        )
    # Strip protocol + trailing slash
    return url.replace("https://", "").replace("http://", "").rstrip("/")


def _auto_detect_repo(cwd: Path | None = None) -> RepoRef | None:
    """Derive a ``RepoRef`` from ``git remote get-url origin`` in ``cwd``.

    Used by all CLI commands as the fallback when ``--repo`` is omitted.
    Returns ``None`` silently when:

    - ``cwd`` (or the current dir) isn't inside a git worktree;
    - there's no ``origin`` remote;
    - the remote URL doesn't parse (malformed, non-GitLab-ish, etc.).

    None is the "try the next fallback" signal, not a failure. The
    caller decides whether to error or not. We explicitly DO NOT try
    to be clever about choosing a remote other than ``origin`` — if a
    user has their fork as ``origin``, that's what they want; if they
    want d3bs to target ``upstream``, they should pass ``--repo``
    or rename the remote. Minimising surprises beats cleverness.

    Security hygiene: runs ``git`` with a minimised env (same
    allowlist the provider uses for ``git`` subprocess calls).
    Attacker-controllable shell env vars (``GIT_SSH_COMMAND``,
    ``GIT_EXTERNAL_DIFF``, ...) never reach the subprocess.
    """
    import subprocess

    from ..core.providers.gitlab import parse_remote_url

    try:
        result = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=str(cwd) if cwd else None,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
            # Minimal env: just what git needs to find its config and
            # render error messages. Nothing that could change which
            # binary runs or rewrite URLs.
            env={
                k: v
                for k, v in os.environ.items()
                if k in ("PATH", "HOME", "LANG", "LC_ALL")
            },
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        # No git on PATH, or git is hung. Either way, defer to --repo.
        return None

    if result.returncode != 0:
        # Not a git repo ("fatal: not a git repository") or no origin
        # ("error: No such remote 'origin'"). Both are common and fine.
        return None

    url = result.stdout.strip()
    if not url:
        return None

    try:
        return parse_remote_url(url)
    except ValueError:
        # URL didn't parse — user has a weird remote (e.g. a local path
        # or a platform we don't recognise). They'll need --repo.
        return None


def _resolve_repo(
    repo_arg: str | None,
    *,
    default_branch: str = "main",
    announce_to: typer.Context | None = None,  # noqa: ARG001 — kept for future
) -> RepoRef:
    """Unify the three ways a command learns the repo:

    1. ``--repo`` explicit (``group/name`` or ``host:group/.../name``).
    2. ``D3BS_DEFAULT_REPO`` env var — already applied by typer's
       ``envvar=`` on the option, so arrives as ``repo_arg``.
    3. Auto-detect from the cwd's ``git remote get-url origin``.

    If all three miss, raise ``typer.BadParameter`` with a message that
    names all three escape hatches so the user sees the fix paths.
    """
    if repo_arg:
        ref = _parse_repo(repo_arg)
        return ref.model_copy(update={"default_branch": default_branch})

    detected = _auto_detect_repo()
    if detected is not None:
        # Tell the user we auto-detected — otherwise the fact that a repo
        # URL appears in logs looks like magic. One line, to stderr.
        typer.secho(
            f"  using repo: {detected.host}:{detected.namespace}/{detected.name} "
            f"(auto-detected from origin)",
            fg=typer.colors.BRIGHT_BLACK,
            err=True,
        )
        return detected.model_copy(update={"default_branch": default_branch})

    raise typer.BadParameter(
        "No repo specified. Pass `--repo group/name`, set "
        "`D3BS_DEFAULT_REPO`, or `cd` into a git working copy whose "
        "`origin` remote points at the target repo."
    )


# ----------------------------------------------------------------------------
#  Commands
# ----------------------------------------------------------------------------


def solve(
    ticket_id: str = typer.Argument(..., help="Provider ticket id, e.g. PROJ-123"),
    repo: str | None = typer.Option(
        None,
        "--repo",
        "-r",
        help=(
            "Target repo: `group/name` or `host:group/.../name`. "
            "Omit to auto-detect from the current directory's "
            "`git remote get-url origin`."
        ),
        envvar="D3BS_DEFAULT_REPO",
    ),
    default_branch: str = typer.Option(
        "main", "--branch", help="Branch to base the MR on."
    ),
    config_path: Path | None = typer.Option(
        None,
        "--config",
        help="Path to a d3bs config.yaml (overrides env vars).",
    ),
    overrides_dir: Path | None = typer.Option(
        None,
        "--overrides",
        help="Directory with `agents/*.yaml` and/or `pipelines/*.yaml` overlays.",
    ),
    skip_tests: bool = typer.Option(
        False,
        "--skip-tests",
        help=(
            "Skip the validator stage and tell the implementer not to call "
            "`run_tests`. The MR is always opened as a draft with a "
            "`needs-human` label. Use when the sandbox image doesn't include "
            "the project's runtime (e.g. python sandbox on a Node/PHP repo)."
        ),
    ),
    no_cache: bool = typer.Option(
        False,
        "--no-cache",
        help=(
            "Bypass the warm-clone cache entirely. Every invocation does a "
            "fresh `git clone` into /tmp/d3bs-run-<uuid>/ — slower but "
            "eliminates any cache state. Use when debugging a cache issue "
            "or when you specifically need a pristine clone."
        ),
    ),
    refresh_cache: bool = typer.Option(
        False,
        "--refresh-cache",
        help=(
            "Honour the cache but force a `git fetch` + `git reset --hard` "
            "even if the cache already appears fresh. Useful in CI / after "
            "a manual cache edit. Ignored when `--no-cache` is set."
        ),
    ),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Read a ticket, implement the fix in a sandbox, and open an MR.

    Deprecated — this drives the frozen legacy pipeline (removed in
    v0.3). Use ``d3bs workflow run ticket_to_mr`` instead.
    """
    _legacy_notice()
    _setup_logging(verbose, log_format)

    try:
        config = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    repo_ref = _resolve_repo(repo, default_branch=default_branch)

    async def run() -> int:
        result = await solve_ticket(
            ticket_id,
            repo=repo_ref,
            config=config,
            overrides_dir=overrides_dir,
            skip_tests=skip_tests,
            use_cache=not no_cache,
            refresh_cache=refresh_cache,
        )
        if result.status == "merged-ready" and result.mr is not None:
            typer.secho(
                f"✓ MR opened: {result.mr.url}", fg=typer.colors.GREEN
            )
            return 0
        if result.status == "escalated":
            typer.secho(
                f"⚠ escalated: {result.error}", fg=typer.colors.YELLOW, err=True
            )
            return 10
        typer.secho(f"✗ failed: {result.error}", fg=typer.colors.RED, err=True)
        return 1

    sys.exit(asyncio.run(run()))


legacy_app.command(name="solve")(solve)


def comments(
    mr_id: str = typer.Argument(..., help="GitLab MR IID (e.g. 42)."),
    repo: str | None = typer.Option(
        None,
        "--repo",
        "-r",
        help=(
            "Target repo: `group/name` or `host:group/.../name`. Omit to "
            "auto-detect from the current directory's `origin` remote."
        ),
        envvar="D3BS_DEFAULT_REPO",
    ),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(
        None,
        "--overrides",
        help="Directory with `agents/*.yaml` and/or `pipelines/*.yaml` overlays.",
    ),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Process unresolved review comments on an MR.

    For each comment, d3bs classifies (code_change / question /
    disagreement_stylistic / disagreement_safety), applies the change
    or posts a reply, and pushes any edits back to the MR's source branch.

    Deprecated — this drives the frozen legacy pipeline (removed in
    v0.3). Graph workflows handle review comments via workflow actions
    instead; see docs/legacy-pipeline.md.
    """
    _legacy_notice()
    _setup_logging(verbose, log_format)

    try:
        config = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    repo_ref = _resolve_repo(repo)

    async def run() -> int:
        result = await handle_comments(
            mr_id,
            repo=repo_ref,
            config=config,
            overrides_dir=overrides_dir,
        )
        n = len(result.decisions)
        if result.status == "no_comments":
            typer.secho("✓ No unresolved comments.", fg=typer.colors.GREEN)
            return 0
        if result.status == "resolved":
            pushed = " + pushed" if result.pushed else ""
            typer.secho(
                f"✓ Processed {n} comment(s){pushed}.",
                fg=typer.colors.GREEN,
            )
            return 0
        if result.status == "partial":
            typer.secho(
                f"⚠ Processed {n} comment(s) with safety escalation(s). "
                "A 'needs human' note was posted on the MR.",
                fg=typer.colors.YELLOW,
                err=True,
            )
            return 10
        if result.status == "escalated":
            typer.secho(
                f"⚠ escalated: {result.escalation_reason}",
                fg=typer.colors.YELLOW,
                err=True,
            )
            return 10
        typer.secho(f"✗ failed: {result.error}", fg=typer.colors.RED, err=True)
        return 1

    sys.exit(asyncio.run(run()))


legacy_app.command(name="comments")(comments)


def list_pipelines() -> None:
    """List built-in pipelines.

    Deprecated — built-in pipelines drive the frozen legacy pipeline
    (removed in v0.3). See docs/legacy-pipeline.md.
    """
    _legacy_notice()
    from ..pipelines import BUILTIN_PIPELINES

    for name, spec in sorted(BUILTIN_PIPELINES.items()):
        typer.echo(f"  {name:20} — {spec.get('description', '')}")
        for stage in spec["stages"]:
            typer.echo(f"      · {stage['id']} ({stage.get('agent') or stage.get('runner') or '?'})")


legacy_app.command(name="pipelines")(list_pipelines)


def agent_run(
    agent_name: str = typer.Argument(..., help="Built-in agent name (e.g. ticket_reader)."),
    ticket: str | None = typer.Option(None, "--ticket", "-t", help="Jira ticket id."),
    mr: str | None = typer.Option(None, "--mr", "-m", help="GitLab MR IID."),
    repo: str | None = typer.Option(
        None,
        "--repo",
        "-r",
        help="Target repo: `group/name` or `host:group/.../name`.",
        envvar="D3BS_DEFAULT_REPO",
    ),
    json_input: str | None = typer.Option(
        None,
        "--json",
        "-j",
        help="Raw JSON dict of parameters (short-circuits auto-resolution).",
    ),
    config_path: Path | None = typer.Option(None, "--config"),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Run a single built-in agent with auto-resolved parameters.

    Examples:

      d3bs agent run ticket_reader --ticket PROJ-123

      d3bs agent run context_gatherer --ticket PROJ-123 --repo team/app

      d3bs agent run mr_author --mr 42 --repo team/app

      d3bs agent run ticket_reader --json '{"ticket": {"id": "X", "title": "t", "body": "..."}}'

    Deprecated — this drives the frozen legacy pipeline's agent-resolution
    chains (removed in v0.3). See docs/legacy-pipeline.md.
    """
    _legacy_notice()
    import json

    from ..agent_runner import run_agent

    _setup_logging(verbose, log_format)

    try:
        config = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    # Some agents (ticket_reader) don't need a repo at all, so missing
    # --repo is fine. If given, parse; if not, try auto-detect but
    # tolerate failure silently — agent_runner decides whether the repo
    # is actually required for this agent.
    repo_ref: RepoRef | None
    if repo:
        repo_ref = _parse_repo(repo)
    else:
        repo_ref = _auto_detect_repo()
        if repo_ref is not None:
            typer.secho(
                f"  using repo: {repo_ref.host}:{repo_ref.namespace}/{repo_ref.name} "
                f"(auto-detected from origin)",
                fg=typer.colors.BRIGHT_BLACK,
                err=True,
            )
    overrides: dict | None = None
    if json_input:
        try:
            overrides = json.loads(json_input)
        except json.JSONDecodeError as e:
            typer.secho(f"invalid --json: {e}", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=2) from e
    async def _run() -> int:
        try:
            result = await run_agent(
                agent_name,
                config=config,
                ticket_id=ticket,
                mr_id=mr,
                repo=repo_ref,
                json_overrides=overrides,
                include_assistant_text=verbose,
            )
            typer.echo(json.dumps(result, indent=2, default=str))
            return 0
        except ConfigError as e:
            typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
            return 1
        except Exception as e:
            typer.secho(f"agent failed: {e}", fg=typer.colors.RED, err=True)
            return 1

    sys.exit(asyncio.run(_run()))


legacy_agent_app.command(name="run")(agent_run)
agent_app.command(name="run")(agent_run)


# ---------------------------------------------------------------------------
#  Pretty-printed context report (for `d3bs run explore ...`)
# ---------------------------------------------------------------------------


def _divider(title: str, *, width: int = 68, fg: str = typer.colors.CYAN) -> None:
    bar = "═" * width
    typer.secho(f"\n{bar}", fg=fg)
    typer.secho(f"  {title}", fg=fg, bold=True)
    typer.secho(bar, fg=fg)


def _section(title: str) -> None:
    typer.secho(f"\n▸ {title}", fg=typer.colors.BRIGHT_WHITE, bold=True)


def _wrap(text: str, *, indent: str = "  ", width: int = 78) -> str:
    """Word-wrap a paragraph preserving existing newlines."""
    import textwrap

    out: list[str] = []
    for line in text.splitlines() or [""]:
        if not line.strip():
            out.append("")
            continue
        wrapped = textwrap.fill(
            line,
            width=width,
            initial_indent=indent,
            subsequent_indent=indent,
            break_long_words=False,
            break_on_hyphens=False,
        )
        out.append(wrapped)
    return "\n".join(out)


def _print_context_report(outputs: dict) -> None:
    """Human-readable report of the context_gatherer's findings.

    Emitted on stderr so stdout JSON remains pipe-friendly.
    """
    # Write to stderr-bound typer output by using err=True on every secho.
    def w(msg: str = "", **kw) -> None:
        typer.secho(msg, err=True, **kw)

    # ── Header ───────────────────────────────────────────────────────────
    w()
    w("═" * 68, fg=typer.colors.CYAN)
    w("  Gathered context — ready to hand off to the implementer",
      fg=typer.colors.CYAN, bold=True)
    w("═" * 68, fg=typer.colors.CYAN)

    # ── Relevant files ───────────────────────────────────────────────────
    files = outputs.get("relevant_files", []) or []
    w(f"\n▸ Relevant files ({len(files)})",
      fg=typer.colors.BRIGHT_WHITE, bold=True)
    for i, f in enumerate(files, 1):
        # Show basename + parent for readability; full path on second line.
        parts = f.rsplit("/", 2)
        pretty = "/".join(parts[-2:]) if len(parts) > 1 else f
        w(f"  {i:>2}. {pretty}", fg=typer.colors.GREEN)
        if pretty != f:
            w(f"      {f}", fg=typer.colors.BRIGHT_BLACK)

    # ── Architectural pattern ────────────────────────────────────────────
    pattern = (outputs.get("architectural_pattern") or "").strip()
    if pattern:
        w("\n▸ Architectural pattern", fg=typer.colors.BRIGHT_WHITE, bold=True)
        w(_wrap(pattern), fg=typer.colors.WHITE)

    # ── Enriched description ─────────────────────────────────────────────
    desc = (outputs.get("enriched_description") or "").strip()
    if desc:
        w(f"\n▸ Enriched description ({len(desc)} chars)",
          fg=typer.colors.BRIGHT_WHITE, bold=True)
        w(_wrap(desc), fg=typer.colors.WHITE)

    # ── Repo map ─────────────────────────────────────────────────────────
    repo_map = (outputs.get("repo_map_excerpt") or "").strip()
    if repo_map:
        w("\n▸ Repo map", fg=typer.colors.BRIGHT_WHITE, bold=True)
        w(_wrap(repo_map), fg=typer.colors.WHITE)

    # ── Proposed approach ────────────────────────────────────────────────
    approach = (outputs.get("proposed_approach") or "").strip()
    if approach:
        w("\n▸ Proposed approach", fg=typer.colors.BRIGHT_WHITE, bold=True)
        w(_wrap(approach), fg=typer.colors.WHITE)

    # ── Scope split ──────────────────────────────────────────────────────
    in_scope = outputs.get("in_scope", []) or []
    out_of_scope = outputs.get("out_of_scope", []) or []

    w(f"\n▸ In scope ({len(in_scope)} — the pipeline will execute these)",
      fg=typer.colors.BRIGHT_GREEN, bold=True)
    if not in_scope:
        w("  (none)", fg=typer.colors.BRIGHT_BLACK)
    for item in in_scope:
        task = item.get("task", "?")
        w(f"  ✓ {task}", fg=typer.colors.GREEN)

    w(f"\n▸ Out of scope ({len(out_of_scope)} — need human follow-up)",
      fg=typer.colors.BRIGHT_YELLOW, bold=True)
    if not out_of_scope:
        w("  (none)", fg=typer.colors.BRIGHT_BLACK)
    for item in out_of_scope:
        task = item.get("task", "?")
        reason = (item.get("reason") or "").strip()
        owner = (item.get("suggested_owner") or "").strip()
        w(f"  ⚠ {task}", fg=typer.colors.YELLOW)
        if reason:
            w(f"     reason: {reason}", fg=typer.colors.BRIGHT_BLACK)
        if owner:
            w(f"     owner:  {owner}", fg=typer.colors.BRIGHT_BLACK)

    # ── Escalation flag ──────────────────────────────────────────────────
    if outputs.get("requires_human"):
        reason = outputs.get("requires_human_reason", "") or "(no reason)"
        w("\n▸ ⚠ TOTAL BLOCK — requires_human=true",
          fg=typer.colors.BRIGHT_RED, bold=True)
        w(_wrap(reason), fg=typer.colors.RED)

    w()
    w("═" * 68, fg=typer.colors.CYAN)


def run_preset(
    preset: str = typer.Argument(
        ...,
        help="Preset name: analyze, explore, enrich-mr, or any pipeline name.",
    ),
    target: str = typer.Argument(..., help="Ticket id or MR IID."),
    repo: str | None = typer.Option(
        None,
        "--repo",
        "-r",
        help="Target repo.",
        envvar="D3BS_DEFAULT_REPO",
    ),
    workspace: Path | None = typer.Option(
        None,
        "--workspace",
        "-w",
        help=(
            "Local path to an existing repo working copy. If given, d3bs "
            "bind-mounts it into the sandbox (read-only by default) and "
            "skips the git clone. Fast for 'explore' / analysis runs."
        ),
    ),
    allow_writes: bool = typer.Option(
        False,
        "--allow-writes",
        help=(
            "With --workspace: mount read-write. The agent can modify "
            "your working copy. Use with care."
        ),
    ),
    json_only: bool = typer.Option(
        False,
        "--json",
        help=(
            "Emit ONLY the raw JSON output (no human-readable report). "
            "Useful for piping to `jq` or other tools."
        ),
    ),
    config_path: Path | None = typer.Option(None, "--config"),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Run a named mini-pipeline.

    Examples:

      d3bs run analyze PROJ-123 --repo team/app

      d3bs run explore PROJ-123 --repo team/app

      d3bs run enrich-mr 42 --repo team/app

    Deprecated — this drives the frozen legacy pipeline's agent-resolution
    chains (removed in v0.3). See docs/legacy-pipeline.md.
    """
    _legacy_notice()
    import json

    from ..agent_runner import run_agent

    _setup_logging(verbose, log_format)

    try:
        config = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    # Same rule as `agent run`: explicit --repo wins, otherwise attempt
    # auto-detect but silently accept None (not every preset needs a repo
    # — `analyze` is ticket-only).
    repo_ref: RepoRef | None
    if repo:
        repo_ref = _parse_repo(repo)
    else:
        repo_ref = _auto_detect_repo()
        if repo_ref is not None:
            typer.secho(
                f"  using repo: {repo_ref.host}:{repo_ref.namespace}/{repo_ref.name} "
                f"(auto-detected from origin)",
                fg=typer.colors.BRIGHT_BLACK,
                err=True,
            )

    # Map preset names to agent names + parameter routing.
    PRESET_MAP: dict[str, dict] = {
        "analyze": {"agent": "ticket_reader", "ticket_id": target, "mr_id": None},
        "explore": {"agent": "context_gatherer", "ticket_id": target, "mr_id": None},
        "enrich-mr": {"agent": "mr_author", "ticket_id": None, "mr_id": target},
    }

    if preset not in PRESET_MAP:
        typer.secho(
            f"Unknown preset {preset!r}. Available: {sorted(PRESET_MAP)}",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)

    p = PRESET_MAP[preset]

    async def _run() -> int:
        try:
            result = await run_agent(
                p["agent"],
                config=config,
                ticket_id=p["ticket_id"],
                mr_id=p["mr_id"],
                repo=repo_ref,
                include_assistant_text=verbose,
                local_workspace=workspace,
                readonly_workspace=not allow_writes,
            )
            # Raw JSON always goes to stdout so scripts can pipe to jq.
            typer.echo(json.dumps(result, indent=2, default=str))
            # Pretty report (to stderr) for presets that produce context —
            # suppressed with --json for machine-readable output.
            if not json_only and p["agent"] in ("context_gatherer",):
                _print_context_report(result)
            return 0
        except ConfigError as e:
            typer.secho(f"error: {e}", fg=typer.colors.RED, err=True)
            return 1
        except Exception as e:
            typer.secho(f"preset {preset!r} failed: {e}", fg=typer.colors.RED, err=True)
            return 1

    sys.exit(asyncio.run(_run()))


legacy_app.command(name="run")(run_preset)


def start(
    host: str = typer.Option(
        "127.0.0.1",
        "--host",
        help="Bind address. Defaults to loopback-only; pass --host 0.0.0.0 "
        "(or put a reverse proxy in front) to accept external webhooks.",
    ),
    port: int = typer.Option(
        8080, "--port", envvar="D3BS_DAEMON_PORT", help="TCP port."
    ),
    workers: int = typer.Option(
        3, "--workers", envvar="D3BS_DAEMON_WORKERS", help="Number of pipeline workers."
    ),
    config_path: Path | None = typer.Option(None, "--config", help="Path to config YAML."),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Start the d3bs daemon (webhook server + worker pool).

    Deprecated — the daemon drives the frozen legacy pipeline (removed
    in v0.3). Use ``d3bs web`` (graph workflows) instead.
    """
    _legacy_notice()
    _setup_logging(verbose, log_format)

    try:
        config = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    from ..daemon import run_daemon

    typer.secho(
        f"Starting d3bs daemon on {host}:{port} with {workers} worker(s)...",
        fg=typer.colors.GREEN,
    )
    asyncio.run(run_daemon(config, host=host, port=port, workers=workers))


legacy_daemon_app.command(name="start")(start)
daemon_app.command(name="start")(start)


def daemon_status(
    port: int = typer.Option(8080, "--port", envvar="D3BS_DAEMON_PORT"),
) -> None:
    """Query the running daemon's status.

    Deprecated — the daemon drives the frozen legacy pipeline (removed
    in v0.3).
    """
    _legacy_notice()
    import json

    import httpx

    url = f"http://localhost:{port}/status"
    try:
        resp = httpx.get(url, timeout=5.0)
        resp.raise_for_status()
        typer.echo(json.dumps(resp.json(), indent=2))
    except httpx.ConnectError as e:
        typer.secho(
            f"Could not connect to daemon at {url}. Is it running?",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=1) from e
    except Exception as e:
        typer.secho(f"Error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from e


legacy_daemon_app.command(name="status")(daemon_status)
daemon_app.command(name="status")(daemon_status)
