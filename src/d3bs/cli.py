"""d3bs CLI — graph workflows (`d3bs web`, `d3bs workflow run ...`) plus
the frozen legacy one-shot pipeline, now under `d3bs legacy ...`
(`d3bs legacy solve PROJ-123 --repo team/foo/app`; removed in v0.3 — see
docs/legacy-pipeline.md). The pre-Phase-3 top-level names (`d3bs solve`,
`d3bs run`, `d3bs comments`, `d3bs pipelines`, `d3bs agent run`,
`d3bs daemon ...`) still work as hidden aliases this release.

Zero-YAML bootstrap: env vars are the minimum required input. A local
`./config/` directory (or any path via `--overrides`) can overlay any
built-in agent or pipeline.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import typer

from . import __version__
from .core.config import ConfigError, resolve_config
from .core.log import setup_logging
from .core.providers import RepoRef
from .orchestrator import handle_comments, solve_ticket

app = typer.Typer(
    help="d3bs — stateful graph workflows for AI dev automation.",
    add_completion=False,
    pretty_exceptions_enable=False,
)


def _version_callback(show_version: bool) -> None:
    if show_version:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def _main(
    version: bool = typer.Option(
        False,
        "--version",
        callback=_version_callback,
        is_eager=True,
        help="Show the d3bs version and exit.",
    ),
) -> None:
    """d3bs — stateful graph workflows for AI dev automation."""


def _setup_logging(verbose: bool, log_format: str = "text") -> None:
    setup_logging(verbose=verbose, json_format=(log_format == "json"))


# ---------------------------------------------------------------------------
#  `d3bs legacy` — the frozen fixed ticket→MR pipeline (removed in v0.3)
# ---------------------------------------------------------------------------
#
# Decision #2 (2026-09-02 review, plan §5 Phase 3.1): the legacy pipeline
# is FROZEN now and DELETED at v0.3. Every command that only drives the
# fixed orchestrator/daemon lives under `d3bs legacy ...`; the old
# top-level names keep working as hidden aliases (so existing scripts
# don't break this release) but every invocation — alias or canonical —
# prints a deprecation notice to stderr exactly once. New work goes
# through graph workflows (`d3bs workflow ...` / `d3bs web`) instead —
# see docs/legacy-pipeline.md.
#
# Implementation note: each moved command is defined as a plain function
# (no `@app.command()`/`@legacy_app.command()` decorator) and then
# registered on BOTH the new `legacy_app` (or a nested legacy sub-app)
# and the original top-level (or `agent`/`daemon` sub-app, now hidden)
# location — same function object, two entry points. The deprecation
# notice is printed from inside the function body, not the registration,
# so it fires regardless of which entry point was used.

_LEGACY_DEPRECATION_MSG = (
    "deprecated: the fixed ticket→MR pipeline is frozen and will be "
    "removed in v0.3; use graph workflows (d3bs workflow ...) — see "
    "docs/legacy-pipeline.md"
)


def _legacy_notice() -> None:
    """Print the standard legacy-pipeline deprecation line to stderr."""
    typer.secho(_LEGACY_DEPRECATION_MSG, fg=typer.colors.YELLOW, err=True)


legacy_app = typer.Typer(
    help="The frozen fixed ticket→MR pipeline (deprecated, removed in "
    "v0.3) — see docs/legacy-pipeline.md.",
)
legacy_agent_app = typer.Typer(
    help="Run individual legacy agents outside the full pipeline."
)
legacy_app.add_typer(legacy_agent_app, name="agent")
legacy_daemon_app = typer.Typer(
    help="Run the legacy pipeline as a background webhook server."
)
legacy_app.add_typer(legacy_daemon_app, name="daemon")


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
            from .core.config import resolve_config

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

    from .core.providers.gitlab import parse_remote_url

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
app.command(name="solve", hidden=True)(solve)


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
app.command(name="comments", hidden=True)(comments)


@app.command(name="agents")
def list_agents() -> None:
    """List built-in agents (referenced by graph workflow agent nodes)."""
    from .agents import BUILTIN_AGENTS

    for name, defaults in sorted(BUILTIN_AGENTS.items()):
        typer.echo(f"  {name:20} — {defaults['description']}")


def list_pipelines() -> None:
    """List built-in pipelines.

    Deprecated — built-in pipelines drive the frozen legacy pipeline
    (removed in v0.3). See docs/legacy-pipeline.md.
    """
    _legacy_notice()
    from .pipelines import BUILTIN_PIPELINES

    for name, spec in sorted(BUILTIN_PIPELINES.items()):
        typer.echo(f"  {name:20} — {spec.get('description', '')}")
        for stage in spec["stages"]:
            typer.echo(f"      · {stage['id']} ({stage.get('agent') or stage.get('runner') or '?'})")


legacy_app.command(name="pipelines")(list_pipelines)
app.command(name="pipelines", hidden=True)(list_pipelines)


# ---------------------------------------------------------------------------
#  `d3bs auth` — credential management
# ---------------------------------------------------------------------------

auth_app = typer.Typer(help="Manage provider credentials (OS keyring).")
app.add_typer(auth_app, name="auth")


@auth_app.command()
def login(
    jira_only: bool = typer.Option(False, "--jira", help="Configure Jira only."),
    gitlab_only: bool = typer.Option(False, "--gitlab", help="Configure GitLab only."),
    anthropic_only: bool = typer.Option(False, "--anthropic", help="Configure Anthropic only."),
    jira_url: str | None = typer.Option(None, "--jira-url", help="Jira base URL (skips that prompt)."),
    jira_email: str | None = typer.Option(None, "--jira-email", help="Jira email (basic auth)."),
    jira_auth: str | None = typer.Option(None, "--jira-auth", help="'basic' or 'bearer'."),
    jira_token: str | None = typer.Option(
        None,
        "--jira-token",
        help="Jira API token or PAT. Bypasses the interactive prompt.",
        envvar="D3BS_LOGIN_JIRA_TOKEN",
    ),
    gitlab_url: str | None = typer.Option(None, "--gitlab-url", help="GitLab base URL."),
    gitlab_token: str | None = typer.Option(
        None,
        "--gitlab-token",
        help="GitLab PAT. Bypasses the interactive prompt.",
        envvar="D3BS_LOGIN_GITLAB_TOKEN",
    ),
    anthropic_key: str | None = typer.Option(
        None,
        "--anthropic-key",
        help="Anthropic API key. Bypasses the interactive prompt.",
        envvar="D3BS_LOGIN_ANTHROPIC_KEY",
    ),
    show_input: bool = typer.Option(
        False,
        "--show-input",
        help="Show tokens in plain text when typing (needed when terminal paste into hidden prompts is blocked).",
    ),
) -> None:
    """Interactive login — stores credentials in the OS keyring.

    Configures Jira, GitLab, **and Anthropic** by default (all three are
    required for `d3bs solve`). Use `--jira`, `--gitlab`, or `--anthropic`
    to configure only one provider.

    Tokens can be supplied via flags or env vars to avoid interactive prompts:
      D3BS_LOGIN_JIRA_TOKEN, D3BS_LOGIN_GITLAB_TOKEN, D3BS_LOGIN_ANTHROPIC_KEY

    Examples:

      # Fully interactive (tokens visible — easier to paste)
      d3bs auth login --show-input

      # Non-interactive one-liner
      d3bs auth login \\
          --jira-url https://you.atlassian.net --jira-email you@x.com \\
          --jira-token xxxx \\
          --gitlab-url https://gitlab.com --gitlab-token glpat-xxxx \\
          --anthropic-key sk-ant-xxxx

      # Anthropic key only (Jira/GitLab already stored)
      d3bs auth login --anthropic --anthropic-key sk-ant-xxxx
    """
    from .core.auth_verify import AuthVerifyError, verify_gitlab, verify_jira, verify_llm_key
    from .core.credentials import store_gitlab, store_jira, store_llm_key

    # When any single-provider flag is passed, skip the others.
    any_single = jira_only or gitlab_only or anthropic_only
    do_jira = jira_only or not any_single
    do_gitlab = gitlab_only or not any_single
    do_anthropic = anthropic_only or not any_single
    hide = not show_input

    async def _login() -> None:
        if do_jira:
            typer.echo("\n  Jira")
            typer.echo("  " + "─" * 40)
            url = jira_url or typer.prompt("  URL", default="https://yourcompany.atlassian.net")
            auth_type = jira_auth or typer.prompt("  Auth type [basic/bearer]", default="basic")
            email: str | None = jira_email
            if auth_type == "basic" and not email:
                email = typer.prompt("  Email")

            if jira_token:
                token = jira_token
            else:
                typer.echo(
                    "  API token\n"
                    "  (create at https://id.atlassian.com/manage-profile/security/api-tokens)"
                )
                if hide:
                    typer.echo(
                        "  TIP: macOS Terminal blocks paste into hidden prompts. "
                        "If paste fails, re-run with --show-input or "
                        "--jira-token <value>."
                    )
                token = typer.prompt("  →", hide_input=hide)
            try:
                display = await verify_jira(url, auth_type, token, email)
                typer.secho(f"  ✓ Connected — {display}", fg=typer.colors.GREEN)
                store_jira(url, auth_type, token, email)
            except AuthVerifyError as e:
                typer.secho(f"  ✗ {e}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1) from e
        if do_gitlab:
            typer.echo("\n  GitLab")
            typer.echo("  " + "─" * 40)
            url = gitlab_url or typer.prompt("  URL", default="https://gitlab.yourcompany.com")

            if gitlab_token:
                token = gitlab_token
            else:
                typer.echo(
                    f"  Personal Access Token\n"
                    f"  (create at {url.rstrip('/')}/-/profile/personal_access_tokens\n"
                    f"   — or Settings → Access Tokens — with scopes:\n"
                    f"     api, read_repository, write_repository)"
                )
                if hide:
                    typer.echo(
                        "  TIP: if paste fails, re-run with --show-input "
                        "or --gitlab-token <value>."
                    )
                token = typer.prompt("  →", hide_input=hide)
            try:
                display = await verify_gitlab(url, token)
                typer.secho(f"  ✓ Connected as {display}", fg=typer.colors.GREEN)
                store_gitlab(url, token)
            except AuthVerifyError as e:
                typer.secho(f"  ✗ {e}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1) from e
        if do_anthropic:
            typer.echo("\n  LLM (Anthropic)")
            typer.echo("  " + "─" * 40)

            if anthropic_key:
                key = anthropic_key
            else:
                typer.echo(
                    "  API key\n"
                    "  (create at https://console.anthropic.com/settings/keys)"
                )
                if hide:
                    typer.echo(
                        "  TIP: if paste fails, re-run with --show-input "
                        "or --anthropic-key <value>."
                    )
                key = typer.prompt("  →", hide_input=hide)
            try:
                display = await verify_llm_key("anthropic", key)
                typer.secho(f"  ✓ {display}", fg=typer.colors.GREEN)
                store_llm_key(key)
            except AuthVerifyError as e:
                typer.secho(f"  ✗ {e}", fg=typer.colors.RED, err=True)
                raise typer.Exit(code=1) from e
        typer.secho("\n  Credentials saved to OS keyring.", fg=typer.colors.GREEN)

    asyncio.run(_login())


@auth_app.command()
def status() -> None:
    """Show which providers are configured and whether tokens are valid."""
    from .core.credentials import get_stored_status

    stored = get_stored_status()
    if not stored:
        typer.secho("No credentials stored. Run `d3bs auth login`.", err=True)
        raise typer.Exit(code=1)

    for provider, info in sorted(stored.items()):
        url = info.get("url", "?")
        has_token = info.get("has_token", False)
        token_icon = "✓" if has_token else "✗"
        extra = ""
        if provider == "jira":
            auth_type = info.get("auth_type", "?")
            email = info.get("email", "")
            extra = f" ({auth_type}" + (f", {email}" if email else "") + ")"
        elif provider == "llm":
            extra = " (anthropic)"
        typer.echo(f"  {provider:8} {url:50} {token_icon}{extra}")


@auth_app.command()
def logout(
    jira: bool = typer.Option(False, "--jira", help="Clear Jira only."),
    gitlab: bool = typer.Option(False, "--gitlab", help="Clear GitLab only."),
    anthropic: bool = typer.Option(False, "--anthropic", help="Clear Anthropic only."),
) -> None:
    """Remove stored credentials from the OS keyring.

    Without flags, clears all stored credentials.
    """
    from .core.credentials import clear_all, clear_provider

    providers_to_clear = [p for p, flag in [("jira", jira), ("gitlab", gitlab), ("llm", anthropic)] if flag]
    if providers_to_clear:
        for p in providers_to_clear:
            clear_provider(p)
            typer.secho(f"Cleared {p.capitalize()} credentials.", fg=typer.colors.GREEN)
    else:
        clear_all()
        typer.secho("Cleared all d3bs credentials.", fg=typer.colors.GREEN)


# Also update config-check to use resolve_config
@app.command(name="config-check")
def config_check(
    config_path: Path | None = typer.Option(None, "--config"),
) -> None:
    """Validate configuration without running anything."""
    try:
        cfg = resolve_config(config_path=config_path)
    except ConfigError as e:
        typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e
    typer.echo(f"llm.provider:  {cfg.llm.provider}")
    typer.echo(f"llm.model:     {cfg.llm.model}")
    typer.echo(f"log_level:     {cfg.log_level}")
    typer.echo(f"sandbox.image: {cfg.sandbox.image}")
    typer.echo("providers:")
    for name, p in cfg.providers.items():
        typer.echo(f"  - {name}: {p.url} (auth={p.auth.type})")
    typer.secho("config ok", fg=typer.colors.GREEN)


# ---------------------------------------------------------------------------
#  `d3bs agent run` — single-agent invocations
# ---------------------------------------------------------------------------

agent_app = typer.Typer(help="Run individual agents outside the full pipeline.")
app.add_typer(agent_app, name="agent", hidden=True)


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

    from .agent_runner import run_agent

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
#  `d3bs run` — named mini-pipeline presets (legacy — see `d3bs legacy run`)
# ---------------------------------------------------------------------------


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

    from .agent_runner import run_agent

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
app.command(name="run", hidden=True)(run_preset)


# ---------------------------------------------------------------------------
#  `d3bs serve` / `d3bs worker` — hosted mode (Phase 5)
# ---------------------------------------------------------------------------


def _require_pg_url(db_url: str | None) -> str:
    url = db_url or os.environ.get("D3BS_DATABASE_URL")
    if not url or not url.startswith(("postgres://", "postgresql://")):
        typer.secho(
            "hosted mode needs a Postgres DSN (--db-url or D3BS_DATABASE_URL); "
            "for the SQLite single-user mode use `d3bs web`",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)
    return url


@app.command()
def serve(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(8788, "--port", envvar="D3BS_SERVE_PORT"),
    db_url: str | None = typer.Option(None, "--db-url"),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Hosted API + webhook ingress (drives nothing; run `d3bs worker`)."""
    _setup_logging(verbose, log_format)
    url = _require_pg_url(db_url)
    import uvicorn

    from .api import create_app

    api_app = create_app(mode="serve", db_url=url)
    typer.secho(f"d3bs serve on http://{host}:{port}", fg=typer.colors.GREEN)
    typer.echo("tenant API keys authenticate; create tenants with `d3bs tenant create`.")
    server = uvicorn.Server(uvicorn.Config(api_app, host=host, port=port, log_config=None))
    asyncio.run(server.serve())


@app.command()
def worker(
    db_url: str | None = typer.Option(None, "--db-url"),
    concurrency: int = typer.Option(4, "--concurrency"),
    tick_seconds: float = typer.Option(5.0, "--tick-seconds"),
    lease_seconds: float = typer.Option(60.0, "--lease-seconds"),
    heartbeat_seconds: float = typer.Option(15.0, "--heartbeat-seconds"),
    grace_seconds: float = typer.Option(15.0, "--grace-seconds"),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Hosted execution worker: claims queue events + due runs."""
    _setup_logging(verbose, log_format)
    url = _require_pg_url(db_url)
    from datetime import timedelta

    from .hosted.worker import HostedWorker

    hosted_worker = HostedWorker(
        url,
        concurrency=concurrency,
        tick_seconds=tick_seconds,
        lease=timedelta(seconds=lease_seconds),
        heartbeat_seconds=heartbeat_seconds,
        grace=timedelta(seconds=grace_seconds),
    )

    async def _run() -> None:
        import signal

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, hosted_worker.stop)
        await hosted_worker.run_forever()

    typer.secho(f"d3bs worker {hosted_worker.owner}", fg=typer.colors.GREEN)
    asyncio.run(_run())


# ---------------------------------------------------------------------------
#  `d3bs db` — hosted Postgres schema migrations (Phase 2.6)
# ---------------------------------------------------------------------------

db_app = typer.Typer(help="Hosted Postgres schema migrations.")
app.add_typer(db_app, name="db")


@db_app.command("status")
def db_status(db_url: str | None = typer.Option(None, "--db-url")) -> None:
    """List applied and pending schema migrations."""
    url = _require_pg_url(db_url)

    async def _run() -> None:
        from .hosted.pg import create_pool, migration_status

        pool = await create_pool(url)
        try:
            applied, pending = await migration_status(pool)
        finally:
            await pool.close()
        typer.echo("applied:")
        for m in applied:
            typer.echo(f"  {m.label}")
        if not applied:
            typer.echo("  (none)")
        typer.echo("pending:")
        for m in pending:
            typer.echo(f"  {m.label}")
        if not pending:
            typer.echo("  (none)")

    asyncio.run(_run())


@db_app.command("migrate")
def db_migrate(db_url: str | None = typer.Option(None, "--db-url")) -> None:
    """Apply pending schema migrations.

    ``d3bs serve``/``d3bs worker`` auto-apply pending migrations at
    boot unless ``D3BS_AUTO_MIGRATE=0`` — run this explicitly first in
    that mode, or any time you want migrations applied without
    starting a server/worker (e.g. ahead of a deploy).
    """
    url = _require_pg_url(db_url)

    async def _run() -> None:
        from .hosted.pg import create_pool
        from .hosted.pg import migrate as run_migrate

        pool = await create_pool(url)
        try:
            ran = await run_migrate(pool)
        finally:
            await pool.close()
        if not ran:
            typer.secho("already up to date", fg=typer.colors.GREEN)
            return
        for m in ran:
            typer.echo(f"applied {m.label}")
        typer.secho(f"{len(ran)} migration(s) applied", fg=typer.colors.GREEN)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
#  `d3bs tenant` — hosted-mode tenant administration (Phase 5)
# ---------------------------------------------------------------------------

tenant_app = typer.Typer(help="Hosted-mode tenant administration (Postgres).")
app.add_typer(tenant_app, name="tenant")


def _tenant_pool(db_url: str | None) -> Any:
    url = db_url or os.environ.get("D3BS_DATABASE_URL")
    if not url or not url.startswith(("postgres://", "postgresql://")):
        typer.secho(
            "a Postgres DSN is required: --db-url or D3BS_DATABASE_URL",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)

    async def _open() -> Any:
        from .hosted.pg import create_pool, init_pg

        pool = await create_pool(url)
        await init_pg(pool)
        return pool

    return _open


def _read_secret_value(value_env: str | None) -> str:
    """Secrets come from an env var name or stdin — never argv."""
    if value_env:
        value = os.environ.get(value_env)
        if not value:
            typer.secho(f"env var {value_env!r} is unset", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=2)
        return value
    typer.echo("Enter value (stdin): ", err=True, nl=False)
    value = sys.stdin.readline().strip()
    if not value:
        typer.secho("empty value", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)
    return value


def _master_keys_or_exit() -> list[str]:
    """Ordered Fernet keys, newest first — see
    ``core.config.resolve_master_keys`` for the ``D3BS_MASTER_KEYS``
    (rotation) / ``D3BS_MASTER_KEY`` (single-key) precedence."""
    from .core.config import resolve_master_keys

    keys = resolve_master_keys()
    if not keys:
        typer.secho(
            "D3BS_MASTER_KEYS (or D3BS_MASTER_KEY) is required for credential "
            "operations (a Fernet key; python -c 'from cryptography.fernet import "
            "Fernet; print(Fernet.generate_key().decode())')",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)
    return keys


@tenant_app.command("create")
def tenant_create(
    tenant_id: str = typer.Argument(..., help="Tenant slug (e.g. acme)."),
    display_name: str | None = typer.Option(None, "--name"),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Create a tenant; prints its first API key ONCE."""

    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            record, key = await hosted_tenants.create_tenant(pool, tenant_id, display_name)
        finally:
            await pool.close()
        typer.secho(f"tenant {record.tenant_id} created", fg=typer.colors.GREEN)
        typer.echo(f"webhook token: {record.webhook_token}")
        typer.echo(f"API key (shown once): {key.token}")

    asyncio.run(_run())


@tenant_app.command("list")
def tenant_list(db_url: str | None = typer.Option(None, "--db-url")) -> None:
    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            quotas = {
                r["tenant_id"]: r["managed_token_quota"]
                for r in await pool.fetch(
                    "SELECT tenant_id, managed_token_quota FROM tenants"
                )
            }
            for record in await hosted_tenants.list_tenants(pool):
                quota = quotas.get(record.tenant_id)
                quota_txt = str(quota) if quota is not None else "unlimited"
                typer.echo(
                    f"{record.tenant_id}\t{record.status}\t{quota_txt}"
                    f"\t{record.display_name}"
                )
        finally:
            await pool.close()

    asyncio.run(_run())


@tenant_app.command("quota-set")
def tenant_quota_set(
    tenant_id: str = typer.Argument(...),
    tokens: str = typer.Argument(
        ..., help="Monthly managed-token quota, or 'none' for unlimited."
    ),
    max_concurrent_runs: str | None = typer.Option(
        None,
        "--max-concurrent-runs",
        help=(
            "Concurrent-run cap for this tenant (plan §5 Phase 4, §3 item "
            "10), or 'none' to fall back to the process-wide "
            "D3BS_TENANT_MAX_CONCURRENT_RUNS default. Omit to leave the "
            "tenant's current cap unchanged."
        ),
    ),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Set (or clear) the tenant's monthly managed-inference quota, and
    optionally its worker concurrency cap.

    The token quota gates ONLY the platform-credential path — BYO
    tenants are never blocked; applies from the next admission check.
    The concurrency cap gates ALL runs (BYO included) at claim time in
    the worker — see ``hosted/lease.py``'s ``claim_due_runs``.
    """
    if tokens.lower() == "none":
        quota: int | None = None
    else:
        try:
            quota = int(tokens)
        except ValueError:
            typer.secho("tokens must be an integer or 'none'", fg="red", err=True)
            raise typer.Exit(2) from None
        if quota < 0:
            typer.secho("tokens must be >= 0", fg="red", err=True)
            raise typer.Exit(2)

    set_cap = max_concurrent_runs is not None
    cap: int | None = None
    if set_cap and max_concurrent_runs.lower() != "none":  # type: ignore[union-attr]
        try:
            cap = int(max_concurrent_runs)  # type: ignore[arg-type]
        except ValueError:
            typer.secho(
                "--max-concurrent-runs must be an integer or 'none'",
                fg="red", err=True,
            )
            raise typer.Exit(2) from None
        if cap < 1:
            # A tenant that can never claim a run is never a useful
            # setting, only a confusing footgun — see core/config.py's
            # DEFAULT_TENANT_MAX_CONCURRENT_RUNS docstring.
            typer.secho("--max-concurrent-runs must be >= 1", fg="red", err=True)
            raise typer.Exit(2)

    async def _run() -> None:
        pool = await _tenant_pool(db_url)()
        try:
            updated = await pool.execute(
                "UPDATE tenants SET managed_token_quota = $2 WHERE tenant_id = $1",
                tenant_id,
                quota,
            )
            if updated == "UPDATE 0":
                typer.secho(f"unknown tenant {tenant_id!r}", fg="red", err=True)
                raise typer.Exit(1)
            label = "unlimited" if quota is None else f"{quota} tokens/month"
            typer.secho(f"{tenant_id}: managed quota -> {label}", fg="green")
            if set_cap:
                await pool.execute(
                    "UPDATE tenants SET max_concurrent_runs = $2 WHERE tenant_id = $1",
                    tenant_id,
                    cap,
                )
                cap_label = "process default" if cap is None else str(cap)
                typer.secho(
                    f"{tenant_id}: max concurrent runs -> {cap_label}", fg="green"
                )
        finally:
            await pool.close()

    asyncio.run(_run())


@tenant_app.command("key-issue")
def tenant_key_issue(
    tenant_id: str = typer.Argument(...),
    name: str = typer.Option("", "--name"),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            key = await hosted_tenants.issue_key(pool, tenant_id, name=name)
        finally:
            await pool.close()
        typer.echo(f"API key (shown once): {key.token}")

    asyncio.run(_run())


@tenant_app.command("key-revoke")
def tenant_key_revoke(
    key_id: str = typer.Argument(...),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            ok = await hosted_tenants.revoke_key(pool, key_id)
        finally:
            await pool.close()
        if not ok:
            typer.secho("no active key with that id", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=1)
        typer.secho("revoked", fg=typer.colors.GREEN)

    asyncio.run(_run())


def _tenant_set_status(tenant_id: str, db_url: str | None, status: str) -> None:
    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            ok = await hosted_tenants.set_status(pool, tenant_id, status)
        finally:
            await pool.close()
        if not ok:
            typer.secho(f"no tenant {tenant_id!r}", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=1)
        typer.secho(f"tenant {tenant_id} {status}", fg=typer.colors.GREEN)

    asyncio.run(_run())


@tenant_app.command("activate")
def tenant_activate(
    tenant_id: str = typer.Argument(..., help="Tenant slug, e.g. 'default'."),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Activate a suspended tenant.

    The seeded ``default`` tenant is created suspended with a random
    webhook token (M7) — run this once to use it for local dogfood.
    """
    _tenant_set_status(tenant_id, db_url, "active")


@tenant_app.command("suspend")
def tenant_suspend(
    tenant_id: str = typer.Argument(...),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Suspend a tenant — blocks its webhook ingress and API-key auth
    immediately (subject to the ~30s principal-cache SLA on already
    warm processes; see docs/hosted.md)."""
    _tenant_set_status(tenant_id, db_url, "suspended")


@tenant_app.command("cred-set")
def tenant_cred_set(
    tenant_id: str = typer.Argument(...),
    key: str = typer.Argument(..., help="e.g. github.token, llm.api_key, embeddings.base_url, webhook.github.secret"),
    value_env: str | None = typer.Option(
        None, "--value-env", help="Env var holding the value (else stdin). Never argv."
    ),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    master = _master_keys_or_exit()
    value = _read_secret_value(value_env)
    # Mirror of tenant_runtime's guard: per-tenant anthropic keys cannot
    # share a worker process (process-global env injection).
    if key == "llm.provider" and value == "anthropic":
        typer.secho(
            "llm.provider=anthropic is not supported in hosted mode "
            "(see docs/hosted.md); use openai-compatible",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2)
    # H4: this CLI is the other write path into the same tenant
    # credential store `PUT /api/connectors/{id}` writes to (see
    # api/connectors.py) — the base_url/url keys need the same outbound
    # URL policy check, strict/untrusted (the value is a tenant's
    # credential, entered here on their behalf, not the operator's own).
    _url_cred_keys = {"jira.url", "gitlab.url", "github.url", "llm.base_url", "embeddings.base_url"}
    if key in _url_cred_keys:
        from .core.urlpolicy import OutboundURLError, validate_outbound_url

        try:
            value = validate_outbound_url(
                value, purpose=key, trusted_operator_config=False
            )
        except OutboundURLError as exc:
            typer.secho(f"rejected: {exc}", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=2) from exc

    async def _run() -> None:
        from .hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            await store.set(tenant_id, key, value, accessor="cli")
        finally:
            await pool.close()
        typer.secho(f"stored {tenant_id}/{key}", fg=typer.colors.GREEN)

    asyncio.run(_run())


@tenant_app.command("cred-list")
def tenant_cred_list(
    tenant_id: str = typer.Argument(...),
    key_version: bool = typer.Option(
        False,
        "--key-version",
        help="Also show which D3BS_MASTER_KEYS position (0 = newest) each "
        "credential is encrypted under — 0 for everything means a "
        "`tenant reencrypt` is fully caught up.",
    ),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    master = _master_keys_or_exit()

    async def _run() -> None:
        from .hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            if key_version:
                rows = await pool.fetch(
                    "SELECT key, key_version FROM tenant_credentials"
                    " WHERE tenant_id = $1 ORDER BY key",
                    tenant_id,
                )
                for r in rows:
                    typer.echo(f"{r['key']}\tkey_version={r['key_version']}")
            else:
                for name in await store.list_keys(tenant_id):
                    typer.echo(name)
        finally:
            await pool.close()

    asyncio.run(_run())


@tenant_app.command("cred-delete")
def tenant_cred_delete(
    tenant_id: str = typer.Argument(...),
    key: str = typer.Argument(...),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    master = _master_keys_or_exit()

    async def _run() -> None:
        from .hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            await store.delete(tenant_id, key, accessor="cli")
        finally:
            await pool.close()
        typer.secho(f"deleted {tenant_id}/{key}", fg=typer.colors.GREEN)

    asyncio.run(_run())


@tenant_app.command("reencrypt")
def tenant_reencrypt(
    tenant: str | None = typer.Option(
        None, "--tenant", help="Limit to one tenant (default: every tenant)."
    ),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Rewrite every stored credential under the newest key in
    D3BS_MASTER_KEYS. Run this after adding a new key to the FRONT of
    D3BS_MASTER_KEYS and deploying it; only remove an old key from the
    list once this reports 0 rows left under it (see docs/hosted.md's
    key-rotation runbook)."""
    master = _master_keys_or_exit()

    async def _run() -> None:
        from .hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            counts = await store.reencrypt(tenant)
        finally:
            await pool.close()
        typer.secho(
            f"checked {counts['checked']} row(s), rewrote {counts['rewritten']}"
            " under the newest key",
            fg=typer.colors.GREEN,
        )

    asyncio.run(_run())


@tenant_app.command("audit-prune")
def tenant_audit_prune(
    older_than: str = typer.Option(
        "90d", "--older-than", help="Age threshold, e.g. '90d' (days only)."
    ),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    """Delete credential_access_audit rows older than the threshold —
    the table has no built-in retention and grows one row per
    credential touch (including misses) forever otherwise."""
    if not older_than.endswith("d") or not older_than[:-1].isdigit():
        typer.secho("--older-than must look like '90d' (days)", fg="red", err=True)
        raise typer.Exit(code=2)
    days = int(older_than[:-1])

    async def _run() -> None:
        from .hosted.secrets import prune_audit

        pool = await _tenant_pool(db_url)()
        try:
            deleted = await prune_audit(pool, days)
        finally:
            await pool.close()
        typer.secho(f"deleted {deleted} audit row(s) older than {older_than}", fg="green")

    asyncio.run(_run())


@tenant_app.command("webhook-url")
def tenant_webhook_url(
    tenant_id: str = typer.Argument(...),
    provider: str = typer.Option("github", "--provider"),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from .hosted import tenants as hosted_tenants

        pool = await _tenant_pool(db_url)()
        try:
            records = await hosted_tenants.list_tenants(pool)
        finally:
            await pool.close()
        for record in records:
            if record.tenant_id == tenant_id:
                typer.echo(f"/webhooks/{provider}/{record.webhook_token}")
                return
        typer.secho("unknown tenant", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
#  `d3bs web` — the web API (Phase 4)
# ---------------------------------------------------------------------------


def _web_token_lines(
    *, token: str, token_file: Path, show_token: bool, token_existed: bool
) -> list[str]:
    """Startup lines describing the bearer token.

    The token value itself is never echoed to stdout/logs except:
      - the very first time it's generated (first-run UX — there's no
        other way for the operator to learn it yet), or
      - when the operator explicitly passes ``--show-token``.
    Otherwise only the token file path is printed; the file is 0600 and
    the operator can read it directly, or re-run with ``--show-token``.

    PR 5.6: every call also gets one line pointing at named, individually
    revocable tokens (`d3bs token create`) — the bootstrap token above is
    still the credential of last resort (delete the file to rotate), but
    sharing IT with a second caller (CI, another machine) is no longer
    the only option.
    """
    if show_token or not token_existed:
        lines = [
            f"API token (Authorization: Bearer ...): {token}",
            f"token file: {token_file}",
        ]
    else:
        lines = [
            f"token file: {token_file}",
            "hint: pass --show-token to print the token value here.",
        ]
    lines.append(
        "named tokens: `d3bs token create <label>` — a labelled, "
        "individually revocable token for a second caller (see docs/web.md)."
    )
    return lines


@app.command()
def web(
    host: str = typer.Option("127.0.0.1", "--host", help="Bind address."),
    port: int = typer.Option(8787, "--port", envvar="D3BS_WEB_PORT", help="TCP port."),
    db: Path | None = typer.Option(None, "--db", help="Workflow DB path (default: state dir)."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to config YAML."),
    overrides_dir: Path | None = typer.Option(None, "--overrides", help="Agent overrides directory."),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
    show_token: bool = typer.Option(
        False,
        "--show-token",
        help="Print the bearer token value to stdout. Otherwise only the "
        "token file path is printed (the value still prints automatically "
        "the first time the token is generated).",
    ),
) -> None:
    """Serve the d3bs web API (engine + scheduler in-process).

    This process is the single writer of the workflow DB: it runs its own
    wake scheduler. Don't run `d3bs workflow watch` (or a second
    `d3bs web`) alongside it.
    """
    _setup_logging(verbose, log_format)
    import fcntl

    import uvicorn

    from .api import create_app
    from .api.auth import load_or_create_token, token_path
    from .core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    lock_file = lock_path.open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        typer.secho(
            f"another `d3bs web` instance holds {lock_path} — refusing to start "
            "(two writers would race the workflow DB).",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2) from None

    token_existed = token_path().is_file()
    token = load_or_create_token()
    api_app = create_app(
        config_path=config_path, db_path=db, overrides_dir=overrides_dir, token=token
    )
    typer.secho(f"d3bs web API on http://{host}:{port}", fg=typer.colors.GREEN)
    for line in _web_token_lines(
        token=token, token_file=token_path(), show_token=show_token, token_existed=token_existed
    ):
        typer.echo(line)
    typer.echo("note: this process runs the wake scheduler — don't run `d3bs workflow watch` alongside it.")

    uv_config = uvicorn.Config(api_app, host=host, port=port, log_config=None)
    server = uvicorn.Server(uv_config)
    try:
        asyncio.run(server.serve())
    finally:
        lock_file.close()


# ---------------------------------------------------------------------------
#  `d3bs token` — named, revocable bearer tokens for `d3bs web` (PR 5.6)
#
#  Works entirely offline against the token sqlite file (`api/tokens.py`,
#  a separate 0600 file next to `workflows.db`/`web_token` — WAL mode,
#  tiny writes) — no need for `d3bs web` to be running. If it IS running,
#  it sees the change on its NEXT request: it isn't holding this file
#  open with any cache to invalidate (unlike the serve-mode principal
#  cache — see api/auth.py), so there's nothing to refuse here.
# ---------------------------------------------------------------------------

token_app = typer.Typer(
    help="Manage named bearer tokens for `d3bs web` (works offline, without "
    "the server running)."
)
app.add_typer(token_app, name="token")


@token_app.command("create")
def token_create(
    label: str = typer.Argument(
        ..., help="A short name for this token, e.g. 'ci' or 'laptop'."
    ),
) -> None:
    """Create a new named token and print it once — it is never stored
    or shown again."""
    from .api.tokens import DuplicateLabelError, InvalidLabelError, TokenStore

    store = TokenStore()
    try:
        row, plaintext = store.create(label)
    except (InvalidLabelError, DuplicateLabelError) as exc:
        typer.secho(str(exc), fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from None
    finally:
        store.close()
    typer.secho(f"token: {plaintext}", fg=typer.colors.GREEN)
    typer.echo(f"id: {row.id}  label: {row.label}")
    typer.echo(
        "this value is shown once — store it now. If `d3bs web` is "
        "running, it accepts this token starting with its next request."
    )


@token_app.command("list")
def token_list() -> None:
    """List named tokens (no secrets — hashes and labels only)."""
    from .api.tokens import TokenStore

    store = TokenStore()
    try:
        rows = store.list()
    finally:
        store.close()
    if not rows:
        typer.echo("no named tokens yet — create one with `d3bs token create <label>`.")
        return
    typer.echo(f"{'ID':<10} {'LABEL':<24} {'CREATED':<26} {'LAST USED':<26} STATUS")
    for row in rows:
        status = "revoked" if row.revoked_at else "active"
        typer.echo(
            f"{row.id:<10} {row.label:<24} {row.created_at:<26} "
            f"{(row.last_used_at or '-'):<26} {status}"
        )


@token_app.command("revoke")
def token_revoke(
    id_or_label: str = typer.Argument(..., help="Token id (from `d3bs token list`) or label."),
) -> None:
    """Revoke a token by id or label. Takes effect on the server's next request."""
    from .api.tokens import TokenStore

    store = TokenStore()
    try:
        revoked = store.revoke(id_or_label)
    finally:
        store.close()
    if not revoked:
        typer.secho(
            f"no active token matching {id_or_label!r}", fg=typer.colors.RED, err=True
        )
        raise typer.Exit(code=1)
    typer.secho(f"revoked {id_or_label!r}.", fg=typer.colors.GREEN)


# ---------------------------------------------------------------------------
#  `d3bs daemon` — background webhook server
# ---------------------------------------------------------------------------

daemon_app = typer.Typer(help="Run d3bs as a background webhook server.")
app.add_typer(daemon_app, name="daemon", hidden=True)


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
    from .daemon import run_daemon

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

# ---------------------------------------------------------------------------
#  `d3bs cache` — inspect and reclaim disk used by the on-disk caches
# ---------------------------------------------------------------------------

cache_app = typer.Typer(help="Inspect and clean the d3bs cache (clone/profile/context tiers).")
app.add_typer(cache_app, name="cache")


def _format_bytes(n: int) -> str:
    """Render byte count as human-friendly string (1.2 GB / 234 MB / 8 KB)."""
    units = ["B", "KB", "MB", "GB", "TB"]
    val = float(n)
    i = 0
    while val >= 1024 and i < len(units) - 1:
        val /= 1024
        i += 1
    return f"{val:,.1f} {units[i]}"


@cache_app.command("status")
def cache_status(
    cache_root: Path | None = typer.Option(
        None,
        "--cache-root",
        help="Override the cache root path (defaults to $XDG_CACHE_HOME/d3bs or ~/.cache/d3bs).",
        envvar="D3BS_CACHE_ROOT",
    ),
) -> None:
    """Show cache size and entry counts per tier."""
    from .core.cache.gc import measure_cache

    stats = measure_cache(cache_root_override=cache_root)
    typer.echo(
        f"  clones    {stats.clones_entries:>4} entries   {_format_bytes(stats.clones_bytes):>10}"
    )
    typer.echo(
        f"  profiles  {stats.profiles_entries:>4} entries   {_format_bytes(stats.profiles_bytes):>10}"
    )
    typer.echo(
        f"  contexts  {stats.contexts_entries:>4} entries   {_format_bytes(stats.contexts_bytes):>10}"
    )
    typer.echo(
        "  ────────────────────────────────────────"
    )
    typer.echo(
        f"  total     {stats.total_entries:>4} entries   {_format_bytes(stats.total_bytes):>10}"
    )


@cache_app.command("clean")
def cache_clean(
    older_than: str | None = typer.Option(
        None,
        "--older-than",
        help="Delete only entries older than this (e.g. 30d, 12h, 1w). Omit to delete ALL entries.",
    ),
    tiers: str | None = typer.Option(
        None,
        "--tiers",
        help="Comma-separated subset: clones,profiles,contexts. Default: all three.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        "-n",
        help="Walk the cache and report what would be deleted; touch nothing.",
    ),
    force: bool = typer.Option(
        False,
        "--force",
        "-f",
        help="Skip the confirmation prompt for the all-tiers blast.",
    ),
    cache_root: Path | None = typer.Option(
        None, "--cache-root", envvar="D3BS_CACHE_ROOT"
    ),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", help="Log output format: text (default) or json.", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Reclaim disk used by the on-disk caches.

    Examples
    --------

    \b
      d3bs cache clean --older-than 30d        # tidy: drop stale entries
      d3bs cache clean --dry-run               # preview a full wipe
      d3bs cache clean --tiers contexts -f     # nuke only Tier-3 (no prompt)
      d3bs cache clean -f                      # nuke everything (no prompt)
    """
    from .core.cache.gc import clean_cache, parse_duration

    _setup_logging(verbose, log_format)

    if older_than:
        try:
            cutoff = parse_duration(older_than)
        except ValueError as e:
            typer.secho(f"--older-than: {e}", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=2) from e
        policy: str = "older-than"
    else:
        cutoff = None
        policy = "all"

    selected_tiers = (
        [t.strip() for t in tiers.split(",") if t.strip()] if tiers else None
    )

    # Confirm before nuking everything (dry-run skips the prompt).
    if policy == "all" and not dry_run and not force:
        typer.secho(
            "About to delete EVERY cache entry "
            f"({'all tiers' if not selected_tiers else ', '.join(selected_tiers)}). "
            "Pass --older-than for incremental cleanup, --dry-run to preview, "
            "or -f to skip this prompt.",
            fg=typer.colors.YELLOW,
        )
        if not typer.confirm("Continue?"):
            typer.echo("Aborted.")
            raise typer.Exit(code=1)

    report = asyncio.run(
        clean_cache(
            policy=policy,  # type: ignore[arg-type]
            older_than_seconds=cutoff,
            tiers=selected_tiers,
            cache_root_override=cache_root,
            dry_run=dry_run,
        )
    )

    prefix = "would free" if dry_run else "freed"
    typer.echo(
        f"  {prefix} {_format_bytes(report.bytes_freed)} "
        f"across {report.entries_removed} entries"
    )
    for s in report.skipped:
        typer.secho(f"  skipped: {s}", fg=typer.colors.YELLOW, err=True)


# ---------------------------------------------------------------------------
#  `d3bs init` — interactive bootstrap for new installations
# ---------------------------------------------------------------------------


@app.command()
def init(
    skip_auth: bool = typer.Option(
        False,
        "--skip-auth",
        help="Skip the interactive auth login step. Use when credentials are "
        "already in the keyring or when running in a non-interactive setup.",
    ),
    skip_build: bool = typer.Option(
        False,
        "--skip-build",
        help="Skip the sandbox image build. Use if you've already built "
        "d3bs-sandbox:latest or if you want to use a different image.",
    ),
    skip_smoke: bool = typer.Option(
        False,
        "--skip-smoke",
        help="Skip the post-build sandbox smoke test.",
    ),
    image_tag: str = typer.Option(
        "d3bs-sandbox:latest",
        "--tag",
        help="Tag for the sandbox image being built.",
    ),
    non_interactive: bool = typer.Option(
        False,
        "--non-interactive",
        help="Don't prompt; only run steps whose inputs are present in env "
        "vars. Suitable for CI / automated provisioning.",
    ),
) -> None:
    """One-shot interactive bootstrap for new d3bs installations.

    Walks through:
      1. Prereq checks (Python, Docker daemon, git)
      2. Authentication (Jira + GitLab + Anthropic) into the OS keyring
      3. Sandbox image build (extracts the bundled Dockerfile, runs `docker build`)
      4. Sandbox smoke test (start, exec git/python/node, destroy)

    Each step is independently skippable. Re-runnable safely — finished
    steps are detected and skipped automatically (existing keyring entries,
    existing image tag).
    """
    import asyncio as _asyncio

    from .init_flow import (
        build_sandbox_image,
        get_image_digest,
        run_prereq_checks,
        smoke_test_sandbox,
        stored_provider_status,
    )

    typer.echo("")
    typer.secho(
        "  ╔══════════════════════════════════════════════════╗",
        fg=typer.colors.CYAN,
    )
    typer.secho(
        "  ║         d3bs initial setup                       ║",
        fg=typer.colors.CYAN,
    )
    typer.secho(
        "  ╚══════════════════════════════════════════════════╝",
        fg=typer.colors.CYAN,
    )
    typer.echo("")

    # ----- Step 1 / 4 — prereqs ------------------------------------------
    typer.secho("  Step 1/4  Check prerequisites", bold=True)
    prereq_results = run_prereq_checks()
    any_prereq_failed = False
    for r in prereq_results:
        if r.ok:
            typer.secho(f"    ✓ {r.message}", fg=typer.colors.GREEN)
        else:
            typer.secho(f"    ✗ {r.message}", fg=typer.colors.RED)
            any_prereq_failed = True
    if any_prereq_failed:
        typer.secho(
            "\n  Prerequisites missing; fix the items above and re-run `d3bs init`.",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=1)
    typer.echo("")

    # ----- Step 2 / 4 — auth login --------------------------------------
    typer.secho("  Step 2/4  Authentication", bold=True)
    if skip_auth:
        typer.secho("    (skipped via --skip-auth)", fg=typer.colors.YELLOW)
    else:
        existing = stored_provider_status()
        already_auth = all(existing.values())
        if already_auth and not non_interactive:
            typer.echo(
                "    All providers already in the OS keyring. "
                "Run `d3bs auth login --force` later if you need to refresh."
            )
        elif non_interactive:
            typer.secho(
                "    (--non-interactive: skipping auth; run `d3bs auth login` separately)",
                fg=typer.colors.YELLOW,
            )
        else:
            typer.echo(
                "    Configure your provider credentials. Press Ctrl-C "
                "to skip any provider you don't use."
            )
            try:
                # Defer to the existing auth_login command. Calling the
                # decorated function directly works even though Typer wraps
                # it — Typer uses the underlying function as the body.
                from .cli import login as _login

                _login(
                    jira_only=False,
                    gitlab_only=False,
                    anthropic_only=False,
                    jira_url=None,
                    jira_email=None,
                    jira_auth=None,
                    jira_token=None,
                    gitlab_url=None,
                    gitlab_token=None,
                    anthropic_key=None,
                    show_input=False,
                )
            except Exception as e:
                typer.secho(
                    f"    ✗ auth login failed: {e}", fg=typer.colors.RED, err=True
                )
                # Don't bail — user may want to continue with image build
                # and run auth login manually later.
    typer.echo("")

    # ----- Step 3 / 4 — sandbox image build -----------------------------
    typer.secho("  Step 3/4  Sandbox image", bold=True)
    if skip_build:
        typer.secho("    (skipped via --skip-build)", fg=typer.colors.YELLOW)
        digest = None
    else:
        # Check whether the image already exists. If yes and the user
        # didn't pass --force, skip.
        try:
            existing_check = subprocess.run(
                ["docker", "image", "inspect", image_tag],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            if existing_check.returncode == 0:
                typer.secho(
                    f"    ✓ {image_tag} already built; reusing.",
                    fg=typer.colors.GREEN,
                )
                build_result_ok = True
            else:
                typer.echo(f"    Building {image_tag} (~5 min, ~600 MB)...")

                def _print(line: str) -> None:
                    # Show only the high-signal lines from the docker build
                    # output; full log too noisy for an interactive flow.
                    if line.startswith(("#", "Step ", " --->")) or "ERROR" in line:
                        typer.echo(f"      {line}")

                result = build_sandbox_image(
                    tag=image_tag, on_progress=_print
                )
                if result.ok:
                    typer.secho(
                        f"    ✓ {result.message}", fg=typer.colors.GREEN
                    )
                    build_result_ok = True
                else:
                    typer.secho(
                        f"    ✗ {result.message}",
                        fg=typer.colors.RED,
                        err=True,
                    )
                    build_result_ok = False
        except (OSError, subprocess.TimeoutExpired) as e:
            typer.secho(
                f"    ✗ docker inspect failed: {e}", fg=typer.colors.RED, err=True
            )
            build_result_ok = False

        digest = get_image_digest(image_tag) if build_result_ok else None
        if digest:
            typer.echo(f"      digest: {digest}")
            typer.echo(
                "      Tip: pin this in production via "
                "`D3BS_SANDBOX_IMAGE_DIGEST` for supply-chain safety."
            )

        if not build_result_ok:
            raise typer.Exit(code=1)
    typer.echo("")

    # ----- Step 4 / 4 — smoke test --------------------------------------
    typer.secho("  Step 4/4  Sandbox smoke test", bold=True)
    if skip_smoke or skip_build:
        typer.secho(
            "    (skipped — pass without --skip-smoke and --skip-build to run)",
            fg=typer.colors.YELLOW,
        )
    else:
        typer.echo("    Launching sandbox, exec'ing tool versions, destroying...")
        smoke_result = _asyncio.run(smoke_test_sandbox(image=image_tag))
        if smoke_result.ok:
            typer.secho(f"    ✓ {smoke_result.message}", fg=typer.colors.GREEN)
        else:
            typer.secho(
                f"    ✗ {smoke_result.message}",
                fg=typer.colors.RED,
                err=True,
            )
            raise typer.Exit(code=1)

    # ----- Done ----------------------------------------------------------
    typer.echo("")
    typer.secho(
        "  ╔══════════════════════════════════════════════════╗",
        fg=typer.colors.GREEN,
    )
    typer.secho(
        "  ║   Ready!                                         ║",
        fg=typer.colors.GREEN,
    )
    typer.secho(
        "  ╚══════════════════════════════════════════════════╝",
        fg=typer.colors.GREEN,
    )
    typer.echo("")
    typer.echo("  Try:")
    typer.echo("    d3bs web  (graph workflows — the supported path)")
    typer.echo(
        "    d3bs workflow run ticket_to_mr --input ticket_id=PROJ-123 "
        "--input repo_host=gitlab.example.com --input repo_path=team/app"
    )
    typer.echo("    d3bs legacy solve PROJ-123 --repo team/app  (deprecated, removed in v0.3)")
    typer.echo("")
    typer.echo("  For deployment: see docs/deployment.md")
    typer.echo("")


if __name__ == "__main__":
    app()


# ----------------------------------------------------------------------------
#  `d3bs workflow` — graph workflow engine (platform Phase 1)
# ----------------------------------------------------------------------------

workflow_app = typer.Typer(help="Run and manage graph workflows (durable, resumable).")
app.add_typer(workflow_app, name="workflow")


def _workflow_exit_code(status: str) -> int:
    # Same convention as `solve`: 0 ok, 10 escalated, 1 failed. A parked
    # run is healthy (it is waiting on a timer), so it exits 0 too.
    if status in ("done", "parked"):
        return 0
    if status == "escalated":
        return 10
    return 1


def _parse_inputs(pairs: list[str]) -> dict:
    import json as _json

    out: dict = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise typer.BadParameter(
                f"--input expects key=value, got {pair!r}"
            )
        try:
            out[key] = _json.loads(value)
        except ValueError:
            out[key] = value
    return out


def _build_workflow_runtime(config_path: Path | None, db: Path | None, overrides_dir: Path | None):
    from .workflow_runtime import build_runtime, resolve_config_lenient

    config = resolve_config_lenient(config_path=config_path)
    return build_runtime(config, db_path=db, overrides_dir=overrides_dir)


def _acquire_web_lock_or_exit(*, holder: str):
    """Take the same non-blocking flock `d3bs web` holds on the workflow
    DB directory (see ``web()`` above, ``cli.py:~1386``), refusing with a
    clear pointer when `d3bs web` already owns it (H10): `d3bs web` runs
    its own in-process wake scheduler, so a second writer driving resumes
    against the same SQLite file races it. Returns the open lock file —
    caller closes it (or lets process exit do so) to release.
    """
    import fcntl

    from .core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    lock_file = lock_path.open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock_file.close()
        typer.secho(
            f"`d3bs web` holds {lock_path} — refusing to start {holder} "
            "alongside it (two writers would race the workflow DB; `d3bs web` "
            "already runs its own wake scheduler).",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2) from None
    return lock_file


def _web_lock_is_held() -> bool:
    """Non-blocking, non-destructive probe of the SAME flock `d3bs web`
    holds (H10/Decision 22): open a fresh fd on the lock path and try
    to take it — success (then immediately release) means nobody else
    holds it; ``OSError`` means `d3bs web` (or another lock holder) is
    live. Mirrors `_acquire_web_lock_or_exit`'s own open-and-lock
    pattern but never keeps the lock or exits — callers branch on the
    result instead."""
    import fcntl

    from .core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    if not lock_path.exists():
        return False
    with lock_path.open("w") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        fcntl.flock(lock_file, fcntl.LOCK_UN)
    return False


async def _cancel_via_api(run_id: str) -> int:
    """`d3bs web` holds the SQLite file — go through its API instead of
    racing it as a second writer (H10/Decision 22), the same way the
    UI's cancel button will. Reads the bearer token the same way `web()`
    writes it (`api.auth.token_path`); never creates one (that is
    `d3bs web`'s job on its own first start)."""
    import httpx

    from .api.auth import token_path

    token_file = token_path()
    if not token_file.is_file():
        typer.secho(
            f"no API token found at {token_file} (is `d3bs web` running?)",
            fg=typer.colors.RED, err=True,
        )
        return 2
    token = token_file.read_text().strip()
    port = int(os.environ.get("D3BS_WEB_PORT", "8787"))
    url = f"http://127.0.0.1:{port}/api/runs/{run_id}/cancel"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, headers={"Authorization": f"Bearer {token}"})
    except httpx.HTTPError as e:
        typer.secho(f"could not reach `d3bs web` at {url}: {e}", fg=typer.colors.RED, err=True)
        return 2
    if resp.status_code == 404:
        typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
        return 1
    if resp.status_code == 409:
        detail = resp.json().get("detail", "run is terminal; cannot cancel")
        typer.secho(str(detail), fg=typer.colors.RED, err=True)
        return 1
    if resp.status_code not in (200, 202):
        typer.secho(f"cancel failed: {resp.status_code} {resp.text}", fg=typer.colors.RED, err=True)
        return 1
    typer.echo(f"status: {resp.json().get('status')}")
    return 0


@workflow_app.command("list")
def workflow_list() -> None:
    """List built-in workflow documents."""
    from .core.workflow.schema import load_workflow
    from .workflows import BUILTIN_WORKFLOWS

    for name in sorted(BUILTIN_WORKFLOWS):
        doc = load_workflow(name)
        typer.echo(f"  {name:20} — {doc.description.strip().splitlines()[0] if doc.description else ''}")
        typer.echo(
            f"  {'':20}   {len(doc.nodes)} nodes, {len(doc.edges)} edges, "
            f"limits: {doc.limits.max_node_executions} execs / "
            f"{doc.limits.max_duration} / {doc.limits.max_llm_calls} LLM calls"
        )


@workflow_app.command("run")
def workflow_run(
    name_or_path: str = typer.Argument(..., help="Builtin workflow name or a YAML file path."),
    inputs: list[str] = typer.Option(
        [], "--input", "-i", help="Trigger input as key=value (repeatable; value parsed as JSON when possible)."
    ),
    db: Path | None = typer.Option(None, "--db", help="Workflow state DB path (default: ~/.local/state/d3bs/workflows.db)."),
    config_path: Path | None = typer.Option(None, "--config", help="Explicit YAML config path."),
    overrides_dir: Path | None = typer.Option(None, "--overrides", help="Directory with agents/*.yaml overlays."),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Start a workflow run and drive it until it finishes or parks."""
    _setup_logging(verbose, log_format)
    from .core.config import ConfigError

    async def run() -> int:
        from .core.workflow.schema import WorkflowValidationError, load_workflow, load_workflow_yaml

        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            candidate = Path(name_or_path)
            if candidate.suffix in (".yaml", ".yml") or candidate.exists():
                doc = load_workflow_yaml(candidate)
            else:
                doc = load_workflow(name_or_path)
        except WorkflowValidationError as e:
            typer.secho(f"workflow error: {e}", fg=typer.colors.RED, err=True)
            await runtime.aclose()
            return 2
        try:
            from .core.workflow.engine import WorkflowEngineError

            try:
                run_id = await runtime.engine.start_run(doc, _parse_inputs(inputs))
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 2
            typer.echo(f"run: {run_id}")
            handle = await runtime.engine.execute(run_id)
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            if handle.status == "parked":
                wake = handle.wake_at.isoformat() if handle.wake_at else "?"
                typer.echo(f"parked until {wake} — `d3bs workflow watch` will resume it")
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("resume")
def workflow_resume(
    run_id: str = typer.Argument(...),
    force: bool = typer.Option(False, "--force", help="Fire pending timers immediately."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Resume a parked or crashed run from its durable state."""
    _setup_logging(verbose, log_format)
    from .core.config import ConfigError

    async def run() -> int:
        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            from .core.workflow.engine import WorkflowEngineError

            try:
                handle = await runtime.engine.resume(run_id, force=force)
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("input")
def workflow_input(
    run_id: str = typer.Argument(...),
    decision: str = typer.Option(..., "--decision", help="The chosen option (must match the waiting node's choices)."),
    node: str | None = typer.Option(None, "--node", help="Target node id (required only when more than one node is waiting)."),
    comment: str | None = typer.Option(None, "--comment", help="Optional free-text comment, up to 4000 chars."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Submit a decision to a waiting human/approval node and resume the run.

    `d3bs web` is the single writer while it is up (H10) — same guard
    `workflow resume` relies on `d3bs web`'s own driving of the run for;
    this command touches the SQLite file directly, so it refuses to run
    alongside `d3bs web` rather than race it as a second writer.
    """
    _setup_logging(verbose, log_format)
    if _web_lock_is_held():
        typer.secho(
            "`d3bs web` holds the workflow DB — submit input via its API "
            "instead (POST /api/runs/{run_id}/input)",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    from .core.config import ConfigError

    async def run() -> int:
        from datetime import UTC, datetime

        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            run_row = await runtime.store.get_run(run_id)
            if run_row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            if run_row.status in ("done", "failed", "escalated", "cancelled"):
                typer.secho(
                    f"run is terminal ({run_row.status}); cannot submit input",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            if run_row.status != "parked":
                typer.secho(
                    f"run is not parked ({run_row.status}); no waiting human node",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            waiting = await runtime.store.waiting_inputs(run_id)
            if not waiting:
                typer.secho(
                    f"run {run_id} has no human node waiting for input",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            if node is not None:
                match = next((w for w in waiting if w.node_id == node), None)
                if match is None:
                    typer.secho(
                        f"node {node!r} is not waiting for input", fg=typer.colors.RED, err=True
                    )
                    return 1
            elif len(waiting) > 1:
                ids = sorted({w.node_id for w in waiting})
                typer.secho(
                    f"multiple nodes waiting {ids}; use --node to disambiguate",
                    fg=typer.colors.RED, err=True,
                )
                return 2
            else:
                match = waiting[0]
            choices = list(match.outputs.get("choices") or [])
            if choices and decision not in choices:
                typer.secho(
                    f"decision {decision!r} is not one of {choices}",
                    fg=typer.colors.RED, err=True,
                )
                return 2
            payload: dict[str, Any] = {
                "decision": decision,
                "submitted_by": "cli",
                "submitted_at": datetime.now(UTC).isoformat(),
            }
            if comment is not None:
                payload["comment"] = comment
            updated = await runtime.store.submit_node_input(run_id, match.node_id, payload)
            if updated is None:
                typer.secho(
                    "could not record the decision (run no longer parked, or "
                    "the gate was already decided)",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            from .core.workflow.engine import WorkflowEngineError

            try:
                handle = await runtime.engine.resume(run_id)
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("cancel")
def workflow_cancel(
    run_id: str = typer.Argument(...),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Request cancellation of a running or parked run (review §3 item
    1). If `d3bs web` holds `web.lock`, this goes through its API
    instead of touching the SQLite file directly — the API is the
    single writer while it is up."""

    async def run() -> int:
        if _web_lock_is_held():
            return await _cancel_via_api(run_id)
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            row = await store.get_run(run_id)
            if row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            if row.status in ("done", "failed", "escalated", "cancelled"):
                typer.secho(
                    f"run is terminal ({row.status}); cannot cancel",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            new_status = await store.request_cancel(run_id, reason="cancelled:cli")
            if new_status is None:
                typer.secho("run is terminal; cannot cancel", fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {new_status}")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("status")
def workflow_status(
    run_id: str = typer.Argument(None),
    db: Path | None = typer.Option(None, "--db"),
    limit: int = typer.Option(20, "--limit"),
) -> None:
    """Show recent runs, or one run's node executions."""

    async def run() -> int:
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            if run_id is None:
                runs = await store.list_runs(limit=limit)
                if not runs:
                    typer.echo("no workflow runs recorded")
                    return 0
                for r in runs:
                    wake = f"  wake {r.wake_at.isoformat()}" if r.wake_at else ""
                    waits = ""
                    if r.status == "parked":
                        n = len(await store.waiting_inputs(r.run_id))
                        if n:
                            waits = f"  waiting {n}"
                    typer.echo(
                        f"  {r.run_id}  {r.workflow_name:16} {r.status:10}"
                        f" updated {r.updated_at.isoformat()}{wake}{waits}"
                    )
                return 0
            row = await store.get_run(run_id)
            if row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            reason = f" ({row.status_reason})" if row.status_reason else ""
            typer.echo(f"{row.workflow_name} — {row.status}{reason}")
            for e in await store.list_executions(run_id):
                err = f"  err: {e.error}" if e.error else ""
                typer.echo(f"  #{e.seq:3} {e.node_id:20} {e.status:9} attempt {e.attempt}{err}")
            if row.status == "parked":
                for w in await store.waiting_inputs(run_id):
                    choices = ", ".join(w.outputs.get("choices") or [])
                    wake = f"  timeout {w.wake_at.isoformat()}" if w.wake_at else ""
                    prompt = w.outputs.get("prompt")
                    typer.echo(
                        f"  waiting: {w.node_id} — choices: {choices}{wake}"
                    )
                    if prompt:
                        typer.echo(f"    prompt: {prompt}")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("revisions")
def workflow_revisions(
    name: str = typer.Argument(..., help="Stored workflow name."),
    db: Path | None = typer.Option(None, "--db"),
    limit: int = typer.Option(50, "--limit"),
) -> None:
    """List a stored workflow's saved revisions, newest first."""

    async def run() -> int:
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            if await store.get_workflow(name) is None:
                typer.secho(f"unknown workflow {name!r}", fg=typer.colors.RED, err=True)
                return 1
            revisions = await store.list_revisions(name, limit=limit)
            if not revisions:
                typer.echo("no revisions recorded")
                return 0
            for r in revisions:
                by = f"  by {r.created_by}" if r.created_by else ""
                msg = f"  {r.message}" if r.message else ""
                typer.echo(
                    f"  rev {r.rev:4}  {r.created_at.isoformat()}"
                    f"  {r.size_bytes}b{by}{msg}"
                )
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("revision-show")
def workflow_revision_show(
    name: str = typer.Argument(..., help="Stored workflow name."),
    rev: int = typer.Argument(..., help="Revision number."),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Print one stored workflow revision's YAML."""

    async def run() -> int:
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            revision = await store.get_revision(name, rev)
            if revision is None:
                typer.secho(
                    f"unknown revision {rev} for workflow {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            typer.echo(revision.yaml)
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("restore")
def workflow_restore(
    name: str = typer.Argument(..., help="Stored workflow name."),
    rev: int = typer.Argument(..., help="Revision number to restore."),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Restore a stored workflow to an earlier revision (re-validated
    first; a revision that no longer validates is refused and nothing
    is written — same contract as the web API's restore endpoint)."""

    async def run() -> int:
        import yaml as _pyyaml

        from .core.workflow.schema import WorkflowValidationError, load_workflow_doc
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            revision = await store.get_revision(name, rev)
            if revision is None or revision.yaml is None:
                typer.secho(
                    f"unknown revision {rev} for workflow {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            yaml_text = revision.yaml
            try:
                raw = _pyyaml.safe_load(yaml_text)
                doc = load_workflow_doc(raw if isinstance(raw, dict) else {})
            except (WorkflowValidationError, _pyyaml.YAMLError) as e:
                typer.secho(f"rev {rev} no longer validates: {e}", fg=typer.colors.RED, err=True)
                return 1
            if doc.workflow != name:
                typer.secho(
                    f"rev {rev}'s document field workflow: {doc.workflow!r} does"
                    f" not match {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            new_rev = await store.put_workflow(
                name, yaml_text, created_by="cli", message=f"restore of rev {rev}"
            )
            typer.echo(f"restored {name} to rev {rev} (new rev {new_rev})")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("schedules")
def workflow_schedules(
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """List `schedule` trigger bindings (PR 5.2): name, cron, tz, next
    fire, last fire, last run id. `d3bs workflow watch` (or `d3bs web`)
    is what actually fires them — this only shows the projection."""

    async def run() -> int:
        from .core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            schedules = await store.list_schedules()
            if not schedules:
                typer.echo("no schedule trigger bindings")
                return 0
            for s in schedules:
                next_fire = s.next_fire_at.isoformat() if s.next_fire_at else "-"
                last_fire = s.last_fired_at.isoformat() if s.last_fired_at else "-"
                last_run = s.last_run_id or "-"
                typer.echo(
                    f"  {s.workflow_name:20} {s.cron:16} {s.timezone:20}"
                    f" next {next_fire:26} last {last_fire:26} run {last_run}"
                )
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("watch")
def workflow_watch(
    interval: str = typer.Option("30s", "--interval", help="Poll interval (e.g. 30s, 2m)."),
    once: bool = typer.Option(False, "--once", help="Run a single tick and exit."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Foreground scheduler: wake due parked runs AND fire due
    `schedule` (cron) trigger bindings until interrupted — see `d3bs
    workflow schedules` for the current binding list."""
    _setup_logging(verbose, log_format)
    from .core.config import ConfigError

    async def run() -> int:
        from .core.workflow.scheduler import WakeScheduler
        from .core.workflow.schema import parse_duration

        try:
            seconds = parse_duration(interval)
        except ValueError as e:
            typer.secho(str(e), fg=typer.colors.RED, err=True)
            return 2
        # H10: refuse to run alongside `d3bs web`, which drives its own
        # wake scheduler in-process — two writers resuming the same
        # SQLite-backed runs race each other (this command previously
        # took no lock at all).
        lock_file = _acquire_web_lock_or_exit(holder="`d3bs workflow watch`")
        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            lock_file.close()
            return 2
        scheduler = WakeScheduler(
            store=runtime.store, engine=runtime.engine, interval_seconds=seconds
        )
        try:
            if once:
                resumed = await scheduler.tick()
                typer.echo(f"tick: resumed {resumed} run(s)")
                return 0
            typer.echo(
                f"watching for due runs and cron schedules every {interval}"
                " (Ctrl-C to stop)"
            )
            await scheduler.run_forever()
            return 0
        except KeyboardInterrupt:
            return 0
        finally:
            await runtime.aclose()
            lock_file.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("export")
def workflow_export(
    name_or_path: str = typer.Argument(..., help="Builtin workflow name or a YAML file path."),
    out: Path = typer.Option(..., "--out", "-o", help="Output directory for the pack."),
    format: str = typer.Option(
        "claude,generic", "--format",
        help="comma list of claude,generic,codex,gemini ('both' = claude,generic)",
    ),
    overrides_dir: Path | None = typer.Option(None, "--overrides", help="Directory with agents/*.yaml overlays."),
    force: bool = typer.Option(False, "--force", "-f", help="Write into a non-empty directory."),
) -> None:
    """Export a workflow as a harness-portable pack (runbook + agent cards +
    d3bs-runtime MCP config). Pure render — needs no credentials."""
    from .core.workflow.schema import WorkflowValidationError, load_workflow, load_workflow_yaml
    from .export import DEFAULT_FORMATS, SUPPORTED_FORMATS

    if format == "both":  # legacy alias for the default pair
        formats = set(DEFAULT_FORMATS)
    else:
        formats = {f.strip() for f in format.split(",") if f.strip()}
        unknown = sorted(formats - SUPPORTED_FORMATS)
        if unknown or not formats:
            typer.secho(
                f"--format members must be from {sorted(SUPPORTED_FORMATS)}; "
                f"got {sorted(formats) or '[]'}",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)

    try:
        candidate = Path(name_or_path)
        if candidate.suffix in (".yaml", ".yml") or candidate.exists():
            doc = load_workflow_yaml(candidate)
        else:
            doc = load_workflow(name_or_path)
    except WorkflowValidationError as e:
        typer.secho(f"workflow error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e

    if out.exists() and any(out.iterdir()) and not force:
        typer.secho(
            f"output directory {out} is not empty (use --force to overwrite)",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    from .export import export_pack

    written = export_pack(doc, out, formats=formats, overrides_dir=overrides_dir)
    typer.echo(f"exported {doc.workflow} → {out}")
    for path in written:
        typer.echo(f"  {path.relative_to(out)}")


# ---------------------------------------------------------------------------
#  `d3bs legacy` registration — MUST be the last `app.add_typer(...)` call
#  in this module: Typer/Click lists top-level groups in registration
#  order, and `d3bs --help` is required to list `legacy` last (PR 3.1
#  acceptance criterion 2).
# ---------------------------------------------------------------------------

app.add_typer(legacy_app, name="legacy")
