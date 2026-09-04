"""Platform commands: `d3bs web`, `serve`, `worker`, `workflow *`, `db *`,
`token *`, `agents`, `auth *`, `cache *`, `config-check`, `init` — the
supported, non-deprecated surface (contrast `cli/legacy.py`, `cli/tenant.py`).

None of the `@x_app.command()` decorators here touch the root `app` —
only their own local sub-Typer instance (`auth_app`, `db_app`,
`token_app`, `cache_app`). The handful of genuinely top-level commands
(`agents`, `config-check`, `serve`, `worker`, `web`, `init`) are plain
functions with NO `@app.command()` decorator; `cli/__init__.py`
registers them onto `app`, in the exact order the original monolithic
`cli.py` did — see that module's docstring.

`workflow_app` and its commands live in the sibling `_workflow.py`
(kept out of this file to stay under the ~1,200-line-per-module
guideline) and are re-exported at the bottom of this module.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import typer

from ..core.config import ConfigError, resolve_config
from ._workflow import _parse_inputs, workflow_app  # noqa: F401 — re-exported

# ---------------------------------------------------------------------------
#  `d3bs agents` — list built-in agents
# ---------------------------------------------------------------------------


def list_agents() -> None:
    """List built-in agents (referenced by graph workflow agent nodes)."""
    from ..agents import BUILTIN_AGENTS

    for name, defaults in sorted(BUILTIN_AGENTS.items()):
        typer.echo(f"  {name:20} — {defaults['description']}")


# ---------------------------------------------------------------------------
#  `d3bs auth` — credential management
# ---------------------------------------------------------------------------

auth_app = typer.Typer(help="Manage provider credentials (OS keyring).")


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
    from ..core.auth_verify import AuthVerifyError, verify_gitlab, verify_jira, verify_llm_key
    from ..core.credentials import store_gitlab, store_jira, store_llm_key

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
    from ..core.credentials import get_stored_status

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
    from ..core.credentials import clear_all, clear_provider

    providers_to_clear = [p for p, flag in [("jira", jira), ("gitlab", gitlab), ("llm", anthropic)] if flag]
    if providers_to_clear:
        for p in providers_to_clear:
            clear_provider(p)
            typer.secho(f"Cleared {p.capitalize()} credentials.", fg=typer.colors.GREEN)
    else:
        clear_all()
        typer.secho("Cleared all d3bs credentials.", fg=typer.colors.GREEN)


# Also update config-check to use resolve_config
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


def serve(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(8788, "--port", envvar="D3BS_SERVE_PORT"),
    db_url: str | None = typer.Option(None, "--db-url"),
    verbose: bool = typer.Option(False, "-v", "--verbose"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Hosted API + webhook ingress (drives nothing; run `d3bs worker`)."""
    from ._common import _setup_logging

    _setup_logging(verbose, log_format)
    url = _require_pg_url(db_url)
    import uvicorn

    from ..api import create_app

    api_app = create_app(mode="serve", db_url=url)
    typer.secho(f"d3bs serve on http://{host}:{port}", fg=typer.colors.GREEN)
    typer.echo("tenant API keys authenticate; create tenants with `d3bs tenant create`.")
    server = uvicorn.Server(uvicorn.Config(api_app, host=host, port=port, log_config=None))
    asyncio.run(server.serve())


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
    from ._common import _setup_logging

    _setup_logging(verbose, log_format)
    url = _require_pg_url(db_url)
    from datetime import timedelta

    from ..hosted.worker import HostedWorker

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


@db_app.command("status")
def db_status(db_url: str | None = typer.Option(None, "--db-url")) -> None:
    """List applied and pending schema migrations."""
    url = _require_pg_url(db_url)

    async def _run() -> None:
        from ..hosted.pg import close_pool, create_pool, migration_status

        pool = await create_pool(url)
        try:
            applied, pending = await migration_status(pool)
        finally:
            await close_pool(pool)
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
        from ..hosted.pg import close_pool, create_pool
        from ..hosted.pg import migrate as run_migrate

        pool = await create_pool(url)
        try:
            ran = await run_migrate(pool)
        finally:
            await close_pool(pool)
        if not ran:
            typer.secho("already up to date", fg=typer.colors.GREEN)
            return
        for m in ran:
            typer.echo(f"applied {m.label}")
        typer.secho(f"{len(ran)} migration(s) applied", fg=typer.colors.GREEN)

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
    from ._common import _setup_logging

    _setup_logging(verbose, log_format)
    import fcntl

    import uvicorn

    from ..api import create_app
    from ..api.auth import load_or_create_token, token_path
    from ..core.workflow.store import default_db_path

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


@token_app.command("create")
def token_create(
    label: str = typer.Argument(
        ..., help="A short name for this token, e.g. 'ci' or 'laptop'."
    ),
) -> None:
    """Create a new named token and print it once — it is never stored
    or shown again."""
    from ..api.tokens import DuplicateLabelError, InvalidLabelError, TokenStore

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
    from ..api.tokens import TokenStore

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
    from ..api.tokens import TokenStore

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
#  `d3bs cache` — inspect and reclaim disk used by the on-disk caches
# ---------------------------------------------------------------------------

cache_app = typer.Typer(help="Inspect and clean the d3bs cache (clone/profile/context tiers).")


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
    from ..core.cache.gc import measure_cache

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
    from ..core.cache.gc import clean_cache, parse_duration
    from ._common import _setup_logging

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

    from ..init_flow import (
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
                # (login lives in this same module — see `auth_app` above.)
                login(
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
