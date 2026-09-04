"""`d3bs tenant` — hosted-mode tenant administration (Postgres, Phase 5).

`tenant_app` is a plain sub-Typer instance; `cli/__init__.py` registers
it onto the root `app` (`app.add_typer(tenant_app, name="tenant")`), in
the same slot the original monolithic `cli.py` did.
"""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

import typer

tenant_app = typer.Typer(help="Hosted-mode tenant administration (Postgres).")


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
        from ..hosted.pg import create_pool, init_pg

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
    from ..core.config import resolve_master_keys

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
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

        pool = await _tenant_pool(db_url)()
        try:
            record, key = await hosted_tenants.create_tenant(pool, tenant_id, display_name)
        finally:
            await close_pool(pool)
        typer.secho(f"tenant {record.tenant_id} created", fg=typer.colors.GREEN)
        typer.echo(f"webhook token: {record.webhook_token}")
        typer.echo(f"API key (shown once): {key.token}")

    asyncio.run(_run())


@tenant_app.command("list")
def tenant_list(db_url: str | None = typer.Option(None, "--db-url")) -> None:
    async def _run() -> None:
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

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
            await close_pool(pool)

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
        from ..hosted.pg import close_pool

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
            await close_pool(pool)

    asyncio.run(_run())


@tenant_app.command("key-issue")
def tenant_key_issue(
    tenant_id: str = typer.Argument(...),
    name: str = typer.Option("", "--name"),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

        pool = await _tenant_pool(db_url)()
        try:
            key = await hosted_tenants.issue_key(pool, tenant_id, name=name)
        finally:
            await close_pool(pool)
        typer.echo(f"API key (shown once): {key.token}")

    asyncio.run(_run())


@tenant_app.command("key-revoke")
def tenant_key_revoke(
    key_id: str = typer.Argument(...),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

        pool = await _tenant_pool(db_url)()
        try:
            ok = await hosted_tenants.revoke_key(pool, key_id)
        finally:
            await close_pool(pool)
        if not ok:
            typer.secho("no active key with that id", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=1)
        typer.secho("revoked", fg=typer.colors.GREEN)

    asyncio.run(_run())


def _tenant_set_status(tenant_id: str, db_url: str | None, status: str) -> None:
    async def _run() -> None:
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

        pool = await _tenant_pool(db_url)()
        try:
            ok = await hosted_tenants.set_status(pool, tenant_id, status)
        finally:
            await close_pool(pool)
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
        from ..core.urlpolicy import OutboundURLError, validate_outbound_url

        try:
            value = validate_outbound_url(
                value, purpose=key, trusted_operator_config=False
            )
        except OutboundURLError as exc:
            typer.secho(f"rejected: {exc}", fg=typer.colors.RED, err=True)
            raise typer.Exit(code=2) from exc

    async def _run() -> None:
        from ..hosted.pg import close_pool
        from ..hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            await store.set(tenant_id, key, value, accessor="cli")
        finally:
            await close_pool(pool)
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
        from ..hosted.pg import close_pool
        from ..hosted.secrets import PostgresCredentialStore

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
            await close_pool(pool)

    asyncio.run(_run())


@tenant_app.command("cred-delete")
def tenant_cred_delete(
    tenant_id: str = typer.Argument(...),
    key: str = typer.Argument(...),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    master = _master_keys_or_exit()

    async def _run() -> None:
        from ..hosted.pg import close_pool
        from ..hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            await store.delete(tenant_id, key, accessor="cli")
        finally:
            await close_pool(pool)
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
        from ..hosted.pg import close_pool
        from ..hosted.secrets import PostgresCredentialStore

        pool = await _tenant_pool(db_url)()
        try:
            store = PostgresCredentialStore(pool, master)
            counts = await store.reencrypt(tenant)
        finally:
            await close_pool(pool)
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
        from ..hosted.pg import close_pool
        from ..hosted.secrets import prune_audit

        pool = await _tenant_pool(db_url)()
        try:
            deleted = await prune_audit(pool, days)
        finally:
            await close_pool(pool)
        typer.secho(f"deleted {deleted} audit row(s) older than {older_than}", fg="green")

    asyncio.run(_run())


@tenant_app.command("webhook-url")
def tenant_webhook_url(
    tenant_id: str = typer.Argument(...),
    provider: str = typer.Option("github", "--provider"),
    db_url: str | None = typer.Option(None, "--db-url"),
) -> None:
    async def _run() -> None:
        from ..hosted import tenants as hosted_tenants
        from ..hosted.pg import close_pool

        pool = await _tenant_pool(db_url)()
        try:
            records = await hosted_tenants.list_tenants(pool)
        finally:
            await close_pool(pool)
        for record in records:
            if record.tenant_id == tenant_id:
                typer.echo(f"/webhooks/{provider}/{record.webhook_token}")
                return
        typer.secho("unknown tenant", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1)

    asyncio.run(_run())
