"""CLI wiring for `d3bs db status|migrate` and the new
`d3bs tenant reencrypt|audit-prune|cred-list --key-version` commands —
real Postgres, invoked through Typer's CliRunner exactly as a user
would."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from d3bs.cli import app

pytestmark = pytest.mark.requires_postgres

runner = CliRunner()


def test_db_status_then_migrate_then_status_again(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("D3BS_DATABASE_URL", raising=False)

    result = runner.invoke(app, ["db", "status", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "pending:" in result.output
    assert "0001_baseline" in result.output

    result = runner.invoke(app, ["db", "migrate", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "0001_baseline" in result.output
    assert "migration(s) applied" in result.output

    result = runner.invoke(app, ["db", "migrate", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "already up to date" in result.output

    result = runner.invoke(app, ["db", "status", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "0001_baseline" in result.output.split("pending:")[0]  # now under "applied:"


def test_db_status_requires_a_dsn(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("D3BS_DATABASE_URL", raising=False)
    result = runner.invoke(app, ["db", "status"])
    assert result.exit_code == 2


def test_tenant_reencrypt_and_audit_prune_and_key_version_flag(
    pg_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("D3BS_MASTER_KEY", "key-one-not-a-real-fernet-key-but-set")
    from cryptography.fernet import Fernet

    key1 = Fernet.generate_key().decode()
    monkeypatch.setenv("D3BS_MASTER_KEYS", key1)

    result = runner.invoke(app, ["tenant", "create", "acme", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output

    monkeypatch.setenv("CRED_VALUE", "tok-acme")
    result = runner.invoke(
        app,
        ["tenant", "cred-set", "acme", "github.token", "--value-env", "CRED_VALUE",
         "--db-url", pg_dsn],
    )
    assert result.exit_code == 0, result.output

    # key-version display: everything is under the newest (only) key.
    result = runner.invoke(app, ["tenant", "cred-list", "acme", "--key-version", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "github.token\tkey_version=0" in result.output

    # rotate: prepend a new key.
    key2 = Fernet.generate_key().decode()
    monkeypatch.setenv("D3BS_MASTER_KEYS", f"{key2},{key1}")
    result = runner.invoke(app, ["tenant", "reencrypt", "--tenant", "acme", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "checked 1 row(s), rewrote 1" in result.output

    # a second reencrypt is a no-op (idempotent).
    result = runner.invoke(app, ["tenant", "reencrypt", "--tenant", "acme", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "rewrote 0" in result.output

    # value still resolves after rotation.
    result = runner.invoke(app, ["tenant", "cred-list", "acme", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "github.token" in result.output

    # audit-prune: nothing old enough yet to delete.
    result = runner.invoke(app, ["tenant", "audit-prune", "--older-than", "90d", "--db-url", pg_dsn])
    assert result.exit_code == 0, result.output
    assert "deleted 0 audit row(s)" in result.output

    result = runner.invoke(app, ["tenant", "audit-prune", "--older-than", "bogus", "--db-url", pg_dsn])
    assert result.exit_code == 2
