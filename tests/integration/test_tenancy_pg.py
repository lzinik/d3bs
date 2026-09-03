"""Tenants, API keys, and the audited credential store."""

from __future__ import annotations

import pytest
from cryptography.fernet import Fernet

from d3bs.hosted import secrets as hosted_secrets
from d3bs.hosted import tenants as hosted_tenants

pytestmark = pytest.mark.requires_postgres


@pytest.fixture
async def pool(pg_store):  # type: ignore[no-untyped-def]
    return await pg_store._pool()


async def test_tenant_and_key_lifecycle(pool) -> None:  # type: ignore[no-untyped-def]
    record, issued = await hosted_tenants.create_tenant(pool, "acme", "Acme Corp")
    assert record.tenant_id == "acme" and record.status == "active"
    assert record.webhook_token  # opaque, unique
    assert issued.token.startswith(f"d3bs_{issued.key_id}_")

    verified = await hosted_tenants.verify_token(pool, issued.token)
    assert verified is not None
    assert verified.tenant_id == "acme" and verified.tenant_name == "Acme Corp"

    # verification failure matrix
    assert await hosted_tenants.verify_token(pool, "garbage") is None
    assert await hosted_tenants.verify_token(pool, "d3bs_nokey_nosecret") is None
    tampered = issued.token[:-4] + "AAAA"
    assert await hosted_tenants.verify_token(pool, tampered) is None

    assert await hosted_tenants.revoke_key(pool, issued.key_id) is True
    assert await hosted_tenants.verify_token(pool, issued.token) is None
    assert await hosted_tenants.revoke_key(pool, issued.key_id) is False

    # suspended tenants fail closed
    key2 = await hosted_tenants.issue_key(pool, "acme")
    await pool.execute("UPDATE tenants SET status = 'suspended' WHERE tenant_id = 'acme'")
    assert await hosted_tenants.verify_token(pool, key2.token) is None

    with pytest.raises(ValueError, match="must match"):
        await hosted_tenants.create_tenant(pool, "Bad Slug!")


async def test_credential_store_round_trip_and_audit(pool, pg_dsn) -> None:  # type: ignore[no-untyped-def]
    await hosted_tenants.create_tenant(pool, "acme")
    master = Fernet.generate_key().decode()
    store = hosted_secrets.PostgresCredentialStore(pool, master)

    await store.set("acme", "github.token", "tok-acme-sentinel", accessor="cli")
    value = await store.resolve(
        "acme", "github.token", accessor="worker:h1", run_id="run-1"
    )
    assert value == "tok-acme-sentinel"
    # a miss still audits, with found=false
    assert await store.resolve("acme", "jira.token", accessor="worker:h1") is None
    assert await store.list_keys("acme") == ["github.token"]
    await store.delete("acme", "github.token", accessor="cli")
    assert await store.list_keys("acme") == []

    audit = await pool.fetch(
        "SELECT event, key, accessor, run_id, found FROM credential_access_audit"
        " WHERE tenant_id = 'acme' ORDER BY audit_id"
    )
    assert [(r["event"], r["found"]) for r in audit] == [
        ("store", True),
        ("resolve", True),
        ("resolve", False),
        ("delete", True),
    ]
    assert audit[1]["run_id"] == "run-1" and audit[1]["accessor"] == "worker:h1"

    # ciphertext at rest is not the plaintext
    raw = await pool.fetchval(
        "SELECT ciphertext FROM tenant_credentials WHERE tenant_id = 'acme'"
    )
    assert raw is None  # deleted above; re-add and check
    await store.set("acme", "k", "supersecretvalue", accessor="cli")
    raw = await pool.fetchval(
        "SELECT ciphertext FROM tenant_credentials WHERE tenant_id = 'acme'"
    )
    assert b"supersecretvalue" not in bytes(raw)

    # a different master key cannot decrypt
    other = hosted_secrets.PostgresCredentialStore(pool, Fernet.generate_key().decode())
    with pytest.raises(RuntimeError, match="cannot be decrypted"):
        await other.resolve("acme", "k", accessor="cli")


async def test_single_key_env_still_works(pool) -> None:  # type: ignore[no-untyped-def]
    """A single string (no comma) — today's `D3BS_MASTER_KEY` shape —
    keeps working unchanged after the MultiFernet refactor."""
    await hosted_tenants.create_tenant(pool, "solo")
    key = Fernet.generate_key().decode()
    store = hosted_secrets.PostgresCredentialStore(pool, key)
    await store.set("solo", "github.token", "tok-solo", accessor="cli")
    assert await store.resolve("solo", "github.token", accessor="cli") == "tok-solo"
    version = await pool.fetchval(
        "SELECT key_version FROM tenant_credentials WHERE tenant_id = 'solo' AND key = 'github.token'"
    )
    assert version == 0


async def test_multifernet_rotation_and_reencrypt(  # type: ignore[no-untyped-def]
    pool, caplog: pytest.LogCaptureFixture
) -> None:
    """Rotation runbook: old key still decrypts once a new key is
    prepended; resolve logs (does not fail) for a row under the old
    key; `reencrypt` rewrites every such row under the new key and is
    idempotent (a second run rewrites nothing)."""
    import logging

    await hosted_tenants.create_tenant(pool, "rotate")
    old_key = Fernet.generate_key().decode()
    new_key = Fernet.generate_key().decode()

    old_store = hosted_secrets.PostgresCredentialStore(pool, old_key)
    await old_store.set("rotate", "github.token", "tok-old", accessor="cli")
    await old_store.set("rotate", "jira.token", "tok-old-2", accessor="cli")

    # Rotated store: new key first, old key still listed — both must
    # decrypt; only rows under the OLD key log a warning.
    rotated = hosted_secrets.PostgresCredentialStore(pool, f"{new_key},{old_key}")
    with caplog.at_level(logging.WARNING, logger="d3bs.hosted.secrets"):
        value = await rotated.resolve("rotate", "github.token", accessor="worker")
    assert value == "tok-old"
    assert any("older master key" in r.message for r in caplog.records)

    # A row written by the rotated store is under the newest key
    # already — resolving it logs nothing.
    caplog.clear()
    await rotated.set("rotate", "gitlab.token", "tok-new", accessor="cli")
    with caplog.at_level(logging.WARNING, logger="d3bs.hosted.secrets"):
        assert await rotated.resolve("rotate", "gitlab.token", accessor="worker") == "tok-new"
    assert not caplog.records

    counts = await rotated.reencrypt("rotate")
    assert counts["checked"] == 3
    assert counts["rewritten"] == 2  # github.token + jira.token; gitlab.token already newest

    # after reencrypt, every row decrypts under the new key ALONE and
    # key_version is back to 0 for all of them.
    new_only = hosted_secrets.PostgresCredentialStore(pool, new_key)
    assert await new_only.resolve("rotate", "github.token", accessor="worker") == "tok-old"
    assert await new_only.resolve("rotate", "jira.token", accessor="worker") == "tok-old-2"
    versions = await pool.fetch(
        "SELECT key_version FROM tenant_credentials WHERE tenant_id = 'rotate'"
    )
    assert all(r["key_version"] == 0 for r in versions)

    # idempotent: a second reencrypt rewrites nothing.
    counts2 = await rotated.reencrypt("rotate")
    assert counts2 == {"checked": 3, "rewritten": 0}


async def test_reencrypt_all_tenants_when_unscoped(pool) -> None:  # type: ignore[no-untyped-def]
    await hosted_tenants.create_tenant(pool, "t1")
    await hosted_tenants.create_tenant(pool, "t2")
    old_key = Fernet.generate_key().decode()
    new_key = Fernet.generate_key().decode()
    old_store = hosted_secrets.PostgresCredentialStore(pool, old_key)
    await old_store.set("t1", "k", "v1", accessor="cli")
    await old_store.set("t2", "k", "v2", accessor="cli")

    rotated = hosted_secrets.PostgresCredentialStore(pool, f"{new_key},{old_key}")
    counts = await rotated.reencrypt()  # no tenant_id: every tenant
    assert counts == {"checked": 2, "rewritten": 2}


async def test_audit_prune(pool) -> None:  # type: ignore[no-untyped-def]
    from datetime import UTC, datetime, timedelta

    await hosted_tenants.create_tenant(pool, "prune-me")
    store = hosted_secrets.PostgresCredentialStore(pool, Fernet.generate_key().decode())
    await store.set("prune-me", "k", "v", accessor="cli")  # recent row
    old_at = datetime.now(UTC) - timedelta(days=100)
    await pool.execute(
        "INSERT INTO credential_access_audit (tenant_id, key, accessor, event, found, at)"
        " VALUES ('prune-me', 'old', 'cli', 'resolve', true, $1)",
        old_at,
    )
    total_before = await pool.fetchval(
        "SELECT count(*) FROM credential_access_audit WHERE tenant_id = 'prune-me'"
    )
    assert total_before == 2

    deleted = await hosted_secrets.prune_audit(pool, 90)
    assert deleted == 1
    remaining = await pool.fetch(
        "SELECT event FROM credential_access_audit WHERE tenant_id = 'prune-me'"
    )
    assert [r["event"] for r in remaining] == ["store"]  # the recent `set` row survives
