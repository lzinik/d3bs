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
