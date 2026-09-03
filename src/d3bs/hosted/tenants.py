"""Tenant + API-key operations for hosted mode.

Key format: ``d3bs_<key_id>_<secret>`` — lookup by the public ``key_id``
prefix, then constant-time compare of ``sha256(secret)`` against the
stored hash. sha256 is appropriate for 32-byte random machine secrets
(these are not human passwords; no KDF needed).
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets as pysecrets
from dataclasses import dataclass
from datetime import datetime

import asyncpg

_SLUG_RE = re.compile(r"^[a-z][a-z0-9_-]{1,62}$")


@dataclass(frozen=True)
class TenantRecord:
    tenant_id: str
    display_name: str
    webhook_token: str
    status: str
    created_at: datetime


@dataclass(frozen=True)
class IssuedKey:
    """Returned exactly once at issue time; the secret is never stored."""

    key_id: str
    token: str  # full "d3bs_<key_id>_<secret>" — show once


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def parse_token(token: str) -> tuple[str, str] | None:
    """Split ``d3bs_<key_id>_<secret>`` → (key_id, secret)."""
    if not token.startswith("d3bs_"):
        return None
    rest = token[len("d3bs_"):]
    key_id, sep, secret = rest.partition("_")
    if not sep or not key_id or not secret:
        return None
    return key_id, secret


async def create_tenant(
    pool: asyncpg.Pool, tenant_id: str, display_name: str | None = None
) -> tuple[TenantRecord, IssuedKey]:
    if not _SLUG_RE.match(tenant_id):
        raise ValueError(
            f"tenant id {tenant_id!r} must match {_SLUG_RE.pattern}"
        )
    webhook_token = pysecrets.token_urlsafe(24)
    row = await pool.fetchrow(
        "INSERT INTO tenants (tenant_id, display_name, webhook_token)"
        " VALUES ($1, $2, $3) RETURNING *",
        tenant_id,
        display_name or tenant_id,
        webhook_token,
    )
    assert row is not None
    key = await issue_key(pool, tenant_id, name="initial")
    return (
        TenantRecord(
            tenant_id=row["tenant_id"],
            display_name=row["display_name"],
            webhook_token=row["webhook_token"],
            status=row["status"],
            created_at=row["created_at"],
        ),
        key,
    )


async def list_tenants(pool: asyncpg.Pool) -> list[TenantRecord]:
    rows = await pool.fetch("SELECT * FROM tenants ORDER BY tenant_id")
    return [
        TenantRecord(
            tenant_id=r["tenant_id"],
            display_name=r["display_name"],
            webhook_token=r["webhook_token"],
            status=r["status"],
            created_at=r["created_at"],
        )
        for r in rows
    ]


async def issue_key(pool: asyncpg.Pool, tenant_id: str, *, name: str = "") -> IssuedKey:
    key_id = pysecrets.token_hex(6)
    secret = pysecrets.token_urlsafe(32)
    await pool.execute(
        "INSERT INTO tenant_api_keys (key_id, tenant_id, key_hash, name)"
        " VALUES ($1, $2, $3, $4)",
        key_id,
        tenant_id,
        hash_secret(secret),
        name,
    )
    return IssuedKey(key_id=key_id, token=f"d3bs_{key_id}_{secret}")


async def revoke_key(pool: asyncpg.Pool, key_id: str) -> bool:
    row = await pool.fetchval(
        "UPDATE tenant_api_keys SET revoked_at = now()"
        " WHERE key_id = $1 AND revoked_at IS NULL RETURNING key_id",
        key_id,
    )
    return row is not None


async def set_status(pool: asyncpg.Pool, tenant_id: str, status: str) -> bool:
    """Activate or suspend a tenant.

    Used by ``d3bs tenant activate|suspend`` — notably to bring the
    seeded ``default`` tenant (created ``status='suspended'`` since the
    M7 fix — see ``schema.py``) into use for local dogfood, or to pull
    a tenant's webhook ingress + API-key auth immediately (both fail
    closed on any status other than ``'active'``).
    """
    if status not in ("active", "suspended"):
        raise ValueError(f"status must be 'active' or 'suspended', got {status!r}")
    row = await pool.fetchval(
        "UPDATE tenants SET status = $1 WHERE tenant_id = $2 RETURNING tenant_id",
        status,
        tenant_id,
    )
    return row is not None


@dataclass(frozen=True)
class VerifiedKey:
    tenant_id: str
    tenant_name: str
    key_id: str


async def verify_token(pool: asyncpg.Pool, token: str) -> VerifiedKey | None:
    """Full verification: parse → lookup → constant-time hash compare →
    tenant must be active, key not revoked."""
    parsed = parse_token(token)
    if parsed is None:
        return None
    key_id, secret = parsed
    row = await pool.fetchrow(
        "SELECT k.key_hash, k.revoked_at, t.tenant_id, t.display_name, t.status"
        " FROM tenant_api_keys k JOIN tenants t USING (tenant_id)"
        " WHERE k.key_id = $1",
        key_id,
    )
    if row is None or row["revoked_at"] is not None or row["status"] != "active":
        return None
    if not hmac.compare_digest(hash_secret(secret), row["key_hash"]):
        return None
    return VerifiedKey(
        tenant_id=row["tenant_id"], tenant_name=row["display_name"], key_id=key_id
    )
