"""Per-tenant credential store: Fernet-encrypted values in Postgres,
with an access-audit row on EVERY operation (including misses).

The audit table is the local stand-in for "audit Secrets Manager
access" in the Phase 5 exit criterion — each resolve records who
(accessor), for which tenant, which key, and during which run.

``D3BS_MASTER_KEY`` (a Fernet key, ``Fernet.generate_key()``) is the
envelope-encryption seam: swapping it for a KMS data key is the
documented cloud adapter, not built here.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

import asyncpg
from cryptography.fernet import Fernet, InvalidToken


@runtime_checkable
class TenantCredentialStore(Protocol):
    async def set(self, tenant_id: str, key: str, value: str, *, accessor: str) -> None: ...
    async def resolve(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> str | None: ...
    async def delete(self, tenant_id: str, key: str, *, accessor: str) -> None: ...
    async def list_keys(self, tenant_id: str) -> list[str]: ...


class PostgresCredentialStore:
    def __init__(self, pool: asyncpg.Pool, master_key: str) -> None:
        self._pool = pool
        self._fernet = Fernet(master_key.encode())

    async def _audit(
        self,
        tenant_id: str,
        key: str,
        accessor: str,
        event: str,
        *,
        run_id: str | None = None,
        found: bool = True,
    ) -> None:
        await self._pool.execute(
            "INSERT INTO credential_access_audit"
            " (tenant_id, key, accessor, run_id, event, found)"
            " VALUES ($1, $2, $3, $4, $5, $6)",
            tenant_id,
            key,
            accessor,
            run_id,
            event,
            found,
        )

    async def set(self, tenant_id: str, key: str, value: str, *, accessor: str) -> None:
        ciphertext = self._fernet.encrypt(value.encode())
        await self._pool.execute(
            "INSERT INTO tenant_credentials (tenant_id, key, ciphertext)"
            " VALUES ($1, $2, $3)"
            " ON CONFLICT (tenant_id, key) DO UPDATE SET"
            "  ciphertext = excluded.ciphertext, updated_at = now()",
            tenant_id,
            key,
            ciphertext,
        )
        await self._audit(tenant_id, key, accessor, "store")

    async def resolve(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> str | None:
        row = await self._pool.fetchval(
            "SELECT ciphertext FROM tenant_credentials"
            " WHERE tenant_id = $1 AND key = $2",
            tenant_id,
            key,
        )
        await self._audit(
            tenant_id, key, accessor, "resolve", run_id=run_id, found=row is not None
        )
        if row is None:
            return None
        try:
            return self._fernet.decrypt(bytes(row)).decode()
        except InvalidToken as exc:
            raise RuntimeError(
                f"credential {tenant_id}/{key} cannot be decrypted — "
                "was D3BS_MASTER_KEY rotated without re-encrypting?"
            ) from exc

    async def delete(self, tenant_id: str, key: str, *, accessor: str) -> None:
        await self._pool.execute(
            "DELETE FROM tenant_credentials WHERE tenant_id = $1 AND key = $2",
            tenant_id,
            key,
        )
        await self._audit(tenant_id, key, accessor, "delete")

    async def list_keys(self, tenant_id: str) -> list[str]:
        rows = await self._pool.fetch(
            "SELECT key FROM tenant_credentials WHERE tenant_id = $1 ORDER BY key",
            tenant_id,
        )
        return [r["key"] for r in rows]
