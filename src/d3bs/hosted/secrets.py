"""Per-tenant credential store: Fernet-encrypted values in Postgres,
with an access-audit row on EVERY operation (including misses) — with
one deliberate exception: ``resolve(..., audit=False)`` skips the row.
It exists for the webhook signature-secret lookup (M7), which runs on
every unauthenticated POST to ``/webhooks/{provider}/{token}`` and
would otherwise let anyone with a valid tenant URL fill
``credential_access_audit`` at will, hit or miss, for free. Callers on
that path record a row explicitly via ``audit_verified`` once the
HMAC/token check actually succeeds, so the audit trail still proves
"this tenant's secret was used" — just not "someone tried".

The audit table is the local stand-in for "audit Secrets Manager
access" in the Phase 5 exit criterion — each resolve records who
(accessor), for which tenant, which key, and during which run.

``D3BS_MASTER_KEYS`` (comma-separated Fernet keys, NEWEST FIRST;
``Fernet.generate_key()`` per key) is the envelope-encryption seam —
swapping it for a KMS data key is the documented cloud adapter, not
built here. The single-key ``D3BS_MASTER_KEY`` is still accepted (see
``core/config.py``'s ``resolve_master_keys``) and is exactly the
one-element case of the list below.

Key rotation: every ``set()`` encrypts under the NEWEST key (index 0)
and stamps ``key_version = 0``; ``resolve()`` accepts a value
encrypted under ANY listed key (old ciphertext keeps working the
moment the old key is still present in the list) and logs — never
fails — when a row needed a non-newest key, so an operator can see
rotation progress in the logs without querying the DB. Rotation
runbook: add the new key to the FRONT of ``D3BS_MASTER_KEYS``, deploy,
run ``d3bs tenant reencrypt`` (rewrites every row under the new
newest key), then — only once that command reports zero rows left
under the old key — remove the old key from the list.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from typing import Protocol, runtime_checkable

import asyncpg
from cryptography.fernet import Fernet, InvalidToken, MultiFernet

_log = logging.getLogger(__name__)


def _normalize_keys(keys: str | Sequence[str]) -> list[str]:
    """A single comma-free string, a comma-separated string, or an
    already-split sequence — all normalize to an ordered, newest-first
    list of raw Fernet key strings."""
    if isinstance(keys, str):
        parts = [k.strip() for k in keys.split(",") if k.strip()]
    else:
        parts = [k.strip() for k in keys if k and k.strip()]
    if not parts:
        raise ValueError("at least one Fernet master key is required")
    return parts


@runtime_checkable
class TenantCredentialStore(Protocol):
    async def set(self, tenant_id: str, key: str, value: str, *, accessor: str) -> None: ...
    async def resolve(
        self,
        tenant_id: str,
        key: str,
        *,
        accessor: str,
        run_id: str | None = None,
        audit: bool = True,
    ) -> str | None: ...
    async def delete(self, tenant_id: str, key: str, *, accessor: str) -> None: ...
    async def list_keys(self, tenant_id: str) -> list[str]: ...
    async def audit_verified(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> None: ...
    async def known_literals(self, tenant_id: str, *, accessor: str) -> list[str]: ...
    async def reencrypt(self, tenant_id: str | None = None) -> dict[str, int]: ...


class PostgresCredentialStore:
    def __init__(self, pool: asyncpg.Pool, master_key: str | Sequence[str]) -> None:
        self._pool = pool
        #: Newest-first. encrypt always uses index 0 (MultiFernet's
        #: convention); decrypt/`_decrypt` accepts any of them.
        self._fernets = [Fernet(k.encode()) for k in _normalize_keys(master_key)]
        self._multi = MultiFernet(self._fernets)
        #: M8 write-time-scrub hook: a resolve-time callback per tenant,
        #: set by whatever is about to drive a run for that tenant (the
        #: worker) so every credential VALUE it resolves — LLM, git
        #: providers, embeddings, whatever a future credential key adds
        #: — becomes a known literal for that run's redactor, with no
        #: need to enumerate credential keys by hand.
        self._on_resolve: dict[str, Callable[[str], None]] = {}

    def watch(self, tenant_id: str, sink: Callable[[str], None]) -> None:
        """Call `sink(value)` for every credential resolved for
        `tenant_id` from now on, until `unwatch`."""
        self._on_resolve[tenant_id] = sink

    def unwatch(self, tenant_id: str) -> None:
        self._on_resolve.pop(tenant_id, None)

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

    def _decrypt(self, raw: bytes) -> tuple[str, int]:
        """Decrypt against each known key in order, returning the
        plaintext and WHICH key (index into ``self._fernets``) won —
        ``MultiFernet.decrypt`` doesn't expose that, and ``resolve``
        needs it to log rows still under an older key."""
        for i, fernet in enumerate(self._fernets):
            try:
                return fernet.decrypt(raw).decode(), i
            except InvalidToken:
                continue
        raise InvalidToken()

    async def set(self, tenant_id: str, key: str, value: str, *, accessor: str) -> None:
        # MultiFernet.encrypt always uses index 0 — the newest key.
        ciphertext = self._multi.encrypt(value.encode())
        await self._pool.execute(
            "INSERT INTO tenant_credentials (tenant_id, key, ciphertext, key_version)"
            " VALUES ($1, $2, $3, 0)"
            " ON CONFLICT (tenant_id, key) DO UPDATE SET"
            "  ciphertext = excluded.ciphertext, key_version = 0, updated_at = now()",
            tenant_id,
            key,
            ciphertext,
        )
        await self._audit(tenant_id, key, accessor, "store")

    async def resolve(
        self,
        tenant_id: str,
        key: str,
        *,
        accessor: str,
        run_id: str | None = None,
        audit: bool = True,
    ) -> str | None:
        row = await self._pool.fetchval(
            "SELECT ciphertext FROM tenant_credentials"
            " WHERE tenant_id = $1 AND key = $2",
            tenant_id,
            key,
        )
        if audit:
            await self._audit(
                tenant_id, key, accessor, "resolve", run_id=run_id, found=row is not None
            )
        if row is None:
            return None
        try:
            value, key_index = self._decrypt(bytes(row))
        except InvalidToken as exc:
            raise RuntimeError(
                f"credential {tenant_id}/{key} cannot be decrypted by any key in "
                "D3BS_MASTER_KEYS/D3BS_MASTER_KEY — was the key that encrypted it "
                "removed from the list before `d3bs tenant reencrypt` ran?"
            ) from exc
        if key_index != 0:
            _log.warning(
                "credential %s/%s decrypted under an older master key "
                "(position %d of %d) — run `d3bs tenant reencrypt` after rotation",
                tenant_id,
                key,
                key_index,
                len(self._fernets),
            )
        sink = self._on_resolve.get(tenant_id)
        if sink is not None:
            sink(value)
        return value

    async def reencrypt(self, tenant_id: str | None = None) -> dict[str, int]:
        """Rewrite every credential row (optionally scoped to one
        tenant) under the current newest key. Returns
        ``{"checked": n, "rewritten": m}`` — ``rewritten`` counts rows
        that were NOT already under the newest key (idempotent: a
        second run right after the first rewrites nothing)."""
        if tenant_id is not None:
            rows = await self._pool.fetch(
                "SELECT tenant_id, key, ciphertext, key_version"
                " FROM tenant_credentials WHERE tenant_id = $1",
                tenant_id,
            )
        else:
            rows = await self._pool.fetch(
                "SELECT tenant_id, key, ciphertext, key_version FROM tenant_credentials"
            )
        checked = 0
        rewritten = 0
        for row in rows:
            checked += 1
            try:
                plaintext, key_index = self._decrypt(bytes(row["ciphertext"]))
            except InvalidToken:
                _log.error(
                    "reencrypt: %s/%s cannot be decrypted by any configured key — "
                    "skipped (its key was removed before reencrypt ran)",
                    row["tenant_id"],
                    row["key"],
                )
                continue
            if key_index == 0 and row["key_version"] == 0:
                continue
            new_ciphertext = self._multi.encrypt(plaintext.encode())
            await self._pool.execute(
                "UPDATE tenant_credentials SET ciphertext = $1, key_version = 0,"
                " updated_at = now() WHERE tenant_id = $2 AND key = $3",
                new_ciphertext,
                row["tenant_id"],
                row["key"],
            )
            await self._audit(row["tenant_id"], row["key"], "cli:tenant-reencrypt", "reencrypt")
            rewritten += 1
        return {"checked": checked, "rewritten": rewritten}

    async def audit_verified(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> None:
        """Explicit audit row for a credential resolved with
        ``audit=False`` whose use was verified successfully out of
        band (e.g. a webhook signature check passed). ``found`` is
        always true here — a verified use is definitionally a hit."""
        await self._audit(tenant_id, key, accessor, "resolve", run_id=run_id, found=True)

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

    async def known_literals(self, tenant_id: str, *, accessor: str) -> list[str]:
        """Every credential VALUE currently stored for `tenant_id`,
        decrypted — the read-path redactor seed (M8 belt-and-braces).
        Write-time scrubbing in the worker is the primary defense; this
        lets a request handler (api/runs.py) build a tenant-scoped
        redactor for rows that predate that fix, or reached storage by
        some other path. Each key resolved here is audited like any
        other resolve."""
        values: list[str] = []
        for key in await self.list_keys(tenant_id):
            value = await self.resolve(tenant_id, key, accessor=accessor)
            if value:
                values.append(value)
        return values


async def prune_audit(pool: asyncpg.Pool, older_than_days: int) -> int:
    """Delete ``credential_access_audit`` rows older than
    ``older_than_days`` days. Returns the number deleted. For
    ``d3bs tenant audit-prune`` — the audit table has no built-in
    retention (L7) and grows one row per credential touch, including
    misses, forever otherwise. A free function (not a
    ``PostgresCredentialStore`` method): pruning the audit log touches
    no ciphertext and needs no master key."""
    if older_than_days < 1:
        raise ValueError("older_than_days must be >= 1")
    result = await pool.execute(
        "DELETE FROM credential_access_audit WHERE at < now() - ($1 || ' days')::interval",
        str(older_than_days),
    )
    # asyncpg command tag: "DELETE <n>"
    return int(result.split()[-1])
