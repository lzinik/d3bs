"""Pool + schema lifecycle for the hosted Postgres backend."""

from __future__ import annotations

import logging
import secrets

import asyncpg

from .schema import (
    DEFAULT_TENANT_SEED,
    ROTATE_INSECURE_DEFAULT_TOKEN,
    SCHEMA,
    SCHEMA_VERSION,
    VECTOR_SCHEMA,
)

_log = logging.getLogger(__name__)

#: Advisory-lock key for schema application (arbitrary stable constant).
_SCHEMA_LOCK = 0xD3B5


async def create_pool(dsn: str, *, min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size)


async def init_pg(pool: asyncpg.Pool) -> None:
    """Apply the schema idempotently; refuse newer-than-supported DBs.

    Mirrors the SQLite store's ``user_version`` gate: an unknown newer
    version raises rather than guessing at forward-compat.
    """
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", _SCHEMA_LOCK)
        try:
            exists = await conn.fetchval(
                "SELECT to_regclass('public.schema_version') IS NOT NULL"
            )
            if exists:
                version = await conn.fetchval("SELECT version FROM schema_version")
                if version is not None and version > SCHEMA_VERSION:
                    raise RuntimeError(
                        f"hosted db schema version {version} is newer than "
                        f"supported {SCHEMA_VERSION}"
                    )
            await conn.execute(SCHEMA)
            row = await conn.fetchval("SELECT version FROM schema_version")
            if row is None:
                await conn.execute(
                    "INSERT INTO schema_version (version) VALUES ($1)", SCHEMA_VERSION
                )
            # M7: a fresh DB gets a suspended `default` tenant with a
            # random token (never active/predictable); a DB seeded
            # before this fix, still holding the old public literal,
            # gets rotated + suspended the same way. Both are no-ops
            # once applied.
            await conn.execute(DEFAULT_TENANT_SEED, secrets.token_urlsafe(24))
            await conn.execute(ROTATE_INSECURE_DEFAULT_TOKEN, secrets.token_urlsafe(24))
            # pgvector is optional: without it the context store stays
            # lexical (retrieval degrades transparently).
            try:
                await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            except asyncpg.PostgresError as e:
                _log.info(
                    "pgvector unavailable — context search stays lexical (%s)",
                    e,
                )
            else:
                await conn.execute(VECTOR_SCHEMA)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _SCHEMA_LOCK)
