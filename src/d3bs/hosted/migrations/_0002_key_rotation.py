"""Migration 0002 — Fernet key-rotation support.

Adds ``tenant_credentials.key_version`` (SMALLINT, the index into the
current ``D3BS_MASTER_KEYS`` list of the key a row is encrypted
under). ``hosted/secrets.py``'s ``resolve()`` uses it — well, uses the
empirically-discovered index, see that module — to log when a row is
still under an older key; ``d3bs tenant reencrypt`` rewrites rows
whose ciphertext isn't under the current newest key.

Existing rows (written before this column existed, by definition
under whatever the single ``D3BS_MASTER_KEY`` was at the time) default
to 0 — "the primary key" — which is only accurate if no rotation has
happened yet; the first ``d3bs tenant reencrypt`` after introducing a
second key makes it accurate again.
"""

from __future__ import annotations

import asyncpg

NAME = "key_rotation"

SCHEMA = """
ALTER TABLE tenant_credentials
    ADD COLUMN IF NOT EXISTS key_version SMALLINT NOT NULL DEFAULT 0;
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
