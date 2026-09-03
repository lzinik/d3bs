"""Migration 0005 — per-tenant concurrency cap (plan §5 Phase 4, §3
item 10 "per-tenant concurrency caps on serve").

Adds ``tenants.max_concurrent_runs`` (INT, nullable). ``NULL`` means
"use the process-wide ``D3BS_TENANT_MAX_CONCURRENT_RUNS`` default"
(``core/config.py``'s ``resolve_tenant_max_concurrent_runs`` — 4 unless
overridden) — NOT "unlimited", unlike ``managed_token_quota``'s
NULL-is-unlimited convention (see that column's own docstring in
``core/config.py`` for why the two columns deliberately disagree).
``hosted/lease.py``'s ``claim_due_runs`` reads it in its claim
predicate; ``d3bs tenant quota-set --max-concurrent-runs`` sets it.

NUMBERING NOTE (temporary — resolve at rebase, per this PR's brief):
at the time this migration was authored, ``hosted/migrations/_0004_*``
was the latest landed migration and PR "4.6" (which the Phase 4 plan
assigns slot 0005 to) had not yet merged. This file therefore claims
version 5 so THIS branch's own migration list stays contiguous and its
own test suite is green. If 4.6 lands first (the documented merge
order is "after 4.6, before 4.4/4.1/4.2"), rebasing this branch means:
renaming this file to ``_0006_tenant_limits.py``, bumping ``NAME``'s
registered ``version=`` in ``hosted/migrations/__init__.py`` to 6, and
re-checking contiguity — the SQL itself needs no change either way
(it's additive/idempotent, per the migrations framework's own rules).
"""

from __future__ import annotations

import asyncpg

NAME = "tenant_limits"

SCHEMA = """
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS max_concurrent_runs INT;
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
