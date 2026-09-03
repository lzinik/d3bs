"""Migration 0007 — drop the deprecated ``edge_fires_json`` column
(Phase 2 follow-up, d3bs review-2026-09-02 §"Follow-ups from Phase 2").

Numbered 0007, not 0005 or 0006: two other concurrent worktree agents'
migrations landed first — ``_0005_tenant_limits.py`` (Phase 4.3, d3bs
#74) and ``_0006_claim_cap_index.py`` (d3bs #75) — per this repo's
"whichever PR merges later renumbers" rule for concurrent worktree
agents, this migration renumbered around both.

``workflow_runs.edge_fires_json`` was the pre-2.1 denormalized JSON map
of fired edges. 0004 (PR 2.1+2.2) replaced it with the ``edge_fires``
TABLE (one row per fired edge — see that migration and
``core/workflow/store_protocol.py``'s module docstring) and stopped
WRITING to the column, but kept it in the schema for one release "so
nothing reading it 404s" (0004's own docstring). Both backends now read
it back as an always-``{}`` field only for API back-compat
(``api/models.py``'s ``RunDetail.edge_fires``) — nothing in either
store's write path or the engine has touched it since 0004 landed, so
it is safe to drop. ``DROP COLUMN`` is a metadata-only operation in
Postgres (no table rewrite), so this is cheap even on a large
``workflow_runs`` table.
"""

from __future__ import annotations

import asyncpg

NAME = "drop_edge_fires_json"

SCHEMA = """
ALTER TABLE workflow_runs DROP COLUMN IF EXISTS edge_fires_json;
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
