"""Migration 0004 — owner-epoch fencing + edge fires as rows (PR 2.1+2.2,
d3bs #66).

Adds ``workflow_runs.owner_epoch`` (bumped by ``acquire_run`` every
time a driver starts/resumes a run; every run-keyed write is fenced
against it — 0 rows affected raises ``StaleOwnerError``, see
``core/workflow/store_protocol.py``'s module docstring for the full
invariant) and the ``edge_fires`` table (one row per fired edge,
replacing the denormalized ``workflow_runs.edge_fires_json`` column —
kept in the schema for one release, no longer written by either
backend; a future migration drops it).
"""

from __future__ import annotations

import asyncpg

NAME = "owner_epoch_edge_fires"

SCHEMA = """
ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS owner_epoch BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS edge_fires (
    run_id             TEXT NOT NULL,
    from_execution_seq BIGINT NOT NULL,
    edge_index         INT NOT NULL,
    to_node_id         TEXT NOT NULL,
    fired_at           TIMESTAMPTZ NOT NULL,
    epoch              BIGINT NOT NULL,
    PRIMARY KEY (run_id, from_execution_seq, edge_index)
);
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
