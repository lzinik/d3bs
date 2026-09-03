"""Migration 0003 — run cancel/stop (PR 2.3, d3bs #64).

Adds ``workflow_runs.cancel_requested`` — a durable flag checked
cooperatively by the engine (top of ``_schedule``, after each node
completion, resume start) and, in hosted mode, polled in batch by the
worker's heartbeat loop for every run it currently drives.
"""

from __future__ import annotations

import asyncpg

NAME = "run_cancel"

SCHEMA = """
ALTER TABLE workflow_runs
    ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT false;
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
