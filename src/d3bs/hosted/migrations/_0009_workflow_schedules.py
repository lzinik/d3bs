"""Migration 0009 — the `schedule` trigger's binding table (PR 5.2,
d3bs review-2026-09-02 §3 item 6 / §5 Phase 5).

Numbered 0009, not 0008: this PR's nominal merge order was BEFORE PR
5.5 (workflow revisions), which is why 5.5's own migration docstring
(``_0008_workflow_revisions.py``) pre-reserved 0008 for this one. In
practice 5.5 merged into origin/main first, so at rebase time this PR
— per this repo's "whichever PR merges later renumbers" rule for
concurrent worktree agents — takes the next contiguous slot, 0009,
instead. The SQL itself needed no change either way.

One row per (tenant, workflow) — mirrors ``webhook_bindings`` in shape
(``0001_baseline``) but, unlike that table, is projected into full
``ScheduleRow`` Protocol methods on ``PostgresWorkflowStore`` (see
``core/workflow/store_protocol.py``): the SQLite backend needs the
identical CRUD + claim surface for `d3bs web`'s in-process
``WakeScheduler`` to fire schedules too, so this can't be raw
serve-mode-only SQL the way ``webhook_bindings`` is.

``next_fire_at`` is the sole scheduling signal
``claim_due_schedules`` polls (a partial index keeps that scan cheap);
``enabled`` is reserved for a future pause/resume toggle (always
``true`` today — nothing sets it ``false`` yet).
"""

from __future__ import annotations

import asyncpg

NAME = "workflow_schedules"

SCHEMA = """
CREATE TABLE IF NOT EXISTS workflow_schedules (
    tenant_id       TEXT NOT NULL REFERENCES tenants(tenant_id),
    workflow_name   TEXT NOT NULL,
    cron            TEXT NOT NULL,
    timezone        TEXT NOT NULL,
    next_fire_at    TIMESTAMPTZ,
    last_fired_at   TIMESTAMPTZ,
    last_run_id     TEXT,
    enabled         BOOLEAN NOT NULL DEFAULT true,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_name)
);
CREATE INDEX IF NOT EXISTS idx_wf_schedules_next_fire
    ON workflow_schedules (next_fire_at) WHERE next_fire_at IS NOT NULL;
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
