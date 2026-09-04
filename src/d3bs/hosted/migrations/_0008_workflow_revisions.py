"""Migration 0008 — workflow document revisions (PR 5.5, plan §3 item
12: "every change to a stored workflow's YAML is kept as a numbered
revision that can be listed, read, and restored").

NUMBERING NOTE (temporary — resolve at rebase, per this PR's brief):
the PR 5.5 brief pre-assigns this migration slot 9, reserving 0008 for
PR 5.2's cron-trigger schedule DDL (documented nominal merge order:
5.2 before 5.5). At the time this migration was authored, origin/main's
latest landed migration was still 0007 (5.2 had not merged into this
branch) — per this repo's "whichever PR merges later renumbers" rule
for concurrent worktree agents (see ``_0007_drop_edge_fires_json.py``'s
own docstring for the same situation worked out in practice, against
``_0005_tenant_limits``/``_0006_claim_cap_index``), this migration
claims the next CONTIGUOUS slot, 0008, so THIS branch's own migration
list and test suite stay green in isolation. If 5.2 lands first at
actual merge time, this file (or 5.2's) must be renamed/renumbered —
the SQL itself needs no change either way.

Three parts:

1. ``workflows.rev`` — the document's current revision number
   (``DEFAULT 1`` so every pre-existing row already reads as rev 1).
2. ``workflow_revisions`` — one row per (tenant_id, name, rev), FK'd to
   ``workflows(tenant_id, name)`` with ``ON DELETE CASCADE`` so
   deleting a workflow drops its whole history in the same statement,
   no application-level cleanup needed.
3. Backfill: every PRE-EXISTING ``workflows`` row gets a synthetic
   rev-1 history row (``created_by = 'migration'``) so a database that
   already had documents saved before this PR does not suddenly report
   "no history" for them. ``ON CONFLICT DO NOTHING`` makes this
   idempotent on a retried/partial apply, matching every other
   migration's re-run-safety rule.

Guarded on ``workflows`` actually existing before touching it — same
reasoning as ``hosted/pg.py``'s ``_apply_vector_extension`` guarding on
``context_documents``: a migration must be safe against ANY database
state, not just the ones this branch's own migrations produce, and
``tests/integration/test_pg_migrations.py``'s
``test_pre_framework_db_with_all_additive_columns_bootstraps_cleanly``
fixture is a genuine (if narrow) example of a pre-framework database
shape that predates the ``workflows`` table entirely. A database this
early has no workflow documents to add revision history to; a later
migration (or this one, re-run — the `_MIGRATIONS`/`MIGRATIONS`
runners never do, but nothing here relies on that) picks it up once
`workflows` exists.
"""

from __future__ import annotations

import asyncpg

NAME = "workflow_revisions"

SCHEMA = """
ALTER TABLE workflows ADD COLUMN IF NOT EXISTS rev INT NOT NULL DEFAULT 1;

CREATE TABLE IF NOT EXISTS workflow_revisions (
    tenant_id   TEXT NOT NULL REFERENCES tenants(tenant_id),
    name        TEXT NOT NULL,
    rev         INT NOT NULL,
    yaml        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    created_by  TEXT,
    message     TEXT,
    PRIMARY KEY (tenant_id, name, rev),
    FOREIGN KEY (tenant_id, name) REFERENCES workflows (tenant_id, name)
        ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_workflow_revisions_name
    ON workflow_revisions (tenant_id, name, rev DESC);

INSERT INTO workflow_revisions (tenant_id, name, rev, yaml, created_at, created_by, message)
SELECT tenant_id, name, 1, yaml, updated_at, 'migration', NULL FROM workflows
ON CONFLICT (tenant_id, name, rev) DO NOTHING;
"""


async def up(conn: asyncpg.Connection) -> None:
    # See the module docstring's guard note.
    exists = await conn.fetchval("SELECT to_regclass('public.workflows') IS NOT NULL")
    if not exists:
        return
    await conn.execute(SCHEMA)
