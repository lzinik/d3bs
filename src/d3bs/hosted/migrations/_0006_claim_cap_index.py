"""Migration 0006 — index for the per-tenant concurrency cap's
running-count aggregate (follow-up to migration 0005 / plan §5 Phase 4,
§3 item 10).

``_0005_tenant_limits`` shipped ``tenants.max_concurrent_runs`` and
``hosted/lease.py``'s cap-aware ``claim_due_runs``; that PR's own claim
predicate turned out to correlate a per-tenant ``COUNT(*) ... WHERE
status = 'running'`` subquery once PER CANDIDATE ROW (evaluated before
the query's own ``LIMIT``), which measured ~8x slower than the
uncapped query even at only 500 rows / 20 tenants (0.53ms -> 4.04ms
avg; ``EXPLAIN ANALYZE`` showed 262 loops of the subquery, ~3400
buffer hits vs ~150) and was implicated in a coverage-instrumented CI
leg's `test_two_workers_both_participate` timing out under its bounded
retry budget.

Fixed in the SAME commit as this migration (not a schema change on its
own): ``hosted/lease.py`` now computes each tenant's running count
ONCE per call via a ``GROUP BY tenant_id`` CTE (``_RUNNING_COUNTS_CTE``)
instead of a correlated subquery, and left-joins it into the claim/
deferral-count queries — see that module's docstring for the full
before/after numbers. That rewrite alone brought timing back to within
~15% of the uncapped baseline WITHOUT this index (the planner picked
the existing plain ``idx_runs_status`` for the aggregate's scan at
that data volume). This index is added anyway as defense at larger
scale: a shared worker pool with many tenants and a large `running`
row count benefits from an index that lets the ``GROUP BY tenant_id``
aggregate work directly off a ``(status, tenant_id)`` ordering instead
of a bitmap-heap-scan-then-filter over the single-column ``status``
index — cheap to maintain (a write only on the infrequent
`parked`/`done`/`running` status transitions each run makes) and
partial (only 'running' rows), so its steady-state footprint is small.

Per the migrations framework's own rules: never edit ``_0005``'s
already-shipped SQL — this is a new, additive, idempotent statement in
its own numbered file.
"""

from __future__ import annotations

import asyncpg

NAME = "claim_cap_index"

SCHEMA = """
CREATE INDEX IF NOT EXISTS idx_runs_tenant_running
    ON workflow_runs (status, tenant_id) WHERE status = 'running';
"""


async def up(conn: asyncpg.Connection) -> None:
    await conn.execute(SCHEMA)
