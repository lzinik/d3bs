"""Numbered Postgres schema migrations for the hosted backend.

Each ``_NNNN_<name>.py`` module in this package exposes an async
``up(conn: asyncpg.Connection) -> None`` that applies exactly one
migration; ``hosted/pg.py`` runs each one inside its own transaction
and records it in ``schema_migrations`` (``version INT PRIMARY KEY,
name TEXT, applied_at TIMESTAMPTZ``).

Rules for adding a migration:

1. Never edit an existing module's SQL once any real database may have
   applied it — add a new ``_NNNN_<name>.py`` instead and append its
   ``Migration`` to :data:`MIGRATIONS` (numbers must stay contiguous
   and ascending; the runner in ``hosted/pg.py`` applies them in
   list order).
2. Prefer additive, idempotent statements (``IF NOT EXISTS``) even
   though the version table makes replay-safety no longer the only
   line of defense — a migration that fails halfway and is retried
   (same process, next boot) must not error on the parts it already
   applied. Renames/data migrations are exactly what this framework
   exists to make possible, though — reach for them.
3. ``0001_baseline`` is special: it creates the full schema for a
   FRESH database. A database that already has that schema from
   BEFORE this framework existed (the old "one idempotent script,
   re-applied every boot" model) is bootstrapped straight to version 1
   by ``hosted/pg.py`` WITHOUT re-running 0001's DDL — see that
   module's docstring for the detection rule.

Module files are named with a leading underscore (``_0001_baseline``,
not ``0001_baseline``) because a bare leading digit makes an invalid
Python identifier — ``from . import 0001_baseline`` is a syntax
error — and a leading underscore keeps them ordinary importable
modules (sorted correctly by the numeric prefix) instead of needing
``importlib.import_module`` string-based loading. The public
:data:`MIGRATIONS` version/name pair is what matters for numbering,
not the filename.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import asyncpg

from . import (
    _0001_baseline,
    _0002_key_rotation,
    _0003_run_cancel,
    _0004_owner_epoch_edge_fires,
    _0005_tenant_limits,
    _0006_claim_cap_index,
    _0007_drop_edge_fires_json,
    _0008_workflow_revisions,
    _0009_workflow_schedules,
)

Up = Callable[[asyncpg.Connection], Awaitable[None]]


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    up: Up

    @property
    def label(self) -> str:
        return f"{self.version:04d}_{self.name}"


#: Applied in list order; version numbers must be contiguous from 1.
#: Note for the bootstrap rule (see hosted/pg.py): a pre-framework
#: database is always recorded at version 1 regardless of which
#: point-in-time schema.py it actually last ran (some may already have
#: `cancel_requested`/`owner_epoch`/`edge_fires` from the old
#: idempotent-apply model, some may not) — every migration after 1
#: MUST stay additive/idempotent (`IF NOT EXISTS`) so it's a safe
#: no-op either way. Each of 0002-0006 is a worked example of "fold a
#: landed PR's additive schema.py lines into their own numbered
#: migration"; 0007 is the "drop a column" worked example (see its own
#: module docstring); 0008 (workflow_revisions) is the "new table +
#: backfill of pre-existing rows" worked example (see its own module
#: docstring); 0009 adds the `schedule` trigger's binding table (PR
#: 5.2, renumbered around 0008 at rebase — see that module's
#: docstring); the next one to land gets 0010.
MIGRATIONS: list[Migration] = [
    Migration(version=1, name=_0001_baseline.NAME, up=_0001_baseline.up),
    Migration(version=2, name=_0002_key_rotation.NAME, up=_0002_key_rotation.up),
    Migration(version=3, name=_0003_run_cancel.NAME, up=_0003_run_cancel.up),
    Migration(
        version=4,
        name=_0004_owner_epoch_edge_fires.NAME,
        up=_0004_owner_epoch_edge_fires.up,
    ),
    Migration(version=5, name=_0005_tenant_limits.NAME, up=_0005_tenant_limits.up),
    Migration(version=6, name=_0006_claim_cap_index.NAME, up=_0006_claim_cap_index.up),
    Migration(
        version=7,
        name=_0007_drop_edge_fires_json.NAME,
        up=_0007_drop_edge_fires_json.up,
    ),
    Migration(
        version=8,
        name=_0008_workflow_revisions.NAME,
        up=_0008_workflow_revisions.up,
    ),
    Migration(
        version=9,
        name=_0009_workflow_schedules.NAME,
        up=_0009_workflow_schedules.up,
    ),
]

assert [m.version for m in MIGRATIONS] == list(range(1, len(MIGRATIONS) + 1)), (
    "migration versions must be contiguous starting at 1"
)

#: Table 0001 creates that no earlier ("pre-framework") schema lacks —
#: probed by hosted/pg.py to bootstrap an existing database to version
#: 1 without re-running 0001's DDL.
BOOTSTRAP_PROBE_TABLE = "tenants"

__all__ = ["BOOTSTRAP_PROBE_TABLE", "MIGRATIONS", "Migration"]
