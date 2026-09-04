"""``GET /api/schedules`` — the ``schedule`` trigger's binding list
(PR 5.2, plan §5 Phase 5).

Mode-agnostic, like ``api/workflows.py``'s schedule sync: ``store_for``
already resolves to the right backend (single-tenant SQLite in web
mode, tenant-scoped Postgres in serve mode) — this router owns no
storage of its own.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request

from .auth import require_token
from .runs import store_for as _store

router = APIRouter(dependencies=[Depends(require_token)])


@router.get("/schedules")
async def list_schedules(request: Request) -> dict[str, list[dict[str, Any]]]:
    schedules = await _store(request).list_schedules()
    return {
        "schedules": [
            {
                "workflow_name": s.workflow_name,
                "cron": s.cron,
                "timezone": s.timezone,
                "next_fire_at": s.next_fire_at.isoformat() if s.next_fire_at else None,
                "last_fired_at": s.last_fired_at.isoformat() if s.last_fired_at else None,
                "last_run_id": s.last_run_id,
                "enabled": s.enabled,
            }
            for s in schedules
        ]
    }
