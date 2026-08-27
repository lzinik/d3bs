"""Per-tenant managed-inference billing statement (hosted serve mode).

Web mode answers 501 (route exists, backend absent) — the same pattern
as the context store. No ``d3bs.hosted`` imports here (no-SDK leg +
import gate): the billing service is read from ``app.state.billing``,
typed ``Any``.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from .auth import require_token

router = APIRouter(dependencies=[Depends(require_token)])


def _billing(request: Request) -> Any:
    billing = getattr(request.app.state, "billing", None)
    if billing is None:
        raise HTTPException(
            status_code=501,
            detail="billing is available in hosted serve mode only",
        )
    return billing


@router.get("/billing")
async def billing_summary(request: Request) -> dict[str, Any]:
    tenant_id = str(request.state.principal.tenant_id)
    return await _billing(request).summary(tenant_id)
