"""Managed-inference billing v1: the token ledger, monthly quotas, and
admission control for the platform-credential (``llm_managed``) path.

The ledger has two halves: node-execution tokens of managed runs (the
same join ``usage_summary`` uses) plus the ``usage_events`` table where
builder/copilot and embedding calls — previously log-lines only — now
persist. Periods are calendar months (UTC). ``tenants.
managed_token_quota`` is NULL for unlimited and gates ONLY the managed
path: BYO tenants are never blocked, in-flight runs finish (their own
limits bound them), and enforcement is admission control — interactive
calls get 402, webhook-dispatched runs park until the period resets,
managed embeds skip softly.

Tokens are the truth; pricing is optional presentation via
``D3BS_BILLING_PRICE_INPUT_PER_MTOK`` / ``_OUTPUT_PER_MTOK`` /
``_CURRENCY``.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Any

import asyncpg

if TYPE_CHECKING:
    from .secrets import TenantCredentialStore

#: status_reason prefix for quota-parked runs — the worker's resume
#: path re-checks quota for exactly these.
QUOTA_REASON_PREFIX = "managed quota exhausted"


def period_start(now: datetime) -> datetime:
    """Start of the calendar month (UTC) containing ``now``."""
    now = now.astimezone(UTC)
    return datetime(now.year, now.month, 1, tzinfo=UTC)


def next_reset(now: datetime) -> datetime:
    """Start of the NEXT calendar month (UTC) — when quota replenishes."""
    start = period_start(now)
    if start.month == 12:
        return datetime(start.year + 1, 1, 1, tzinfo=UTC)
    return datetime(start.year, start.month + 1, 1, tzinfo=UTC)


def quota_reason(now: datetime) -> str:
    return f"{QUOTA_REASON_PREFIX}; resumes {next_reset(now):%Y-%m-%d}"


def price(used_input: int, used_output: int) -> dict[str, Any] | None:
    """Optional priced statement from operator env; None when unset.

    Rates are per million tokens; Decimal math, 2-place rounding.
    """
    rate_in = os.environ.get("D3BS_BILLING_PRICE_INPUT_PER_MTOK")
    rate_out = os.environ.get("D3BS_BILLING_PRICE_OUTPUT_PER_MTOK")
    if not rate_in and not rate_out:
        return None
    try:
        d_in = Decimal(rate_in) if rate_in else Decimal(0)
        d_out = Decimal(rate_out) if rate_out else Decimal(0)
    except ArithmeticError:
        return None
    mtok = Decimal(1_000_000)
    amount = (Decimal(used_input) / mtok * d_in) + (
        Decimal(used_output) / mtok * d_out
    )
    return {
        "amount": str(amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
        "currency": os.environ.get("D3BS_BILLING_CURRENCY", "USD"),
        "input_per_mtok": str(d_in),
        "output_per_mtok": str(d_out),
    }


class BillingService:
    """Pool-bound billing facade — the serve app exposes it on
    ``app.state.billing`` (the api/ layer stays hosted-import-free)."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def record_event(
        self,
        tenant_id: str,
        *,
        source: str,
        purpose: str,
        llm_managed: bool,
        input_tokens: int,
        output_tokens: int,
        partial: bool = False,
    ) -> None:
        """``partial=True`` (M5) marks a row billed from a driver's
        accumulated-so-far counters after the caller (an HTTP client,
        typically) disconnected mid-turn — the token counts are real
        but reflect less than the model would have produced had the
        turn run to completion."""
        await self._pool.execute(
            "INSERT INTO usage_events"
            " (tenant_id, source, purpose, llm_managed, input_tokens,"
            "  output_tokens, partial)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7)",
            tenant_id,
            source,
            purpose,
            llm_managed,
            int(input_tokens),
            int(output_tokens),
            partial,
        )

    async def managed_used(
        self, tenant_id: str, since: datetime, until: datetime
    ) -> dict[str, Any]:
        """Managed tokens spent in the window, broken down by surface."""

        def col(key: str) -> str:
            # usage_summary's jsonb-guarded cast (store.py) — one odd
            # payload must never 500 a statement.
            return (
                "COALESCE(SUM(CASE WHEN jsonb_typeof(e.token_usage_json::jsonb"
                f"->'{key}') = 'number' THEN (e.token_usage_json::jsonb"
                f"->>'{key}')::bigint ELSE 0 END), 0)"
            )

        run_row = await self._pool.fetchrow(
            f"SELECT {col('input_tokens')} AS input_tokens,"
            f" {col('output_tokens')} AS output_tokens"
            " FROM node_executions e JOIN workflow_runs r USING (run_id)"
            " WHERE e.token_usage_json IS NOT NULL AND r.llm_managed"
            "  AND e.tenant_id = $1 AND e.started_at >= $2 AND e.started_at < $3",
            tenant_id,
            since,
            until,
        )
        event_rows = await self._pool.fetch(
            "SELECT source, COALESCE(SUM(input_tokens), 0) AS input_tokens,"
            " COALESCE(SUM(output_tokens), 0) AS output_tokens"
            " FROM usage_events"
            " WHERE tenant_id = $1 AND llm_managed"
            "  AND created_at >= $2 AND created_at < $3"
            " GROUP BY source",
            tenant_id,
            since,
            until,
        )
        assert run_row is not None
        runs = {
            "input_tokens": int(run_row["input_tokens"]),
            "output_tokens": int(run_row["output_tokens"]),
        }
        by_source = {
            r["source"]: {
                "input_tokens": int(r["input_tokens"]),
                "output_tokens": int(r["output_tokens"]),
            }
            for r in event_rows
        }
        zero = {"input_tokens": 0, "output_tokens": 0}
        builder = by_source.get("builder", zero)
        embeddings = by_source.get("embeddings", zero)
        total_input = (
            runs["input_tokens"]
            + builder["input_tokens"]
            + embeddings["input_tokens"]
        )
        total_output = (
            runs["output_tokens"]
            + builder["output_tokens"]
            + embeddings["output_tokens"]
        )
        return {
            "runs": runs,
            "builder": builder,
            "embeddings": embeddings,
            "total_input_tokens": total_input,
            "total_output_tokens": total_output,
            "total_tokens": total_input + total_output,
        }

    async def quota_state(
        self, tenant_id: str, *, now: datetime | None = None
    ) -> dict[str, Any]:
        now = now or datetime.now(UTC)
        start, reset = period_start(now), next_reset(now)
        quota = await self._pool.fetchval(
            "SELECT managed_token_quota FROM tenants WHERE tenant_id = $1",
            tenant_id,
        )
        used = await self.managed_used(tenant_id, start, reset)
        total = used["total_tokens"]
        return {
            "quota": int(quota) if quota is not None else None,
            "used": used,
            "remaining": max(0, int(quota) - total) if quota is not None else None,
            "exhausted": quota is not None and total >= int(quota),
            "period_start": start,
            "next_reset": reset,
        }

    async def quota_error_if_exhausted(self, tenant_id: str) -> str | None:
        """402 detail when the tenant's managed quota is spent, else None.

        Callers use this when they already KNOW the work would be
        managed (builder/dispatch — resolve_tenant_config said so).
        """
        state = await self.quota_state(tenant_id)
        if state["exhausted"]:
            return (
                f"{QUOTA_REASON_PREFIX} "
                f"({state['used']['total_tokens']}/{state['quota']} tokens "
                f"this period); resets {state['next_reset']:%Y-%m-%d}"
            )
        return None

    async def managed_admission_error(
        self,
        cred_store: TenantCredentialStore,
        tenant_id: str,
        *,
        accessor: str = "serve:quota",
    ) -> str | None:
        """The trigger-endpoint check: 402 detail only when the run
        WOULD be managed (no BYO llm credential, platform env set) and
        the quota is spent. BYO short-circuits before any quota SQL."""
        if not os.environ.get("D3BS_PLATFORM_LLM_BASE_URL"):
            return None
        key = await cred_store.resolve(tenant_id, "llm.api_key", accessor=accessor)
        base = await cred_store.resolve(tenant_id, "llm.base_url", accessor=accessor)
        if key or base:
            return None  # BYO — never gated
        return await self.quota_error_if_exhausted(tenant_id)

    async def summary(self, tenant_id: str) -> dict[str, Any]:
        """The /api/billing statement for the current period."""
        state = await self.quota_state(tenant_id)
        used = state["used"]
        return {
            "period_start": state["period_start"].isoformat(),
            "next_reset": state["next_reset"].isoformat(),
            "quota": state["quota"],
            "remaining": state["remaining"],
            "exhausted": state["exhausted"],
            "used": used,
            "price": price(
                used["total_input_tokens"], used["total_output_tokens"]
            ),
        }
