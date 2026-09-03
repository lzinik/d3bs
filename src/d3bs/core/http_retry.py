"""Shared httpx helpers — retry with exponential backoff on 429 / 5xx.

Used by the Jira and GitLab clients so both have consistent rate-limit and
transient-error handling. Intentionally minimal: no circuit-breaker, no
adaptive cool-down. We retry a bounded number of times, respect any
`Retry-After` header the server sends, and give up cleanly.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable

import httpx

_log = logging.getLogger(__name__)


# M3: was 4 (3 retries) — a single LLM-driver turn stacking 4 attempts
# on top of a 40+-turn agent loop was the worst-case multiplier the
# 2026-09-02 review flagged. 3 (2 retries) still absorbs one 5xx blip
# and a rate-limit backoff without amplifying a hot loop nearly as
# much; the openai-compatible driver's own per-node request budget
# (``LLMConfig.per_node_request_budget``) is the real ceiling on total
# HTTP requests for a node regardless of this constant.
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_BASE_DELAY_SECONDS = 0.5
DEFAULT_MAX_DELAY_SECONDS = 30.0

# HTTP status codes that merit an automatic retry. 429 is rate-limit (honour
# Retry-After). 502/503/504 are typical transient upstream failures. Every
# other 4xx (400/401/403/404/422/...) is never retried — it means the
# request itself is wrong, not that the server is transiently unavailable.
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})


def _retry_after_seconds(response: httpx.Response) -> float | None:
    """Parse an RFC 7231 `Retry-After` header as seconds.

    Returns None if the header is missing or unparseable (e.g. an HTTP-date,
    which we don't bother parsing — the caller will use its backoff instead).
    """
    raw = response.headers.get("Retry-After")
    if not raw:
        return None
    try:
        return max(0.0, float(raw.strip()))
    except ValueError:
        return None


async def request_with_retry(
    send: Callable[[], Awaitable[httpx.Response]],
    *,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    base_delay: float = DEFAULT_BASE_DELAY_SECONDS,
    max_delay: float = DEFAULT_MAX_DELAY_SECONDS,
    label: str = "http request",
    on_attempt: Callable[[int], None] | None = None,
) -> httpx.Response:
    """Run `send()` with retry on transient errors.

    Retries on `httpx.TransportError` (connection-level issues) and on
    responses whose status code is in `RETRYABLE_STATUSES`. Honours any
    `Retry-After` header on 429 responses. Exponential backoff with a small
    random jitter to avoid thundering herds when many workers hit the same
    provider simultaneously.

    ``on_attempt(attempt_number)``, if given, fires just before every
    physical send (the first try and every retry) — a caller-owned
    counter hook. The OpenAI-compatible LLM driver uses it to enforce a
    per-node HTTP request budget across a whole multi-turn stage, which
    this function has no notion of on its own (M3).
    """
    attempt = 0
    while True:
        attempt += 1
        if on_attempt is not None:
            on_attempt(attempt)
        try:
            resp = await send()
        except httpx.TransportError as e:
            if attempt >= max_attempts:
                raise
            delay = _backoff_delay(attempt, base_delay, max_delay)
            _log.warning(
                "%s transport error on attempt %d/%d (%s); retrying in %.2fs",
                label,
                attempt,
                max_attempts,
                e,
                delay,
            )
            await asyncio.sleep(delay)
            continue

        if resp.status_code not in RETRYABLE_STATUSES:
            return resp

        if attempt >= max_attempts:
            return resp  # let caller raise via raise_for_status()

        # For 429, try to honour Retry-After. Otherwise exponential backoff.
        server_delay = _retry_after_seconds(resp) if resp.status_code == 429 else None
        delay = (
            min(server_delay, max_delay) if server_delay is not None
            else _backoff_delay(attempt, base_delay, max_delay)
        )
        _log.warning(
            "%s got %d on attempt %d/%d; retrying in %.2fs",
            label,
            resp.status_code,
            attempt,
            max_attempts,
            delay,
        )
        await asyncio.sleep(delay)


def _backoff_delay(attempt: int, base: float, ceiling: float) -> float:
    """Exponential backoff: base * 2^(attempt-1), capped, with jitter."""
    raw = base * (2 ** (attempt - 1))
    capped = min(raw, ceiling)
    # 0-25% random jitter (de-sync parallel retries).
    jitter = capped * 0.25 * random.random()
    return capped + jitter


__all__ = [
    "request_with_retry",
    "RETRYABLE_STATUSES",
    "DEFAULT_MAX_ATTEMPTS",
]
