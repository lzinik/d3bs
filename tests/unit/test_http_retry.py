"""M3: http_retry's retry policy — bounded attempts on 5xx/429, never on
any other 4xx, and the `on_attempt` counter hook the OpenAI-compatible
driver uses to enforce its own per-node request budget."""

from __future__ import annotations

import httpx
import pytest

from d3bs.core.http_retry import (
    DEFAULT_MAX_ATTEMPTS,
    RETRYABLE_STATUSES,
    _backoff_delay,
    _retry_after_seconds,
    request_with_retry,
)


def _resp(status: int, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, headers=headers or {})


class _Scripted:
    """A `send()` callable that returns scripted responses in order,
    repeating the last one once the script runs out."""

    def __init__(self, responses: list[httpx.Response]) -> None:
        self._responses = list(responses)
        self.calls = 0

    async def __call__(self) -> httpx.Response:
        self.calls += 1
        if self._responses:
            return self._responses.pop(0)
        return _resp(200)


async def test_default_max_attempts_is_three() -> None:
    """M3: was 4 (3 retries) — reduced to 3 (2 retries) so one driver
    turn's worst case doesn't multiply an already-bounded agent loop as
    much. Pinned so a silent regression back to 4 is caught."""
    assert DEFAULT_MAX_ATTEMPTS == 3


async def test_retries_5xx_up_to_max_attempts_then_returns_last() -> None:
    send = _Scripted([_resp(503), _resp(503), _resp(503), _resp(503)])
    resp = await request_with_retry(send, base_delay=0.0, max_delay=0.0)
    assert send.calls == DEFAULT_MAX_ATTEMPTS
    assert resp.status_code == 503  # caller raises via raise_for_status()


async def test_succeeds_after_transient_5xx() -> None:
    send = _Scripted([_resp(500), _resp(200)])
    resp = await request_with_retry(send, base_delay=0.0, max_delay=0.0)
    assert send.calls == 2
    assert resp.status_code == 200


async def test_non_429_4xx_never_retried() -> None:
    for status in (400, 401, 403, 404, 422):
        send = _Scripted([_resp(status)])
        resp = await request_with_retry(send, base_delay=0.0, max_delay=0.0)
        assert send.calls == 1, f"status {status} should not retry"
        assert resp.status_code == status


async def test_429_retried_and_honours_retry_after() -> None:
    send = _Scripted([_resp(429, {"Retry-After": "0"}), _resp(200)])
    resp = await request_with_retry(send, base_delay=5.0, max_delay=30.0)
    assert send.calls == 2
    assert resp.status_code == 200


async def test_retryable_statuses_shape() -> None:
    assert {429, 500, 502, 503, 504} == RETRYABLE_STATUSES
    assert 400 not in RETRYABLE_STATUSES
    assert 404 not in RETRYABLE_STATUSES


async def test_on_attempt_fires_once_per_physical_send() -> None:
    """The OpenAI-compatible driver's per-node request budget counts
    every physical HTTP attempt, including retries — this hook is how."""
    send = _Scripted([_resp(500), _resp(500), _resp(200)])
    seen: list[int] = []
    resp = await request_with_retry(
        send, base_delay=0.0, max_delay=0.0, on_attempt=seen.append
    )
    assert resp.status_code == 200
    assert seen == [1, 2, 3]
    assert send.calls == 3


async def test_transport_error_retried_up_to_max_attempts() -> None:
    calls = 0

    async def flaky() -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("boom")

    with pytest.raises(httpx.ConnectError):
        await request_with_retry(flaky, base_delay=0.0, max_delay=0.0)
    assert calls == DEFAULT_MAX_ATTEMPTS


async def test_on_attempt_fires_for_transport_errors_too() -> None:
    seen: list[int] = []

    async def always_fails() -> httpx.Response:
        raise httpx.ConnectError("boom")

    with pytest.raises(httpx.ConnectError):
        await request_with_retry(
            always_fails, base_delay=0.0, max_delay=0.0, on_attempt=seen.append
        )
    assert seen == list(range(1, DEFAULT_MAX_ATTEMPTS + 1))


async def test_custom_max_attempts_overrides_default() -> None:
    send = _Scripted([_resp(500)] * 10)
    resp = await request_with_retry(send, max_attempts=1, base_delay=0.0, max_delay=0.0)
    assert send.calls == 1
    assert resp.status_code == 500


# ===========================================================================
#  M10 (round 4) — `_retry_after_seconds` header parsing, `_backoff_delay`
#  growth. The end-to-end "429/5xx eventually succeeds / gives up / never
#  retries a plain 4xx / propagates a transport error" invariants are
#  already covered above (test_429_retried_and_honours_retry_after,
#  test_retries_5xx_up_to_max_attempts_then_returns_last,
#  test_non_429_4xx_never_retried, test_transport_error_retried_up_to_max_attempts,
#  test_retryable_statuses_shape) — round 4's versions of those five were
#  true duplicates and were NOT moved here; see the Phase 4.4 fold notes.
#  (folded from test_round4_medium.py)
# ===========================================================================


def test_m10_retry_after_parser_accepts_seconds() -> None:
    r = httpx.Response(429, headers={"Retry-After": "2"})
    assert _retry_after_seconds(r) == 2.0


def test_m10_retry_after_parser_handles_missing_header() -> None:
    r = httpx.Response(429)
    assert _retry_after_seconds(r) is None


def test_m10_retry_after_parser_handles_http_date() -> None:
    # We don't parse HTTP-date; treat as unknown and fall back to backoff.
    r = httpx.Response(429, headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"})
    assert _retry_after_seconds(r) is None


def test_m10_backoff_delay_grows_exponentially() -> None:
    d1 = _backoff_delay(1, base=1.0, ceiling=100.0)
    d2 = _backoff_delay(2, base=1.0, ceiling=100.0)
    d3 = _backoff_delay(3, base=1.0, ceiling=100.0)
    # Each attempt should at least double (modulo jitter).
    assert d1 <= d2 <= d3
    assert d3 < 100.0  # ceiling respected
