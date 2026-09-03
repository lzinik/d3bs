"""``api/ratelimit.py`` — the token-bucket rate limiter (plan §5 Phase 4,
§3 item 10 "rate limiting ... on serve").

``TokenBucket`` itself is tested directly (deterministic, no real
sleeping — time is driven via monkeypatching ``time.monotonic`` inside
the module). The middleware is tested end-to-end against a tiny
Starlette app over ``httpx.ASGITransport``, mirroring the pattern
``tests/unit/test_serve_security_matrix.py`` already uses for
``create_app``.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from httpx import ASGITransport
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route

from d3bs.api import ratelimit as rl
from d3bs.core import telemetry
from d3bs.core.config import RateLimitConfig


@pytest.fixture(autouse=True)
def _clean_telemetry() -> Iterator[None]:
    telemetry.reset_for_test()
    yield
    telemetry.reset_for_test()


# ---------------------------------------------------------------------------
#  TokenBucket
# ---------------------------------------------------------------------------


class _FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


def _bucket(
    monkeypatch: pytest.MonkeyPatch, *, capacity: float, refill_per_second: float
) -> tuple[rl.TokenBucket, _FakeClock]:
    clock = _FakeClock()
    monkeypatch.setattr(rl.time, "monotonic", clock)
    bucket = rl.TokenBucket(capacity=capacity, refill_per_second=refill_per_second)
    return bucket, clock


def test_bucket_allows_up_to_capacity_then_rejects(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket, _clock = _bucket(monkeypatch, capacity=3, refill_per_second=1)
    for _ in range(3):
        allowed, retry_after = bucket.allow()
        assert allowed
        assert retry_after == 0.0
    allowed, retry_after = bucket.allow()
    assert not allowed
    assert retry_after > 0


def test_bucket_refills_over_time(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket, clock = _bucket(monkeypatch, capacity=2, refill_per_second=1)
    assert bucket.allow()[0]
    assert bucket.allow()[0]
    allowed, _ = bucket.allow()
    assert not allowed
    clock.advance(1.0)  # one token refills
    allowed, _ = bucket.allow()
    assert allowed
    allowed, _ = bucket.allow()
    assert not allowed


def test_bucket_never_refills_past_capacity(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket, clock = _bucket(monkeypatch, capacity=2, refill_per_second=100)
    clock.advance(1000)  # would overflow capacity without the min() clamp
    assert bucket.tokens <= 2
    assert bucket.allow()[0]
    assert bucket.allow()[0]
    assert not bucket.allow()[0]


def test_bucket_retry_after_reflects_deficit(monkeypatch: pytest.MonkeyPatch) -> None:
    bucket, _clock = _bucket(monkeypatch, capacity=1, refill_per_second=2)
    assert bucket.allow()[0]
    _allowed, retry_after = bucket.allow()
    assert retry_after == pytest.approx(0.5, rel=0.01)


# ---------------------------------------------------------------------------
#  Middleware, end to end
# ---------------------------------------------------------------------------


async def _ok(_request: Any) -> JSONResponse:
    return JSONResponse({"ok": True})


def _app(config: RateLimitConfig) -> Starlette:
    routes = [
        Route("/api/x", _ok),
        Route("/api/builder/plan", _ok, methods=["POST"]),
        Route("/api/workflows/{name}/trigger", _ok, methods=["POST"]),
        Route("/other", _ok),
    ]
    app = Starlette(routes=routes)
    app.add_middleware(rl.RateLimitMiddleware, config=config)
    return app


def _client(app: Starlette) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


@pytest.mark.asyncio
async def test_429_after_burst_with_retry_after_header() -> None:
    config = RateLimitConfig(enabled=True, rpm=60, burst=2, builder_rpm=60, builder_burst=2)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        r1 = await client.get("/api/x", headers=headers)
        r2 = await client.get("/api/x", headers=headers)
        r3 = await client.get("/api/x", headers=headers)
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 429
        assert "retry-after" in {k.lower() for k in r3.headers}
        assert int(r3.headers["retry-after"]) >= 1
        assert r3.json()["detail"] == "rate limit exceeded"


@pytest.mark.asyncio
async def test_non_api_paths_are_never_limited() -> None:
    config = RateLimitConfig(enabled=True, rpm=60, burst=1, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        for _ in range(5):
            r = await client.get("/other", headers=headers)
            assert r.status_code == 200


@pytest.mark.asyncio
async def test_disabled_config_never_limits() -> None:
    config = RateLimitConfig(enabled=False, rpm=60, burst=1, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        for _ in range(5):
            r = await client.get("/api/x", headers=headers)
            assert r.status_code == 200


@pytest.mark.asyncio
async def test_builder_bucket_is_separate_and_tighter() -> None:
    config = RateLimitConfig(enabled=True, rpm=600, burst=100, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        # The general bucket has plenty of headroom...
        for _ in range(10):
            r = await client.get("/api/x", headers=headers)
            assert r.status_code == 200
        # ...but the builder bucket (burst=1) is exhausted after one call.
        r1 = await client.post("/api/builder/plan", headers=headers)
        r2 = await client.post("/api/builder/plan", headers=headers)
        assert r1.status_code == 200
        assert r2.status_code == 429


@pytest.mark.asyncio
async def test_trigger_route_uses_the_builder_bucket() -> None:
    config = RateLimitConfig(enabled=True, rpm=600, burst=100, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        r1 = await client.post("/api/workflows/w1/trigger", headers=headers)
        r2 = await client.post("/api/workflows/w1/trigger", headers=headers)
        assert r1.status_code == 200
        assert r2.status_code == 429


@pytest.mark.asyncio
async def test_per_principal_isolation() -> None:
    config = RateLimitConfig(enabled=True, rpm=60, burst=1, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        r1 = await client.get("/api/x", headers={"Authorization": "Bearer tok-A"})
        r2 = await client.get("/api/x", headers={"Authorization": "Bearer tok-B"})
        assert r1.status_code == 200
        assert r2.status_code == 200  # a DIFFERENT bucket, not shared


@pytest.mark.asyncio
async def test_missing_auth_header_shares_one_anonymous_bucket() -> None:
    config = RateLimitConfig(enabled=True, rpm=60, burst=1, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        r1 = await client.get("/api/x")
        r2 = await client.get("/api/x")
        assert r1.status_code == 200
        assert r2.status_code == 429


@pytest.mark.asyncio
async def test_rejection_records_rate_limited_metric() -> None:
    class _FakeMetricsBackend:
        def __init__(self) -> None:
            self.counters: list[tuple[str, float, dict[str, str]]] = []

        def counter_add(self, name: str, amount: float, labels: dict[str, str]) -> None:
            self.counters.append((name, amount, dict(labels)))

        def histogram_record(self, *a: Any, **k: Any) -> None:
            pass

        def gauge_set(self, *a: Any, **k: Any) -> None:
            pass

        def render(self) -> tuple[bytes, str]:
            return b"", "text/plain"

    fake = _FakeMetricsBackend()
    telemetry.set_test_metrics_backend(fake)
    config = RateLimitConfig(enabled=True, rpm=60, burst=1, builder_rpm=60, builder_burst=1)
    async with _client(_app(config)) as client:
        headers = {"Authorization": "Bearer tok-1"}
        await client.get("/api/x", headers=headers)
        await client.get("/api/x", headers=headers)
    assert ("d3bs_rate_limited_total", 1, {"scope": "api"}) in fake.counters
