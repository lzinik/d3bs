"""``GET /metrics`` (plan §5 Phase 4, §3 item 9): Prometheus text
exposition via ``prometheus_client`` when installed, else 501 with a
clear body; bearer-protected by the same auth as ``/api/*`` unless
``D3BS_METRICS_PUBLIC=1``.

The 501 path forces ``prometheus_client`` to look absent via
``sys.modules`` (deterministic regardless of whether this environment
actually has it installed — e.g. a full-extras venv assembled to
verify the ``otel``/``metrics`` extras themselves); the 200 path is
exercised via ``telemetry.set_test_metrics_backend`` (the same seam
``test_telemetry.py`` uses) rather than requiring the extra installed.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from d3bs.core import telemetry

from .test_api_auth import TOKEN, make_client, make_runtime_builder  # noqa: F401
from .test_api_workflows import _app


@pytest.fixture(autouse=True)
def _clean_telemetry() -> Iterator[None]:
    telemetry.reset_for_test()
    yield
    telemetry.reset_for_test()


class _FakeMetricsBackend:
    def __init__(self) -> None:
        self.gauges: list[tuple[str, float, dict[str, str]]] = []

    def counter_add(self, *a: Any, **k: Any) -> None:
        pass

    def histogram_record(self, *a: Any, **k: Any) -> None:
        pass

    def gauge_set(self, name: str, value: float, labels: dict[str, str]) -> None:
        self.gauges.append((name, value, dict(labels)))

    def render(self) -> tuple[bytes, str]:
        return b"d3bs_active_runs 0\n", "text/plain; version=0.0.4"


async def test_metrics_requires_auth_by_default(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        r = await client.get("/metrics")
        assert r.status_code == 401


async def test_metrics_501_without_prometheus_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "prometheus_client", None)
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        r = await client.get(
            "/metrics", headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert r.status_code == 501
        assert "prometheus_client" in r.text
        assert "d3bs[metrics]" in r.text


async def test_metrics_200_with_fake_backend(tmp_path: Path) -> None:
    telemetry.set_test_metrics_backend(_FakeMetricsBackend())
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        r = await client.get(
            "/metrics", headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert r.status_code == 200
        assert r.text == "d3bs_active_runs 0\n"
        assert r.headers["content-type"].startswith("text/plain")


async def test_metrics_public_bypasses_auth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("D3BS_METRICS_PUBLIC", "1")
    telemetry.set_test_metrics_backend(_FakeMetricsBackend())
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        r = await client.get("/metrics")
        assert r.status_code == 200


async def test_metrics_reports_active_run_gauge_from_run_tasks(tmp_path: Path) -> None:
    fake = _FakeMetricsBackend()
    telemetry.set_test_metrics_backend(fake)
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        t1 = asyncio.create_task(asyncio.sleep(1000))
        t2 = asyncio.create_task(asyncio.sleep(1000))
        app.state.run_tasks["fake-run-1"] = t1
        app.state.run_tasks["fake-run-2"] = t2
        try:
            r = await client.get(
                "/metrics", headers={"Authorization": f"Bearer {TOKEN}"}
            )
            assert r.status_code == 200
        finally:
            app.state.run_tasks.pop("fake-run-1", None)
            app.state.run_tasks.pop("fake-run-2", None)
            t1.cancel()
            t2.cancel()
    assert ("d3bs_active_runs", 2, {}) in fake.gauges
