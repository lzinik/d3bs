"""``core/telemetry.py`` — the OTel-shaped facade + Prometheus metric
catalog behind ``GET /metrics`` (plan §5 Phase 4, §3 item 9).

No real ``opentelemetry`` SDK/exporter or ``prometheus_client`` install
is required: the OTel-gated path is exercised via a fake backend
injected through the module's own test seam
(``set_test_backend``/``set_test_metrics_backend``), and the
disabled/no-op paths are exercised against whatever is (or is not)
actually importable in this environment — this repo's dev venv happens
to have ``opentelemetry-api`` but NOT ``opentelemetry-sdk``/the OTLP
exporter (the ``d3bs[otel]`` extra), which is itself a useful real-world
case: "importable but not enabled enough" must still be a silent no-op,
never a crash.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from typing import Any

import pytest

from d3bs.core import telemetry


@pytest.fixture(autouse=True)
def _clean_telemetry_state() -> Iterator[None]:
    telemetry.reset_for_test()
    yield
    telemetry.reset_for_test()


# ---------------------------------------------------------------------------
#  Disabled / no-op behaviour
# ---------------------------------------------------------------------------


def test_span_is_a_true_noop_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("D3BS_OTEL_ENABLED", raising=False)
    with telemetry.span("d3bs.run", run_id="r1") as sp:
        sp.set_attribute("status", "done")  # must not raise
    # No SDK-only module should ever have been imported by a disabled span.
    assert "opentelemetry.sdk" not in sys.modules


def test_span_disabled_propagates_exceptions() -> None:
    with pytest.raises(ValueError), telemetry.span("d3bs.node", node="n1"):
        raise ValueError("boom")


def test_counter_and_histogram_are_silent_noops_when_nothing_active() -> None:
    # No backend, no test seam, prometheus_client not installed in this
    # env — must not raise.
    telemetry.counter("d3bs_runs_total").add(1, mode="web", status="done")
    telemetry.histogram("d3bs_node_duration_seconds").record(0.5)
    telemetry.gauge("d3bs_active_runs").set(3)


def test_otel_enabled_but_sdk_missing_falls_back_to_noop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """This dev venv has opentelemetry-api but not opentelemetry-sdk —
    D3BS_OTEL_ENABLED=1 must degrade to a no-op, not raise, and must
    cache the failure so it doesn't retry the (expensive) import on
    every call."""
    pytest.importorskip("opentelemetry")
    if _sdk_available():
        pytest.skip("opentelemetry-sdk is installed in this environment")
    monkeypatch.setenv("D3BS_OTEL_ENABLED", "1")
    with telemetry.span("d3bs.run", run_id="r1") as sp:
        sp.set_attribute("status", "done")
    assert telemetry._otel_backend_failed is True
    assert telemetry._otel_backend is None
    # Second call must not re-attempt the import (cached failure).
    with telemetry.span("d3bs.run", run_id="r2"):
        pass


def _sdk_available() -> bool:
    try:
        import opentelemetry.sdk.trace  # noqa: F401
    except ImportError:
        return False
    return True


# ---------------------------------------------------------------------------
#  Fake OTel backend (test seam)
# ---------------------------------------------------------------------------


class _FakeSpan:
    def __init__(self, name: str, attrs: dict[str, Any]) -> None:
        self.name = name
        self.attrs = dict(attrs)
        self.exc: BaseException | None = None

    def set_attribute(self, key: str, value: Any) -> None:
        self.attrs[key] = value


class _FakeBackend:
    def __init__(self) -> None:
        self.spans: list[_FakeSpan] = []
        self.counters: list[tuple[str, float, dict[str, str]]] = []
        self.histograms: list[tuple[str, float, dict[str, str]]] = []

    def start_span(self, name: str, attrs: dict[str, Any]) -> Any:
        span = _FakeSpan(name, attrs)
        self.spans.append(span)
        return _fake_span_cm(span)

    def counter_add(self, name: str, amount: float, labels: dict[str, str]) -> None:
        self.counters.append((name, amount, dict(labels)))

    def histogram_record(self, name: str, value: float, labels: dict[str, str]) -> None:
        self.histograms.append((name, value, dict(labels)))


class _fake_span_cm:
    def __init__(self, span: _FakeSpan) -> None:
        self._span = span

    def __enter__(self) -> _FakeSpan:
        return self._span

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._span.exc = exc
        return False  # never swallow


def test_fake_backend_records_span_attrs_and_status() -> None:
    backend = _FakeBackend()
    telemetry.set_test_backend(backend)
    with telemetry.span("d3bs.run", run_id="r1", mode="web") as sp:
        sp.set_attribute("status", "done")
    assert len(backend.spans) == 1
    assert backend.spans[0].name == "d3bs.run"
    assert backend.spans[0].attrs == {"run_id": "r1", "mode": "web", "status": "done"}
    assert backend.spans[0].exc is None


def test_fake_backend_records_exception_and_reraises() -> None:
    backend = _FakeBackend()
    telemetry.set_test_backend(backend)
    with pytest.raises(RuntimeError), telemetry.span("d3bs.node", node="n1"):
        raise RuntimeError("kaboom")
    assert isinstance(backend.spans[0].exc, RuntimeError)


def test_fake_backend_counter_and_histogram() -> None:
    backend = _FakeBackend()
    telemetry.set_test_backend(backend)
    telemetry.counter("d3bs_llm_requests_total").add(1, provider="anthropic")
    telemetry.histogram("d3bs_llm_request_seconds").record(1.25, provider="anthropic")
    assert backend.counters == [("d3bs_llm_requests_total", 1, {"provider": "anthropic"})]
    assert backend.histograms == [
        ("d3bs_llm_request_seconds", 1.25, {"provider": "anthropic"})
    ]


def test_set_test_backend_none_restores_normal_gate() -> None:
    telemetry.set_test_backend(_FakeBackend())
    telemetry.set_test_backend(None)
    with telemetry.span("d3bs.run", run_id="r1") as sp:
        sp.set_attribute("status", "done")  # no-op again, no crash


# ---------------------------------------------------------------------------
#  Prometheus metrics backend (test seam)
# ---------------------------------------------------------------------------


class _FakeMetricsBackend:
    def __init__(self) -> None:
        self.counters: list[tuple[str, float, dict[str, str]]] = []
        self.histograms: list[tuple[str, float, dict[str, str]]] = []
        self.gauges: list[tuple[str, float, dict[str, str]]] = []

    def counter_add(self, name: str, amount: float, labels: dict[str, str]) -> None:
        self.counters.append((name, amount, dict(labels)))

    def histogram_record(self, name: str, value: float, labels: dict[str, str]) -> None:
        self.histograms.append((name, value, dict(labels)))

    def gauge_set(self, name: str, value: float, labels: dict[str, str]) -> None:
        self.gauges.append((name, value, dict(labels)))

    def render(self) -> tuple[bytes, str]:
        return b"# fake\n", "text/plain"


def test_metrics_backend_none_when_nothing_available(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Deterministic regardless of whether prometheus_client happens to
    # be installed in whatever environment runs this test (e.g. a
    # full-extras venv assembled to verify the otel/metrics extras
    # themselves) — force the import to fail the way Python's own
    # import system does for an absent package, rather than relying on
    # ambient absence.
    monkeypatch.setitem(sys.modules, "prometheus_client", None)
    assert telemetry.render_prometheus_metrics() is None


def test_fake_metrics_backend_render_and_recording() -> None:
    fake = _FakeMetricsBackend()
    telemetry.set_test_metrics_backend(fake)
    telemetry.counter("d3bs_runs_total").add(1, mode="serve", status="done")
    telemetry.gauge("d3bs_active_runs").set(2)
    assert fake.counters == [("d3bs_runs_total", 1, {"mode": "serve", "status": "done"})]
    assert fake.gauges == [("d3bs_active_runs", 2, {})]
    rendered = telemetry.render_prometheus_metrics()
    assert rendered == (b"# fake\n", "text/plain")


def test_counter_dual_writes_to_both_backends_independently() -> None:
    span_backend = _FakeBackend()
    metrics_backend = _FakeMetricsBackend()
    telemetry.set_test_backend(span_backend)
    telemetry.set_test_metrics_backend(metrics_backend)
    telemetry.counter("d3bs_node_executions_total").add(1, kind="action", status="ok")
    assert span_backend.counters == [
        ("d3bs_node_executions_total", 1, {"kind": "action", "status": "ok"})
    ]
    assert metrics_backend.counters == [
        ("d3bs_node_executions_total", 1, {"kind": "action", "status": "ok"})
    ]


def test_gauge_never_reaches_the_otel_backend() -> None:
    span_backend = _FakeBackend()
    metrics_backend = _FakeMetricsBackend()
    telemetry.set_test_backend(span_backend)
    telemetry.set_test_metrics_backend(metrics_backend)
    telemetry.gauge("d3bs_worker_active_drives").set(1)
    assert metrics_backend.gauges == [("d3bs_worker_active_drives", 1, {})]
    # The OTel-side fake backend has no gauge concept at all — nothing
    # should have touched it.
    assert span_backend.counters == []
    assert span_backend.histograms == []


def test_recording_never_raises_even_if_backend_is_broken() -> None:
    class _Broken:
        def counter_add(self, *a: Any, **k: Any) -> None:
            raise RuntimeError("backend exploded")

        def histogram_record(self, *a: Any, **k: Any) -> None:
            raise RuntimeError("backend exploded")

    telemetry.set_test_backend(_Broken())
    telemetry.counter("d3bs_runs_total").add(1, mode="web", status="done")
    telemetry.histogram("d3bs_node_duration_seconds").record(1.0)


# ---------------------------------------------------------------------------
#  current_trace_context (log.py's hook)
# ---------------------------------------------------------------------------


def test_current_trace_context_none_when_inactive() -> None:
    assert telemetry.current_trace_context() is None


def test_current_trace_context_uses_test_backend_hook_if_present() -> None:
    class _WithCtx(_FakeBackend):
        def current_trace_context(self) -> dict[str, str]:
            return {"trace_id": "abc", "span_id": "def"}

    telemetry.set_test_backend(_WithCtx())
    assert telemetry.current_trace_context() == {"trace_id": "abc", "span_id": "def"}


def test_log_event_threads_trace_context_when_active(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    from d3bs.core.log import log_event

    class _WithCtx(_FakeBackend):
        def current_trace_context(self) -> dict[str, str]:
            return {"trace_id": "abc123", "span_id": "def456"}

    telemetry.set_test_backend(_WithCtx())
    logger = logging.getLogger("d3bs.test.telemetry")
    with caplog.at_level(logging.INFO, logger=logger.name):
        log_event(logger, logging.INFO, "test.event", run_id="r1")
    record = caplog.records[-1]
    assert record.trace_id == "abc123"
    assert record.span_id == "def456"
    assert record.run_id == "r1"


def test_log_event_omits_trace_context_when_inactive(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    from d3bs.core.log import log_event

    logger = logging.getLogger("d3bs.test.telemetry2")
    with caplog.at_level(logging.INFO, logger=logger.name):
        log_event(logger, logging.INFO, "test.event", run_id="r1")
    record = caplog.records[-1]
    assert not hasattr(record, "trace_id")
