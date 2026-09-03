"""OpenTelemetry-shaped tracing/metrics facade + the Prometheus metric
catalog behind ``GET /metrics`` (plan §5 Phase 4, §3 item 9).

Two independently-gated subsystems live here, sharing one call-site API
(``span``/``counter``/``histogram``/``gauge``) so instrumentation is
written once at each call site:

1. **OTel export** (spans, plus the OTel-side mirror of counters/
   histograms) — a genuine NO-OP unless ``D3BS_OTEL_ENABLED=1`` AND the
   ``opentelemetry`` SDK + OTLP exporter packages are importable (the
   ``d3bs[otel]`` extra: ``opentelemetry-sdk``, ``opentelemetry-exporter-
   otlp``, on top of the always-present ``opentelemetry-api``). Exporter
   endpoint via the standard ``OTEL_EXPORTER_OTLP_ENDPOINT`` env var;
   resource ``service.name=d3bs-<mode>`` from ``D3BS_OTEL_SERVICE_MODE``
   (default ``"unknown"`` — set by the process entry points, e.g.
   ``d3bs web``/``d3bs serve``/``d3bs worker``).
2. **Prometheus metrics** (counters/gauges/histograms rendered by
   ``GET /metrics``) — gated ONLY by whether ``prometheus_client`` (the
   ``d3bs[metrics]`` extra) is importable, entirely independent of
   ``D3BS_OTEL_ENABLED``. ``counter()``/``histogram()`` calls feed BOTH
   subsystems (when each is active) from the one call site;
   ``gauge()`` feeds only the Prometheus side — the OTel facade this
   module exposes is deliberately span+counter+histogram only (a gauge
   is a fundamentally different, callback/observable-instrument shape
   in OTel's metrics API, which is more machinery than the two
   point-in-time gauges this codebase needs warrant).

Neither subsystem is imported at module level here, and this module is
the ONLY thing that ever imports either package — every call site
(``engine.py``, the drivers, ``api/app.py``, ``hosted/worker.py``) goes
through this facade and never touches ``opentelemetry``/
``prometheus_client`` directly, so neither package needs to be
installed for the rest of the codebase to import cleanly (mirrors the
``claude_agent_sdk`` lazy-import discipline enforced by
``tests/unit/test_workflow_import_clean.py``).

Test seam: ``set_test_backend``/``set_test_metrics_backend`` install a
fake backend that bypasses the enabled/importable gate entirely — used
by ``tests/unit/test_telemetry.py`` and ``tests/unit/test_api_metrics.py``
so neither the OTel SDK nor ``prometheus_client`` needs to be installed
to test the facade's own behaviour (only real end-to-end export is
untested here, by design — see those test files for the split).
"""

from __future__ import annotations

import contextlib
import logging
import os
import threading
from collections.abc import Iterator, Mapping
from typing import Any, Protocol

_log = logging.getLogger(__name__)

_ENV_ENABLED = "D3BS_OTEL_ENABLED"
_ENV_SERVICE_MODE = "D3BS_OTEL_SERVICE_MODE"


# ---------------------------------------------------------------------------
#  Metric catalog (Prometheus side) — name -> (kind, labelnames, help text)
# ---------------------------------------------------------------------------

_METRIC_SPECS: dict[str, tuple[str, tuple[str, ...], str]] = {
    "d3bs_runs_total": (
        "counter", ("mode", "status"),
        "Engine drives (execute/resume calls) completing, by delivery mode "
        "and resulting status (terminal statuses or 'parked').",
    ),
    "d3bs_node_executions_total": (
        "counter", ("kind", "status"),
        "Node executions, by node kind and outcome status.",
    ),
    "d3bs_llm_requests_total": (
        "counter", ("provider",),
        "LLM HTTP requests issued, by provider.",
    ),
    "d3bs_webhook_deliveries_total": (
        "counter", ("provider", "outcome"),
        "Webhook deliveries received, by provider and outcome.",
    ),
    "d3bs_rate_limited_total": (
        "counter", ("scope",),
        "API requests rejected by the rate limiter, by bucket scope.",
    ),
    "d3bs_tenant_cap_deferrals_total": (
        "counter", (),
        "Claimable runs skipped at claim time because their tenant was "
        "already at its concurrency cap.",
    ),
    "d3bs_active_runs": (
        "gauge", (),
        "Runs currently being driven by this process.",
    ),
    "d3bs_worker_active_drives": (
        "gauge", (),
        "Runs currently being driven by this worker process.",
    ),
    "d3bs_node_duration_seconds": (
        "histogram", (),
        "Node execution wall-clock duration, in seconds.",
    ),
    "d3bs_llm_request_seconds": (
        "histogram", (),
        "LLM HTTP request wall-clock duration, in seconds.",
    ),
}


# ---------------------------------------------------------------------------
#  Span handle + backend protocols
# ---------------------------------------------------------------------------


class SpanHandle(Protocol):
    def set_attribute(self, key: str, value: Any) -> None: ...


class TelemetryBackend(Protocol):
    """The OTel-side backend: spans + the OTel mirror of counters/histograms."""

    def start_span(
        self, name: str, attrs: Mapping[str, Any]
    ) -> contextlib.AbstractContextManager[SpanHandle]: ...

    def counter_add(self, name: str, amount: float, labels: Mapping[str, str]) -> None: ...

    def histogram_record(self, name: str, value: float, labels: Mapping[str, str]) -> None: ...


class MetricsBackend(Protocol):
    """The Prometheus-side backend behind ``GET /metrics``."""

    def counter_add(self, name: str, amount: float, labels: Mapping[str, str]) -> None: ...

    def histogram_record(self, name: str, value: float, labels: Mapping[str, str]) -> None: ...

    def gauge_set(self, name: str, value: float, labels: Mapping[str, str]) -> None: ...

    def render(self) -> tuple[bytes, str]:
        """Returns ``(body, content_type)`` in Prometheus text exposition format."""


class _NullSpan:
    def set_attribute(self, key: str, value: Any) -> None:  # noqa: ARG002
        pass


# ---------------------------------------------------------------------------
#  Backend resolution — lazy, cached, with a test-injection seam
# ---------------------------------------------------------------------------

_lock = threading.Lock()
_test_backend: TelemetryBackend | None = None
_test_metrics_backend: MetricsBackend | None = None
_otel_backend: TelemetryBackend | None = None
_otel_backend_failed = False
_metrics_backend: MetricsBackend | None = None
_metrics_backend_failed = False


def set_test_backend(backend: TelemetryBackend | None) -> None:
    """Install a fake OTel-side backend, bypassing the enabled/importable
    gate entirely. Pass ``None`` to restore normal (env-driven) behaviour.
    Test seam only — see the module docstring."""
    global _test_backend
    _test_backend = backend


def set_test_metrics_backend(backend: MetricsBackend | None) -> None:
    """Install a fake Prometheus-side backend, bypassing the
    ``prometheus_client``-importable gate entirely. Test seam only."""
    global _test_metrics_backend
    _test_metrics_backend = backend


def reset_for_test() -> None:
    """Drop every cached backend (real + test) so the next call re-reads
    env vars and re-probes importability from scratch. Tests that toggle
    ``D3BS_OTEL_ENABLED``/install fakes across cases should call this in
    setup/teardown."""
    global _test_backend, _test_metrics_backend
    global _otel_backend, _otel_backend_failed
    global _metrics_backend, _metrics_backend_failed
    _test_backend = None
    _test_metrics_backend = None
    _otel_backend = None
    _otel_backend_failed = False
    _metrics_backend = None
    _metrics_backend_failed = False


def _otel_enabled() -> bool:
    return os.environ.get(_ENV_ENABLED) == "1"


def _active_backend() -> TelemetryBackend | None:
    if _test_backend is not None:
        return _test_backend
    if not _otel_enabled():
        return None
    global _otel_backend, _otel_backend_failed
    if _otel_backend is not None or _otel_backend_failed:
        return _otel_backend
    with _lock:
        if _otel_backend is not None or _otel_backend_failed:
            return _otel_backend
        try:
            _otel_backend = _build_otel_backend()
        except Exception:
            _otel_backend_failed = True
            _log.warning(
                "D3BS_OTEL_ENABLED=1 but the OTel SDK/exporter could not be "
                "initialised (install d3bs[otel]?); telemetry stays a no-op",
                exc_info=True,
            )
            return None
    return _otel_backend


def _active_metrics_backend() -> MetricsBackend | None:
    if _test_metrics_backend is not None:
        return _test_metrics_backend
    global _metrics_backend, _metrics_backend_failed
    if _metrics_backend is not None or _metrics_backend_failed:
        return _metrics_backend
    with _lock:
        if _metrics_backend is not None or _metrics_backend_failed:
            return _metrics_backend
        try:
            _metrics_backend = _PrometheusBackend()
        except Exception:
            _metrics_backend_failed = True
            return None
    return _metrics_backend


# ---------------------------------------------------------------------------
#  OTel backend (lazy import — never at module level)
# ---------------------------------------------------------------------------


class _OTelSpanHandle:
    __slots__ = ("_span",)

    def __init__(self, span: Any) -> None:
        self._span = span

    def set_attribute(self, key: str, value: Any) -> None:
        if value is not None:
            with contextlib.suppress(Exception):
                self._span.set_attribute(key, value)


class _OTelBackend:
    def __init__(self, tracer: Any, meter: Any) -> None:
        self._tracer = tracer
        self._meter = meter
        self._counters: dict[str, Any] = {}
        self._histograms: dict[str, Any] = {}
        self._instrument_lock = threading.Lock()

    @contextlib.contextmanager
    def start_span(
        self, name: str, attrs: Mapping[str, Any]
    ) -> Iterator[SpanHandle]:
        with self._tracer.start_as_current_span(name) as span:
            for key, value in attrs.items():
                if value is not None:
                    with contextlib.suppress(Exception):
                        span.set_attribute(key, value)
            yield _OTelSpanHandle(span)

    def _counter(self, name: str) -> Any:
        inst = self._counters.get(name)
        if inst is not None:
            return inst
        with self._instrument_lock:
            inst = self._counters.get(name)
            if inst is None:
                inst = self._meter.create_counter(name)
                self._counters[name] = inst
            return inst

    def _histogram(self, name: str) -> Any:
        inst = self._histograms.get(name)
        if inst is not None:
            return inst
        with self._instrument_lock:
            inst = self._histograms.get(name)
            if inst is None:
                inst = self._meter.create_histogram(name)
                self._histograms[name] = inst
            return inst

    def counter_add(self, name: str, amount: float, labels: Mapping[str, str]) -> None:
        attributes = {k: v for k, v in labels.items() if v is not None}
        self._counter(name).add(amount, attributes=attributes)

    def histogram_record(self, name: str, value: float, labels: Mapping[str, str]) -> None:
        attributes = {k: v for k, v in labels.items() if v is not None}
        self._histogram(name).record(value, attributes=attributes)


def _package_version() -> str:
    """The installed ``d3bs`` version — hatch-vcs-derived, never
    hardcoded here (mirrors ``api/app.py``'s ``_version()``; the two
    are not shared to avoid a module-level import between them for one
    three-line helper)."""
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("d3bs")
    except PackageNotFoundError:
        return "unknown"


def _build_otel_backend() -> TelemetryBackend:
    """Lazy: only ever called from ``_active_backend`` once
    ``D3BS_OTEL_ENABLED=1`` has already been observed. Requires the SDK
    + OTLP exporter (``d3bs[otel]``) on top of the always-present
    ``opentelemetry-api`` — an ``ImportError`` here (API present, SDK
    not installed) is exactly the "importable but not enabled" case the
    module docstring describes, and is caught by the caller."""
    from opentelemetry import metrics as otel_metrics  # noqa: F401
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
        OTLPMetricExporter,
    )
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
        OTLPSpanExporter,
    )
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    mode = os.environ.get(_ENV_SERVICE_MODE, "unknown")
    resource = Resource.create(
        {"service.name": f"d3bs-{mode}", "service.version": _package_version()}
    )

    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    tracer = tracer_provider.get_tracer("d3bs")

    reader = PeriodicExportingMetricReader(OTLPMetricExporter())
    meter_provider = MeterProvider(resource=resource, metric_readers=[reader])
    meter = meter_provider.get_meter("d3bs")

    return _OTelBackend(tracer, meter)


# ---------------------------------------------------------------------------
#  Prometheus backend (lazy import — never at module level)
# ---------------------------------------------------------------------------


class _PrometheusBackend:
    def __init__(self) -> None:
        import prometheus_client as prom

        self._prom = prom
        self._registry = prom.CollectorRegistry()
        self._metrics: dict[str, Any] = {}
        self._lock = threading.Lock()

    def _spec(
        self, name: str, kind: str, labels: Mapping[str, str]
    ) -> tuple[str, tuple[str, ...], str]:
        spec = _METRIC_SPECS.get(name)
        if spec is not None:
            return spec
        # An ad-hoc metric name not in the catalog: fall back to
        # whatever labels the caller passed, so instrumentation never
        # silently no-ops just because the catalog wasn't updated.
        return kind, tuple(sorted(labels)), name

    def _metric(self, name: str, kind: str, labels: Mapping[str, str]) -> Any:
        m = self._metrics.get(name)
        if m is not None:
            return m
        with self._lock:
            m = self._metrics.get(name)
            if m is not None:
                return m
            declared_kind, labelnames, doc = self._spec(name, kind, labels)
            cls = {
                "counter": self._prom.Counter,
                "gauge": self._prom.Gauge,
                "histogram": self._prom.Histogram,
            }[declared_kind]
            m = cls(name, doc, list(labelnames), registry=self._registry)
            self._metrics[name] = m
            return m

    @staticmethod
    def _label_values(m: Any, labels: Mapping[str, str]) -> dict[str, str]:
        names = getattr(m, "_labelnames", ())
        return {k: str(labels.get(k, "")) for k in names}

    def counter_add(self, name: str, amount: float, labels: Mapping[str, str]) -> None:
        m = self._metric(name, "counter", labels)
        target = (
            m.labels(**self._label_values(m, labels)) if getattr(m, "_labelnames", ()) else m
        )
        target.inc(amount)

    def histogram_record(self, name: str, value: float, labels: Mapping[str, str]) -> None:
        m = self._metric(name, "histogram", labels)
        target = (
            m.labels(**self._label_values(m, labels)) if getattr(m, "_labelnames", ()) else m
        )
        target.observe(value)

    def gauge_set(self, name: str, value: float, labels: Mapping[str, str]) -> None:
        m = self._metric(name, "gauge", labels)
        target = (
            m.labels(**self._label_values(m, labels)) if getattr(m, "_labelnames", ()) else m
        )
        target.set(value)

    def render(self) -> tuple[bytes, str]:
        return self._prom.generate_latest(self._registry), self._prom.CONTENT_TYPE_LATEST


# ---------------------------------------------------------------------------
#  Public facade
# ---------------------------------------------------------------------------


@contextlib.contextmanager
def span(name: str, **attrs: Any) -> Iterator[SpanHandle]:
    """Start a span named ``name`` with the given attributes. A true
    no-op (no otel import, negligible overhead) unless an OTel backend
    is active — see the module docstring for the exact gate. Exceptions
    raised inside the ``with`` block propagate unchanged; a real OTel
    span records them and marks itself errored automatically."""
    backend = _active_backend()
    if backend is None:
        yield _NullSpan()
        return
    with backend.start_span(name, attrs) as handle:
        yield handle


class _Counter:
    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def add(self, amount: float = 1, **labels: Any) -> None:
        str_labels = {k: str(v) for k, v in labels.items() if v is not None}
        backend = _active_backend()
        if backend is not None:
            with contextlib.suppress(Exception):
                backend.counter_add(self._name, amount, str_labels)
        metrics_backend = _active_metrics_backend()
        if metrics_backend is not None:
            with contextlib.suppress(Exception):
                metrics_backend.counter_add(self._name, amount, str_labels)


class _Histogram:
    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def record(self, value: float, **labels: Any) -> None:
        str_labels = {k: str(v) for k, v in labels.items() if v is not None}
        backend = _active_backend()
        if backend is not None:
            with contextlib.suppress(Exception):
                backend.histogram_record(self._name, value, str_labels)
        metrics_backend = _active_metrics_backend()
        if metrics_backend is not None:
            with contextlib.suppress(Exception):
                metrics_backend.histogram_record(self._name, value, str_labels)


class _Gauge:
    """Prometheus-only (see the module docstring for why this facade
    does not mirror gauges to OTel)."""

    __slots__ = ("_name",)

    def __init__(self, name: str) -> None:
        self._name = name

    def set(self, value: float, **labels: Any) -> None:
        str_labels = {k: str(v) for k, v in labels.items() if v is not None}
        metrics_backend = _active_metrics_backend()
        if metrics_backend is not None:
            with contextlib.suppress(Exception):
                metrics_backend.gauge_set(self._name, value, str_labels)


def counter(name: str) -> _Counter:
    return _Counter(name)


def histogram(name: str) -> _Histogram:
    return _Histogram(name)


def gauge(name: str) -> _Gauge:
    return _Gauge(name)


def current_trace_context() -> dict[str, str] | None:
    """``{"trace_id": ..., "span_id": ...}`` for the currently-active
    span, or ``None`` when no OTel backend is active or nothing is
    currently tracing — ``core/log.py``'s ``log_event`` calls this to
    thread trace/span ids into every structured log record for the
    duration of a ``telemetry.span(...)`` block, without ``log.py``
    itself knowing anything about OTel."""
    if _test_backend is not None:
        getter = getattr(_test_backend, "current_trace_context", None)
        return getter() if callable(getter) else None
    if not _otel_enabled() or _otel_backend_failed:
        return None
    try:
        from opentelemetry import trace

        ctx = trace.get_current_span().get_span_context()
        if not ctx.is_valid:
            return None
        return {
            "trace_id": format(ctx.trace_id, "032x"),
            "span_id": format(ctx.span_id, "016x"),
        }
    except Exception:
        return None


def render_prometheus_metrics() -> tuple[bytes, str] | None:
    """``(body, content_type)`` in Prometheus text exposition format, or
    ``None`` if neither a real ``prometheus_client`` install nor a test
    backend is available — the caller (``GET /metrics``) turns that into
    a 501 with a clear body."""
    backend = _active_metrics_backend()
    if backend is None:
        return None
    return backend.render()


__all__ = [
    "MetricsBackend",
    "SpanHandle",
    "TelemetryBackend",
    "counter",
    "current_trace_context",
    "gauge",
    "histogram",
    "render_prometheus_metrics",
    "reset_for_test",
    "set_test_backend",
    "set_test_metrics_backend",
    "span",
]
