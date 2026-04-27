"""Tests for the structured logging layer (d3bs.core.log).

Covers:
  - JSONFormatter: produces valid JSON, merges extra fields, timestamps are ISO-8601
  - setup_logging: configures root logger at correct level; text vs JSON mode
  - log_event: includes 'event' key in both text and JSON output
  - pipeline stage-timing events: stage.start / stage.complete / stage.cache_hit /
    stage.skip / stage.escalate appear in logs with correct fields
"""

from __future__ import annotations

import json
import logging
import re
from io import StringIO
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from d3bs.core.log import JSONFormatter, log_event, setup_logging


# ---------------------------------------------------------------------------
#  JSONFormatter
# ---------------------------------------------------------------------------


class TestJSONFormatter:
    def _make_handler(self) -> tuple[logging.Handler, StringIO]:
        buf = StringIO()
        h = logging.StreamHandler(buf)
        h.setFormatter(JSONFormatter())
        return h, buf

    def test_basic_fields_present(self) -> None:
        h, buf = self._make_handler()
        logger = logging.getLogger("test.json")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            logger.info("hello world")
        finally:
            logger.removeHandler(h)

        line = buf.getvalue().strip()
        obj = json.loads(line)
        assert obj["level"] == "INFO"
        assert obj["logger"] == "test.json"
        assert obj["msg"] == "hello world"
        assert "ts" in obj

    def test_timestamp_is_iso8601(self) -> None:
        h, buf = self._make_handler()
        logger = logging.getLogger("test.ts")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            logger.debug("ts check")
        finally:
            logger.removeHandler(h)

        obj = json.loads(buf.getvalue().strip())
        # Pattern: 2026-04-27T12:00:00.000Z
        assert re.match(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", obj["ts"])

    def test_extra_fields_merged_at_top_level(self) -> None:
        h, buf = self._make_handler()
        logger = logging.getLogger("test.extra")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            logger.info("event", extra={"event": "stage.complete", "duration_ms": 500, "stage": "impl"})
        finally:
            logger.removeHandler(h)

        obj = json.loads(buf.getvalue().strip())
        assert obj["event"] == "stage.complete"
        assert obj["duration_ms"] == 500
        assert obj["stage"] == "impl"

    def test_stdlib_attrs_not_duplicated(self) -> None:
        h, buf = self._make_handler()
        logger = logging.getLogger("test.stdlib")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            logger.warning("check")
        finally:
            logger.removeHandler(h)

        obj = json.loads(buf.getvalue().strip())
        # 'args', 'exc_info', 'lineno' etc. should NOT appear at top level
        assert "args" not in obj
        assert "exc_info" not in obj
        assert "lineno" not in obj

    def test_exception_info_included(self) -> None:
        h, buf = self._make_handler()
        logger = logging.getLogger("test.exc")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            try:
                raise ValueError("boom")
            except ValueError:
                logger.exception("caught")
        finally:
            logger.removeHandler(h)

        obj = json.loads(buf.getvalue().strip())
        assert "exc" in obj
        assert "ValueError" in obj["exc"]


# ---------------------------------------------------------------------------
#  setup_logging
# ---------------------------------------------------------------------------


class TestSetupLogging:
    def test_text_mode_sets_text_formatter(self) -> None:
        setup_logging(verbose=False, json_format=False)
        root = logging.getLogger()
        assert root.handlers
        fmt = root.handlers[0].formatter
        assert not isinstance(fmt, JSONFormatter)

    def test_json_mode_sets_json_formatter(self) -> None:
        setup_logging(verbose=False, json_format=True)
        root = logging.getLogger()
        assert isinstance(root.handlers[0].formatter, JSONFormatter)

    def test_verbose_sets_debug_level(self) -> None:
        setup_logging(verbose=True, json_format=False)
        assert logging.getLogger().level == logging.DEBUG

    def test_non_verbose_sets_info_level(self) -> None:
        setup_logging(verbose=False, json_format=False)
        assert logging.getLogger().level == logging.INFO

    def test_repeated_calls_do_not_stack_handlers(self) -> None:
        setup_logging(verbose=False, json_format=False)
        setup_logging(verbose=False, json_format=False)
        root = logging.getLogger()
        assert len(root.handlers) == 1


# ---------------------------------------------------------------------------
#  log_event
# ---------------------------------------------------------------------------


class TestLogEvent:
    def _capture_json(self, **fields: Any) -> dict:
        buf = StringIO()
        h = logging.StreamHandler(buf)
        h.setFormatter(JSONFormatter())
        logger = logging.getLogger("test.log_event")
        logger.addHandler(h)
        logger.setLevel(logging.DEBUG)
        try:
            log_event(logger, logging.INFO, "my.event", **fields)
        finally:
            logger.removeHandler(h)
        return json.loads(buf.getvalue().strip())

    def test_event_field_in_output(self) -> None:
        obj = self._capture_json(stage="implementer")
        assert obj["event"] == "my.event"
        assert obj["msg"] == "my.event"

    def test_extra_fields_passed_through(self) -> None:
        obj = self._capture_json(stage="ticket_reader", duration_ms=123)
        assert obj["stage"] == "ticket_reader"
        assert obj["duration_ms"] == 123

    def test_none_fields_included(self) -> None:
        obj = self._capture_json(token_input=None)
        assert "token_input" in obj
        assert obj["token_input"] is None


# ---------------------------------------------------------------------------
#  Pipeline stage-timing events (integration via run_pipeline with fake runner)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_pipeline_emits_stage_start_and_complete() -> None:
    """run_pipeline should emit stage.start and stage.complete for every executed stage."""
    from d3bs.core.pipeline import PipelineSpec, StageResult, run_pipeline

    spec = PipelineSpec.model_validate({
        "name": "test_pipe",
        "stages": [{"id": "stg1", "agent": "a1", "inputs": {}, "outputs": []}],
    })

    async def fake_runner(stage, agent_spec, inputs, sandbox):
        return StageResult(status="ok", outputs={})

    records: list[dict] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.__dict__.copy())

    h = _ListHandler()
    logging.getLogger("d3bs.core.pipeline").addHandler(h)
    try:
        await run_pipeline(
            spec,
            event={},
            agents={"a1": MagicMock(model=None)},
            runner=fake_runner,
        )
    finally:
        logging.getLogger("d3bs.core.pipeline").removeHandler(h)

    events = [r.get("event") for r in records if "event" in r]
    assert "pipeline.start" in events
    assert "stage.start" in events
    assert "stage.complete" in events
    assert "pipeline.complete" in events


@pytest.mark.asyncio
async def test_pipeline_emits_stage_cache_hit() -> None:
    """Pre-computed stages should emit stage.cache_hit instead of stage.start/complete."""
    from d3bs.core.pipeline import PipelineSpec, run_pipeline

    spec = PipelineSpec.model_validate({
        "name": "test_pipe",
        "stages": [{"id": "ctx", "agent": "a1", "inputs": {}, "outputs": []}],
    })

    records: list[dict] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.__dict__.copy())

    h = _ListHandler()
    logging.getLogger("d3bs.core.pipeline").addHandler(h)
    try:
        await run_pipeline(
            spec,
            event={},
            agents={"a1": MagicMock(model=None)},
            runner=AsyncMock(return_value=None),  # should never be called
            pre_computed_stages={"ctx": {"relevant_files": ["/workspace/foo.py"]}},
        )
    finally:
        logging.getLogger("d3bs.core.pipeline").removeHandler(h)

    events = [r.get("event") for r in records if "event" in r]
    assert "stage.cache_hit" in events
    assert "stage.start" not in events


@pytest.mark.asyncio
async def test_pipeline_emits_stage_skip() -> None:
    """A stage with a truthy skip_if should emit stage.skip."""
    from d3bs.core.pipeline import PipelineSpec, StageResult, run_pipeline

    spec = PipelineSpec.model_validate({
        "name": "test_pipe",
        "stages": [
            {"id": "s1", "agent": "a1", "inputs": {}, "outputs": ["flag"]},
            {"id": "s2", "agent": "a1", "inputs": {}, "outputs": [], "skip_if": "stages.s1.outputs.flag"},
        ],
    })

    async def fake_runner(stage, agent_spec, inputs, sandbox):
        if stage.id == "s1":
            return StageResult(status="ok", outputs={"flag": True})
        return StageResult(status="ok", outputs={})

    records: list[dict] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.__dict__.copy())

    h = _ListHandler()
    logging.getLogger("d3bs.core.pipeline").addHandler(h)
    try:
        await run_pipeline(
            spec,
            event={},
            agents={"a1": MagicMock(model=None)},
            runner=fake_runner,
        )
    finally:
        logging.getLogger("d3bs.core.pipeline").removeHandler(h)

    events = [r.get("event") for r in records if "event" in r]
    assert "stage.skip" in events


@pytest.mark.asyncio
async def test_stage_complete_includes_duration_ms() -> None:
    """stage.complete event should have a non-negative duration_ms field."""
    from d3bs.core.pipeline import PipelineSpec, StageResult, run_pipeline

    spec = PipelineSpec.model_validate({
        "name": "test_pipe",
        "stages": [{"id": "stg1", "agent": "a1", "inputs": {}, "outputs": []}],
    })

    async def fake_runner(stage, agent_spec, inputs, sandbox):
        return StageResult(status="ok", outputs={}, token_usage={"input_tokens": 100, "output_tokens": 50})

    records: list[dict] = []

    class _ListHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record.__dict__.copy())

    h = _ListHandler()
    logging.getLogger("d3bs.core.pipeline").addHandler(h)
    try:
        await run_pipeline(
            spec,
            event={},
            agents={"a1": MagicMock(model=None)},
            runner=fake_runner,
        )
    finally:
        logging.getLogger("d3bs.core.pipeline").removeHandler(h)

    complete_records = [r for r in records if r.get("event") == "stage.complete"]
    assert complete_records, "No stage.complete records found"
    r = complete_records[0]
    assert "duration_ms" in r
    assert isinstance(r["duration_ms"], int)
    assert r["duration_ms"] >= 0
    assert r.get("token_input") == 100
    assert r.get("token_output") == 50
