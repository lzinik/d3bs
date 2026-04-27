"""Structured logging utilities for d3bs.

Provides a drop-in replacement for ``logging.basicConfig`` that emits either:
- **text** (default, dev-friendly): ``2026-04-27 12:00:00 INFO stage.complete …``
- **JSON** (daemon / production): newline-delimited JSON objects with a
  consistent schema for log aggregators (Loki, CloudWatch, Datadog, etc.)

Usage
-----
Configure once at process start (CLI or daemon entry-point)::

    from d3bs.core.log import setup_logging
    setup_logging(verbose=args.verbose, json_format=args.log_format == "json")

Emit a structured event from any module::

    from d3bs.core.log import log_event
    import logging

    _log = logging.getLogger(__name__)

    log_event(_log, logging.INFO, "stage.complete",
              stage="implementer", duration_ms=1234,
              token_input=4200, token_output=180)

Event taxonomy (informational — not enforced here)
--------------------------------------------------
``stage.start``         stage, run_id
``stage.complete``      stage, run_id, duration_ms, status, token_input,
                        token_output, token_cache_read, attempts
``stage.skip``          stage, run_id, reason
``stage.cache_hit``     stage, run_id  (Tier-3 context cache)
``stage.error``         stage, run_id, error, duration_ms
``pipeline.start``      pipeline, run_id, ticket_id
``pipeline.complete``   pipeline, run_id, ticket_id, duration_ms, status
``solve.cache``         tier, status, ticket_id, repo
``worker.dispatch``     event_type, ticket_id, repo, event_id
``worker.complete``     event_type, ticket_id, repo, duration_ms
``worker.error``        event_type, ticket_id, error, duration_ms
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any


# ---------------------------------------------------------------------------
#  Formatters
# ---------------------------------------------------------------------------

_TEXT_FORMAT = "%(asctime)s %(levelname)-8s %(name)s  %(message)s"
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

# Fields that are standard LogRecord attributes — we don't echo them twice in
# the JSON "extra" block.
_STDLIB_ATTRS = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "message",
        "module",
        "msecs",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "taskName",
        "thread",
        "threadName",
    }
)


class JSONFormatter(logging.Formatter):
    """Emit each log record as a single-line JSON object.

    Standard fields emitted:
    ``ts``      ISO-8601 UTC timestamp (ms precision)
    ``level``   UPPERCASE level name
    ``logger``  Logger name (``d3bs.core.pipeline`` etc.)
    ``msg``     Formatted message string
    ``event``   Value of the ``event`` extra field if present (else omitted)

    Any additional ``extra={}`` keys passed to the log call are merged at the
    top level so downstream tools can filter on them without parsing ``msg``.
    """

    def format(self, record: logging.LogRecord) -> str:  # noqa: A003
        record.message = record.getMessage()
        obj: dict[str, Any] = {
            "ts": self._isotime(record.created),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.message,
        }

        # Merge extra fields — skip stdlib internals.
        for key, val in record.__dict__.items():
            if key not in _STDLIB_ATTRS and not key.startswith("_"):
                obj[key] = val

        if record.exc_info:
            obj["exc"] = self.formatException(record.exc_info)

        return json.dumps(obj, default=str)

    @staticmethod
    def _isotime(ts: float) -> str:
        """Convert a Unix timestamp to an ISO-8601 UTC string (ms precision)."""
        t = time.gmtime(ts)
        ms = int((ts % 1) * 1000)
        return (
            f"{t.tm_year:04d}-{t.tm_mon:02d}-{t.tm_mday:02d}"
            f"T{t.tm_hour:02d}:{t.tm_min:02d}:{t.tm_sec:02d}"
            f".{ms:03d}Z"
        )


# ---------------------------------------------------------------------------
#  Public API
# ---------------------------------------------------------------------------


def setup_logging(verbose: bool = False, json_format: bool = False) -> None:
    """Configure the root logger.  Call once per process at startup.

    Parameters
    ----------
    verbose:
        When *True*, set root level to DEBUG; otherwise INFO.
    json_format:
        When *True*, use :class:`JSONFormatter`; otherwise use a plain text
        formatter (human-friendly for interactive CLI use).
    """
    level = logging.DEBUG if verbose else logging.INFO

    handler = logging.StreamHandler()
    if json_format:
        handler.setFormatter(JSONFormatter())
    else:
        handler.setFormatter(
            logging.Formatter(fmt=_TEXT_FORMAT, datefmt=_DATE_FORMAT)
        )

    root = logging.getLogger()
    # Remove any existing handlers so repeated calls (in tests) don't stack.
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)

    # Keep noisy third-party libs quiet.
    for noisy in ("httpx", "httpcore", "urllib3", "docker"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    /,
    **fields: Any,
) -> None:
    """Emit a structured log event.

    The *event* name is both the log message and the ``event`` extra field,
    so it shows up consistently whether the formatter is text or JSON.

    Example::

        log_event(_log, logging.INFO, "stage.complete",
                  stage="implementer", duration_ms=1200,
                  token_input=4200, token_output=180, status="ok")
    """
    logger.log(level, event, extra={"event": event, **fields})


__all__ = ["JSONFormatter", "setup_logging", "log_event"]
