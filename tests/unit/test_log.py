"""M8: the logging scrubber. `setup_logging` installs `ScrubbingFilter`
on the root handler; `register_known_secrets` feeds it credentials as
they're resolved, without needing to reconfigure logging."""

from __future__ import annotations

import logging

from d3bs.core.log import ScrubbingFilter, register_known_secrets, setup_logging


def test_filter_redacts_known_secret_in_message() -> None:
    f = ScrubbingFilter()
    f.add_known_secrets(["fake-log-secret-0123456789"])
    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1,
        "token is fake-log-secret-0123456789 here", (), None,
    )
    assert f.filter(record) is True
    assert "fake-log-secret-0123456789" not in record.msg
    assert "token is" in record.msg


def test_filter_redacts_known_secret_in_args() -> None:
    f = ScrubbingFilter()
    f.add_known_secrets(["fake-log-secret-arg-0123456789"])
    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1,
        "token is %s here", ("fake-log-secret-arg-0123456789",), None,
    )
    assert f.filter(record) is True
    assert "fake-log-secret-arg-0123456789" not in record.getMessage()


def test_filter_redacts_pattern_secret_with_no_registration() -> None:
    """Patterns fire even before any known literal is registered."""
    f = ScrubbingFilter()
    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1,
        "leaked token AKIAIOSFODNN7EXAMPLE in output", (), None,
    )
    assert f.filter(record) is True
    assert "AKIAIOSFODNN7EXAMPLE" not in record.msg


def test_filter_scrubs_exception_text() -> None:
    f = ScrubbingFilter()
    f.add_known_secrets(["fake-exc-secret-0123456789"])
    try:
        raise RuntimeError("failed calling https://x?token=fake-exc-secret-0123456789")
    except RuntimeError:
        import sys

        record = logging.LogRecord(
            "test", logging.ERROR, __file__, 1, "boom", (), sys.exc_info()
        )
    assert f.filter(record) is True
    assert record.exc_text is not None
    assert "fake-exc-secret-0123456789" not in record.exc_text


def test_filter_never_raises_on_bad_message() -> None:
    f = ScrubbingFilter()
    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1, "missing placeholder %s", (), None
    )
    # record.args is a non-empty tuple but the message has one placeholder —
    # our filter must not itself raise even if downstream formatting would.
    assert f.filter(record) is True


def test_setup_logging_installs_the_module_singleton_filter() -> None:
    setup_logging()
    root = logging.getLogger()
    assert len(root.handlers) == 1
    from d3bs.core.log import _log_filter

    assert _log_filter in root.handlers[0].filters


def test_register_known_secrets_persists_across_setup_logging_calls() -> None:
    """`register_known_secrets` feeds the module-level singleton, which
    survives repeated `setup_logging` calls (tests reconfigure often) —
    exercised directly against the singleton filter rather than through
    root logger output, so this test doesn't depend on handler/stream
    plumbing other tests may also be mutating."""
    from d3bs.core.log import _log_filter

    setup_logging()
    register_known_secrets(["fake-persisted-secret-0123456789"])
    setup_logging()  # reconfigure — a NEW handler, the SAME filter singleton

    record = logging.LogRecord(
        "test", logging.INFO, __file__, 1,
        "value=fake-persisted-secret-0123456789", (), None,
    )
    assert _log_filter.filter(record) is True
    assert "fake-persisted-secret-0123456789" not in record.msg
