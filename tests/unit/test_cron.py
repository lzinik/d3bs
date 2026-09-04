"""`core/workflow/cron.py`: golden cases + hypothesis properties (PR 5.2).

No `croniter` (`uv.lock` is frozen) — this is the in-house parser +
`next_after` the `schedule` trigger runs on.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given
from hypothesis import strategies as st

from d3bs.core.workflow.cron import CronError, CronSpec, next_after, parse_cron

UTC_TZ = ZoneInfo("UTC")

# ---------------------------------------------------------------------------
#  Goldens: parsing
# ---------------------------------------------------------------------------


def test_parse_wildcard_every_minute() -> None:
    spec = parse_cron("* * * * *")
    assert spec.minute == frozenset(range(60))
    assert spec.hour == frozenset(range(24))
    assert spec.dom == frozenset(range(1, 32))
    assert spec.month == frozenset(range(1, 13))
    assert spec.dow == frozenset(range(7))
    assert not spec.dom_restricted
    assert not spec.dow_restricted


def test_parse_list_range_step() -> None:
    spec = parse_cron("0,30 9-17 */10 * *")
    assert spec.minute == frozenset({0, 30})
    assert spec.hour == frozenset(range(9, 18))
    assert spec.dom == frozenset({1, 11, 21, 31})
    assert spec.dom_restricted
    assert not spec.dow_restricted


def test_parse_month_and_dow_names_case_insensitive() -> None:
    spec = parse_cron("0 0 1 Jan,JUL 1")
    assert spec.month == frozenset({1, 7})
    spec2 = parse_cron("0 0 * * mon-fri")
    assert spec2.dow == frozenset({1, 2, 3, 4, 5})


def test_parse_dow_seven_and_zero_both_sunday() -> None:
    assert parse_cron("0 0 * * 0").dow == frozenset({0})
    assert parse_cron("0 0 * * 7").dow == frozenset({0})
    assert parse_cron("0 0 * * 0,7").dow == frozenset({0})
    assert parse_cron("0 0 * * 6-7").dow == frozenset({6, 0})


@pytest.mark.parametrize(
    "alias,equivalent",
    [
        ("@hourly", "0 * * * *"),
        ("@daily", "0 0 * * *"),
        ("@weekly", "0 0 * * 0"),
        ("@monthly", "0 0 1 * *"),
    ],
)
def test_aliases_match_equivalent_expression(alias: str, equivalent: str) -> None:
    assert parse_cron(alias) == parse_cron(equivalent)


@pytest.mark.parametrize(
    "expr",
    [
        "",
        "not a cron",
        "* * * *",  # 4 fields
        "* * * * * *",  # 6 fields
        "60 * * * *",  # minute out of range
        "* 24 * * *",  # hour out of range
        "* * 0 * *",  # dom out of range (min 1)
        "* * 32 * *",  # dom out of range (max 31)
        "* * * 13 *",  # month out of range
        "* * * * 8",  # dow out of range
        "* * * * mon-",  # dangling range
        "*/0 * * * *",  # zero step
        "5-1 * * * *",  # start > end
        "abc * * * *",  # non-numeric, non-name
    ],
)
def test_invalid_expressions_raise(expr: str) -> None:
    with pytest.raises(CronError):
        parse_cron(expr)


# ---------------------------------------------------------------------------
#  Goldens: next_after
# ---------------------------------------------------------------------------


def test_next_after_every_5_minutes() -> None:
    spec = parse_cron("*/5 * * * *")
    after = datetime(2026, 9, 4, 10, 3, tzinfo=UTC)
    assert next_after(spec, after, UTC_TZ) == datetime(2026, 9, 4, 10, 5, tzinfo=UTC)
    # exactly on a matching boundary: still strictly greater.
    on_boundary = datetime(2026, 9, 4, 10, 5, tzinfo=UTC)
    assert next_after(spec, on_boundary, UTC_TZ) == datetime(2026, 9, 4, 10, 10, tzinfo=UTC)


def test_next_after_daily() -> None:
    spec = parse_cron("@daily")
    after = datetime(2026, 9, 4, 23, 59, tzinfo=UTC)
    assert next_after(spec, after, UTC_TZ) == datetime(2026, 9, 5, 0, 0, tzinfo=UTC)


def test_next_after_crosses_month_and_year() -> None:
    spec = parse_cron("0 0 1 * *")  # first of every month
    after = datetime(2026, 12, 15, 0, 0, tzinfo=UTC)
    assert next_after(spec, after, UTC_TZ) == datetime(2027, 1, 1, 0, 0, tzinfo=UTC)


def test_next_after_dom_dow_or_semantics() -> None:
    """Vixie OR: both dom and dow restricted -> matches EITHER, not both.
    "0 0 1,15 * 1" = the 1st, the 15th, OR any Monday."""
    spec = parse_cron("0 0 1,15 * 1")
    assert spec.dom_restricted and spec.dow_restricted
    # 2026-09-04 is a Friday, not the 1st/15th -> should skip to the
    # next Monday (2026-09-07), which is BEFORE the 15th.
    after = datetime(2026, 9, 4, 0, 0, tzinfo=UTC)
    got = next_after(spec, after, UTC_TZ)
    assert got == datetime(2026, 9, 7, 0, 0, tzinfo=UTC)
    assert got.weekday() == 0  # Monday


def test_next_after_dom_only_restricted_ignores_dow() -> None:
    spec = parse_cron("0 0 15 * *")  # dom restricted, dow "*"
    assert spec.dom_restricted and not spec.dow_restricted
    after = datetime(2026, 9, 1, 0, 0, tzinfo=UTC)
    got = next_after(spec, after, UTC_TZ)
    assert got == datetime(2026, 9, 15, 0, 0, tzinfo=UTC)


def test_next_after_no_match_raises_cron_error() -> None:
    # Feb 30th never exists.
    spec = parse_cron("0 0 30 2 *")
    with pytest.raises(CronError):
        next_after(spec, datetime(2026, 1, 1, tzinfo=UTC), UTC_TZ)


def test_next_after_requires_aware_datetime() -> None:
    spec = parse_cron("* * * * *")
    with pytest.raises(CronError):
        next_after(spec, datetime(2026, 1, 1), UTC_TZ)


# ---------------------------------------------------------------------------
#  DST transitions
# ---------------------------------------------------------------------------


def test_dst_spring_forward_europe_berlin() -> None:
    """Europe/Berlin springs forward 02:00 -> 03:00 on 2026-03-29; a
    02:30 fire time that day does not exist. `next_after` must not
    crash (PEP 495 resolves it) and must still make forward progress —
    the result is strictly after `after` and does not repeat."""
    tz = ZoneInfo("Europe/Berlin")
    spec = parse_cron("30 2 * * *")
    after = datetime(2026, 3, 28, 12, 0, tzinfo=UTC)
    first = next_after(spec, after, tz)
    assert first > after
    second = next_after(spec, first, tz)
    assert second > first
    assert (second - first) >= timedelta(hours=23)  # next day, not a re-fire


def test_dst_fall_back_europe_berlin() -> None:
    """2026-10-25: Europe/Berlin falls back 03:00 -> 02:00; local 02:30
    occurs twice. `next_after` resolves to a single, well-defined
    instant (fold=0) each time it is asked, and always progresses."""
    tz = ZoneInfo("Europe/Berlin")
    spec = parse_cron("30 2 * * *")
    after = datetime(2026, 10, 24, 12, 0, tzinfo=UTC)
    first = next_after(spec, after, tz)
    second = next_after(spec, first, tz)
    assert second > first


def test_dst_transition_america_new_york() -> None:
    """America/New_York springs forward 2026-03-08 02:00 -> 03:00."""
    tz = ZoneInfo("America/New_York")
    spec = parse_cron("30 2 * * *")
    after = datetime(2026, 3, 7, 12, 0, tzinfo=UTC)
    first = next_after(spec, after, tz)
    second = next_after(spec, first, tz)
    assert second > first
    assert (second - first) >= timedelta(hours=23)


# ---------------------------------------------------------------------------
#  Hypothesis properties
# ---------------------------------------------------------------------------

_VALID_CRON_EXPRS = st.sampled_from(
    [
        "* * * * *",
        "*/5 * * * *",
        "0 * * * *",
        "0 0 * * *",
        "0 0 * * 0",
        "0 0 1 * *",
        "30 9-17 * * mon-fri",
        "0,15,30,45 * * * *",
        "0 0 1,15 * 1",
        "0 0 29 2 *",  # only matches leap years
        "@hourly",
        "@daily",
        "@weekly",
        "@monthly",
    ]
)
_TIMEZONES = st.sampled_from(["UTC", "Europe/Berlin", "America/New_York", "Asia/Tokyo"])
_AFTER_TIMES = st.datetimes(
    min_value=datetime(2024, 1, 1), max_value=datetime(2030, 1, 1)
).map(lambda dt: dt.replace(tzinfo=UTC))


@given(expr=_VALID_CRON_EXPRS, tz_name=_TIMEZONES, after=_AFTER_TIMES)
def test_next_after_is_strictly_greater(expr: str, tz_name: str, after: datetime) -> None:
    spec = parse_cron(expr)
    tz = ZoneInfo(tz_name)
    try:
        got = next_after(spec, after, tz)
    except CronError:
        return  # a legitimately unreachable expr within the search bound
    assert got > after


@given(expr=_VALID_CRON_EXPRS, tz_name=_TIMEZONES, after=_AFTER_TIMES)
def test_next_after_idempotent_under_reparse(expr: str, tz_name: str, after: datetime) -> None:
    tz = ZoneInfo(tz_name)
    a = parse_cron(expr)
    b = parse_cron(expr)
    assert a == b
    try:
        got_a = next_after(a, after, tz)
    except CronError:
        return
    got_b = next_after(b, after, tz)
    assert got_a == got_b


@given(expr=_VALID_CRON_EXPRS, tz_name=_TIMEZONES, after=_AFTER_TIMES)
def test_next_after_matches_every_field(expr: str, tz_name: str, after: datetime) -> None:
    spec: CronSpec = parse_cron(expr)
    tz = ZoneInfo(tz_name)
    try:
        got = next_after(spec, after, tz)
    except CronError:
        return
    local = got.astimezone(tz)
    assert local.minute in spec.minute
    assert local.hour in spec.hour
    assert local.month in spec.month
    cron_dow = (local.weekday() + 1) % 7
    dom_ok = local.day in spec.dom
    dow_ok = cron_dow in spec.dow
    if spec.dom_restricted and spec.dow_restricted:
        assert dom_ok or dow_ok
    elif spec.dom_restricted:
        assert dom_ok
    elif spec.dow_restricted:
        assert dow_ok
