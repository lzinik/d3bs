"""In-house standard 5-field cron parser + next-fire computation.

``uv.lock`` is frozen (no ``croniter``) — see the Phase 5 remediation
plan (PR 5.2). This module implements just enough of POSIX/Vixie cron
to drive the ``schedule`` trigger:

- Five fields: ``minute hour day-of-month month day-of-week`` — NO
  seconds field.
- Per field: ``*``, a single value, a comma list, a range (``a-b``), a
  step (``*/n`` or ``a-b/n``), and (month/day-of-week only) three-letter
  names (``jan``..``dec``, ``sun``..``sat``), case-insensitive.
- ``day-of-week``: ``0`` and ``7`` both mean Sunday.
- Vixie OR-semantics: when BOTH day-of-month and day-of-week are
  "restricted" (their field is not a bare ``*``), a day matches if
  EITHER field matches (not both) — the classic cron quirk
  (``0 0 1,15 * 1`` = the 1st, the 15th, OR every Monday).
- ``@hourly`` / ``@daily`` / ``@weekly`` / ``@monthly`` shorthands.

:func:`next_after` is DST-safe by construction: it iterates candidate
times as NAIVE wall-clock components (exactly what a cron expression
describes — "fire at local 02:30", not "fire 9000 minutes from epoch")
and only attaches the target ``ZoneInfo`` at the very end, once a
matching wall-clock time is found, before converting to UTC. This
means a "spring forward" gap (a wall-clock time that never occurs) is
never explicitly rejected — Python's ``zoneinfo`` resolves it via
PEP 495 rules rather than raising — and a "fall back" ambiguous time
(one that occurs twice) resolves to its FIRST occurrence
(``fold=0``, the default). Both are defensible, documented choices,
not crashes or silent misses.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

__all__ = ["CronError", "CronSpec", "next_after", "parse_cron"]


class CronError(ValueError):
    """A cron expression failed to parse, or no fire time was found."""


#: Bounded search horizon for `next_after` — an expression whose next
#: match is further out than this (e.g. Feb 30, or an impossible
#: dom+month combination) raises rather than looping forever.
_MAX_SEARCH_YEARS = 5

_MONTH_NAMES = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}
_DOW_NAMES = {
    "sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6,
}

_ALIASES = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
}

_ITEM_RE = re.compile(
    r"^(?P<start>\*|[A-Za-z0-9]+)(?:-(?P<end>[A-Za-z0-9]+))?(?:/(?P<step>\d+))?$"
)


@dataclass(frozen=True)
class CronSpec:
    """A parsed cron expression. Every field is a resolved set of the
    concrete values that match — ``dow`` is already normalized (``7``
    folded into ``0``). ``dom_restricted``/``dow_restricted`` record
    whether the ORIGINAL field text was a bare ``*`` (unrestricted) —
    the Vixie OR-semantics input."""

    minute: frozenset[int]
    hour: frozenset[int]
    dom: frozenset[int]
    month: frozenset[int]
    dow: frozenset[int]
    dom_restricted: bool
    dow_restricted: bool


def _parse_item(text: str, *, lo: int, hi: int, names: dict[str, int] | None) -> set[int]:
    m = _ITEM_RE.match(text)
    if not m:
        raise CronError(f"invalid cron field item {text!r}")

    def resolve(token: str) -> int:
        low = token.lower()
        if names is not None and low in names:
            return names[low]
        if not token.isdigit():
            raise CronError(f"invalid cron value {token!r}")
        return int(token)

    step = int(m.group("step")) if m.group("step") else None
    if step is not None and step <= 0:
        raise CronError(f"cron step must be positive: {text!r}")

    if m.group("start") == "*":
        if m.group("end") is not None:
            raise CronError(f"invalid cron field item {text!r}")
        start, end = lo, hi
    else:
        start = resolve(m.group("start"))
        end = resolve(m.group("end")) if m.group("end") is not None else start

    if start > end:
        raise CronError(f"invalid cron range {text!r} (start > end)")
    if start < lo or end > hi:
        raise CronError(f"cron value out of range {text!r} (expected {lo}-{hi})")

    values = set(range(start, end + 1))
    if step is not None:
        values = {v for v in values if (v - start) % step == 0}
    return values


def _parse_field(text: str, *, lo: int, hi: int, names: dict[str, int] | None = None) -> set[int]:
    if not text:
        raise CronError("empty cron field")
    out: set[int] = set()
    for item in text.split(","):
        out |= _parse_item(item, lo=lo, hi=hi, names=names)
    return out


def parse_cron(expr: str) -> CronSpec:
    """Parse a standard 5-field cron expression (or ``@hourly`` etc)."""
    text = expr.strip()
    if not text:
        raise CronError("empty cron expression")
    text = _ALIASES.get(text, text)
    fields = text.split()
    if len(fields) != 5:
        raise CronError(
            "cron expression must have exactly 5 fields (minute hour dom month"
            f" dow), got {len(fields)}: {expr!r}"
        )
    minute_txt, hour_txt, dom_txt, month_txt, dow_txt = fields

    minute = _parse_field(minute_txt, lo=0, hi=59)
    hour = _parse_field(hour_txt, lo=0, hi=23)
    dom = _parse_field(dom_txt, lo=1, hi=31)
    month = _parse_field(month_txt, lo=1, hi=12, names=_MONTH_NAMES)
    dow_raw = _parse_field(dow_txt, lo=0, hi=7, names=_DOW_NAMES)
    dow = {0 if v == 7 else v for v in dow_raw}

    return CronSpec(
        minute=frozenset(minute),
        hour=frozenset(hour),
        dom=frozenset(dom),
        month=frozenset(month),
        dow=frozenset(dow),
        dom_restricted=dom_txt.strip() != "*",
        dow_restricted=dow_txt.strip() != "*",
    )


def _day_matches(spec: CronSpec, candidate: datetime) -> bool:
    dom_ok = candidate.day in spec.dom
    # Python's weekday(): Mon=0..Sun=6 -> cron dow: Sun=0..Sat=6.
    cron_dow = (candidate.weekday() + 1) % 7
    dow_ok = cron_dow in spec.dow
    if spec.dom_restricted and spec.dow_restricted:
        return dom_ok or dow_ok
    if spec.dom_restricted:
        return dom_ok
    if spec.dow_restricted:
        return dow_ok
    return True


def _next_month_start(dt: datetime) -> datetime:
    if dt.month == 12:
        return dt.replace(year=dt.year + 1, month=1, day=1, hour=0, minute=0)
    return dt.replace(month=dt.month + 1, day=1, hour=0, minute=0)


def next_after(spec: CronSpec, after: datetime, tz: ZoneInfo) -> datetime:
    """The first time ``spec`` matches strictly after ``after``.

    ``after`` must be timezone-aware (UTC or otherwise); the result is
    always UTC-aware. Iterates in ``tz``'s local wall-clock time — see
    the module docstring for the DST posture. Raises :class:`CronError`
    if nothing matches within ``_MAX_SEARCH_YEARS``.
    """
    if after.tzinfo is None:
        raise CronError("next_after: `after` must be timezone-aware")
    local_after = after.astimezone(tz)
    # Strictly greater than `after`: floor to the minute, then advance
    # one full minute — the minimum possible cron granularity.
    candidate = local_after.replace(second=0, microsecond=0, tzinfo=None) + timedelta(
        minutes=1
    )
    limit = candidate + timedelta(days=365 * _MAX_SEARCH_YEARS)

    while candidate <= limit:
        if candidate.month not in spec.month:
            candidate = _next_month_start(candidate)
            continue
        if not _day_matches(spec, candidate):
            candidate = (candidate + timedelta(days=1)).replace(hour=0, minute=0)
            continue
        if candidate.hour not in spec.hour:
            candidate = (candidate + timedelta(hours=1)).replace(minute=0)
            continue
        if candidate.minute not in spec.minute:
            candidate = candidate + timedelta(minutes=1)
            continue
        aware = candidate.replace(tzinfo=tz)
        return aware.astimezone(UTC)

    raise CronError(
        f"no fire time found within {_MAX_SEARCH_YEARS} years for cron spec"
        f" (after={after.isoformat()})"
    )
