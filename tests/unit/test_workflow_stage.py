"""Unit tests for `d3bs.core.workflow.stage`: the stage types and
`$`-reference resolver shared by the graph engine and the frozen legacy
pipeline.

Moved (Phase 3, decision #2 — legacy freeze) from `test_pipeline.py`
alongside the code: these tests exercised `_resolve_ref`/`resolve_ref`
and the dunder-path security guard, which now live in
`core/workflow/stage.py` rather than `core/pipeline.py`. `core.pipeline`
re-exports the same names, so the legacy-facing tests in
`test_pipeline.py` are unaffected and keep testing via that import path.
"""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.providers import Ticket
from d3bs.core.workflow.stage import PipelineError, _resolve_ref, resolve_ref

# ---------- reference resolution -------------------------------------------


def test_resolve_event_ref() -> None:
    ctx = {"event": {"ticket": {"id": "PROJ-1"}}}
    assert _resolve_ref("$event.ticket.id", ctx) == "PROJ-1"


def test_resolve_stages_ref() -> None:
    ctx = {
        "event": {},
        "stages": {"x": {"outputs": {"y": 42}}},
    }
    assert _resolve_ref("$stages.x.outputs.y", ctx) == 42


def test_resolve_literal_passes_through() -> None:
    ctx: dict[str, Any] = {}
    assert _resolve_ref("plain string", ctx) == "plain string"
    assert _resolve_ref(42, ctx) == 42  # type: ignore[arg-type]


def test_resolve_missing_ref_raises() -> None:
    with pytest.raises(PipelineError, match="could not be resolved"):
        _resolve_ref("$event.missing.deeper", {"event": {"x": 1}})


def test_resolve_ref_public_name_is_the_same_function() -> None:
    """`resolve_ref` is the new public name; `_resolve_ref` is kept as an
    alias for the legacy spelling — both must behave identically."""
    assert resolve_ref is _resolve_ref
    ctx = {"event": {"ticket": {"id": "PROJ-1"}}}
    assert resolve_ref("$event.ticket.id", ctx) == "PROJ-1"


# ---------- dunder-path security guard --------------------------------------
#
# S4 (round-2 audit) — pipeline $ref rejects underscore/dunder path parts
# (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold, and
# moved here in Phase 3 with the code under test. This is the shared
# stage-resolver's own dunder guard; the newer workflow-document resolver
# has the analogous guard on its own refs.py/conditions.py, covered
# separately in test_workflow_refs.py / test_workflow_conditions.py /
# test_props_refs.py — different modules, not duplicates of these.


def test_s4_ref_with_dunder_part_is_rejected() -> None:
    with pytest.raises(PipelineError, match="underscore-prefixed"):
        _resolve_ref("$event.ticket.__class__", {"event": {"ticket": Ticket(id="X", title="t")}})


def test_s4_ref_with_single_underscore_is_rejected() -> None:
    with pytest.raises(PipelineError, match="underscore-prefixed"):
        _resolve_ref("$event._private", {"event": {"_private": "secret"}})


def test_s4_normal_ref_still_resolves() -> None:
    assert _resolve_ref("$event.ticket.id", {"event": {"ticket": {"id": "PROJ-1"}}}) == "PROJ-1"
