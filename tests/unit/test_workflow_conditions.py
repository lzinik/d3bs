"""Native edge-condition evaluation: truthiness, sugar, cache bound, sandbox."""

from __future__ import annotations

from typing import Any

import pytest

from d3bs.core.workflow import conditions
from d3bs.core.workflow.conditions import (
    ConditionError,
    evaluate_condition,
    normalize,
)


def _nodes(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "check": {"status": "ok", "outputs": {"mr_state": "opened", "ci_status": "failed"}, "error": None},
        "diagnose": {"status": "pending", "outputs": {}, "error": None},
    }
    base.update(overrides)
    return base


def _eval(expr: str, **kw: Any) -> bool:
    return evaluate_condition(
        expr,
        trigger=kw.get("trigger", {}),
        nodes=kw.get("nodes", _nodes()),
        run=kw.get("run", {"id": "r-1"}),
    )


# ---------------------------------------------------------------------------
#  Native truthiness — the legacy skip_if string-coercion bug, fixed
# ---------------------------------------------------------------------------


def test_native_none_is_falsy() -> None:
    # legacy skip_if: None renders "None" -> truthy. Here: falsy.
    assert _eval("nodes.check.error") is False


def test_native_falsy_values() -> None:
    nodes = _nodes(extra={"status": "ok", "outputs": {"zero": 0, "empty": [], "f": False}, "error": None})
    assert _eval("nodes.extra.outputs.zero", nodes=nodes) is False
    assert _eval("nodes.extra.outputs.empty", nodes=nodes) is False
    assert _eval("nodes.extra.outputs.f", nodes=nodes) is False


def test_native_truthy_values() -> None:
    assert _eval("nodes.check.outputs.mr_state") is True
    assert _eval("nodes.check.status == 'ok'") is True
    assert _eval("nodes.check.outputs.mr_state in ['merged', 'closed']") is False


# ---------------------------------------------------------------------------
#  $-sugar
# ---------------------------------------------------------------------------


def test_sugar_normalization() -> None:
    assert normalize("$nodes.check.status == 'failed'") == "nodes.check.status == 'failed'"
    assert normalize("$trigger.x and $run.id") == "trigger.x and run.id"
    # only the three roots are sugar; other $ untouched (would fail compile)
    assert normalize("$other.thing") == "$other.thing"


def test_sugar_evaluates_same_as_bare() -> None:
    assert _eval("$nodes.check.outputs.ci_status == 'failed'") is True
    assert _eval("nodes.check.outputs.ci_status == 'failed'") is True


# ---------------------------------------------------------------------------
#  Totality + strictness
# ---------------------------------------------------------------------------


def test_pending_node_totality() -> None:
    # diagnose hasn't run: pre-populated pending shape makes this total
    assert _eval("nodes.diagnose.status == 'pending'") is True
    assert _eval("nodes.diagnose.outputs.summary is defined") is False


def test_typo_node_id_raises() -> None:
    with pytest.raises(ConditionError, match="diagnos"):
        _eval("nodes.diagnos.status == 'pending'")


def test_compile_error_raises_condition_error() -> None:
    with pytest.raises(ConditionError, match="failed to compile"):
        _eval("nodes.check.status ==")


# ---------------------------------------------------------------------------
#  Sandbox + cache bound
# ---------------------------------------------------------------------------


def test_sandbox_blocks_dunder_access() -> None:
    with pytest.raises(ConditionError):
        _eval("nodes.check.__class__")


def test_cache_is_bounded() -> None:
    size_before, cap = conditions.cache_info()
    for i in range(cap + 50):
        _eval(f"1 + {i} > 0")
    size_after, _ = conditions.cache_info()
    assert size_after <= cap


# ---------------------------------------------------------------------------
#  M1: mutation, oversized-op, and range attacks are refused, not silently
#  false and not slow — never confused with an ordinary falsy result.
# ---------------------------------------------------------------------------


def test_mutation_attempt_is_refused_not_silently_true() -> None:
    trigger = {"x": "original"}
    with pytest.raises(ConditionError):
        _eval("trigger.update({'x': 'pwned'}) is none", trigger=trigger)
    # the crux of M1: the sandbox refusing the call must not have let the
    # mutation happen anyway before raising.
    assert trigger == {"x": "original"}


def test_oversized_string_multiply_refused() -> None:
    with pytest.raises(ConditionError, match=r"\*"):
        _eval("('a' * 10**10) == 'x'")


def test_oversized_list_concat_refused() -> None:
    with pytest.raises(ConditionError, match=r"\+"):
        _eval("(['a']*3 + ['b']*70000) == []")


def test_huge_exponent_refused_fast() -> None:
    import time

    t0 = time.monotonic()
    with pytest.raises(ConditionError, match=r"\*\*"):
        _eval("2 ** 2000000000 > 1")
    # must never actually attempt the computation
    assert time.monotonic() - t0 < 1.0


def test_range_is_capped_below_jinjas_own_default() -> None:
    with pytest.raises(ConditionError, match="range"):
        _eval("(range(10**9) | length) > 0")


def test_ordinary_comparisons_and_boolean_logic_unchanged() -> None:
    assert _eval("nodes.check.status == 'ok' and nodes.check.outputs.ci_status == 'failed'") is True
    assert _eval("nodes.check.outputs.mr_state in ['opened', 'draft'] or false") is True
    assert _eval("$nodes.check.status == 'failed'") is False


def test_namespace_and_generation_globals_removed() -> None:
    for expr in ("namespace(x=1)", "lipsum()", "cycler(1, 2)", "joiner()"):
        with pytest.raises(ConditionError):
            _eval(expr)
