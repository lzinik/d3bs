"""Property tests for `core/workflow/conditions.py` (PR 2.7, extended by
PR 3.3 with a differential suite against the restricted grammar).

Invariants under test (the CONTRACT, not engine internals — `_eval_condition`
in engine.py wraps this with a wall-clock `asyncio.wait_for` timeout, which
is the engine's own backstop, not something this module needs to enforce
itself; conditions.py's job is to make evaluation SAFE and FAST by
construction via the binop guards + immutable sandbox):

- a random comparison/boolean expression over a generated context never
  raises anything but the documented `ConditionError`
- evaluation is deterministic: same expr + same context -> same outcome
- evaluation completes well under the engine's 2s condition-timeout budget
- mutation attempts (`.update`, `.pop`, `.append`) on context containers
  always raise (ConditionError), never silently succeed

PR 3.3 adds a DIFFERENTIAL suite: for the subset of expressions both the
restricted grammar (`expr.py`) and the legacy Jinja sandbox accept and
agree on the MEANING of (same-typed operands so ordering/`in` never hits
a type-incompatibility divergence; refs that always resolve to a
PRESENT value so "missing ref" never hits the null-safety divergence),
`expr.evaluate` and the Jinja evaluator must return the identical
result. The known, deliberate divergences between the two grammars are
NOT fuzzed — they are asserted directly, by name, in the "Deliberate
divergences" section below.
"""

from __future__ import annotations

import time
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from d3bs.core.workflow import conditions
from d3bs.core.workflow.conditions import ConditionError, evaluate_condition

_TRIGGER = {"n": 5, "s": "abc", "f": 1.5, "b": True, "items": [1, 2, 3], "nested": {"x": 1}}
_NODES = {"a": {"status": "ok", "outputs": {"k": 1}, "error": None}}
_RUN = {"id": "r1", "workflow": "wf", "started_at": "2026-01-01T00:00:00Z"}

_REFS = [
    "trigger.n", "trigger.s", "trigger.f", "trigger.b", "trigger.items",
    "trigger.nested.x", "nodes.a.status", "nodes.a.outputs.k", "nodes.a.error", "run.id",
]
_LITERALS = ["1", "0", "-5", "1.5", "'abc'", "'xyz'", "true", "false", "none", "3", "'d3bs'"]
_OPS = ["==", "!=", "<", "<=", ">", ">="]
_CONNECTORS = ["and", "or"]

# Sugar or bare form, mirroring what a real edge `if:` may write.
_operand = st.one_of(
    st.sampled_from(_LITERALS),
    st.sampled_from(_REFS),
    st.sampled_from([f"${r}" for r in _REFS]),
)


@st.composite
def _boolean_expr(draw: st.DrawFn) -> str:
    n_terms = draw(st.integers(min_value=1, max_value=3))
    terms = []
    for _ in range(n_terms):
        left = draw(_operand)
        op = draw(st.sampled_from(_OPS))
        right = draw(_operand)
        term = f"({left} {op} {right})"
        if draw(st.booleans()):
            term = f"not {term}"
        terms.append(term)
    connector = draw(st.sampled_from(_CONNECTORS))
    return f" {connector} ".join(terms)


_CONDITION_BUDGET_SECONDS = 2.0


def _eval(expr: str) -> bool | ConditionError:
    try:
        return evaluate_condition(expr, trigger=_TRIGGER, nodes=_NODES, run=_RUN)
    except ConditionError as e:
        return e


@given(expr=_boolean_expr())
def test_random_boolean_expr_never_raises_anything_but_condition_error(expr: str) -> None:
    try:
        start = time.monotonic()
        evaluate_condition(expr, trigger=_TRIGGER, nodes=_NODES, run=_RUN)
        elapsed = time.monotonic() - start
    except ConditionError:
        return  # documented, allowed outcome (e.g. a type-mismatched comparison)
    except Exception as e:  # pragma: no cover - failure path
        raise AssertionError(
            f"{expr!r} raised {type(e).__name__} instead of ConditionError: {e}"
        ) from e
    assert elapsed < _CONDITION_BUDGET_SECONDS, (
        f"{expr!r} took {elapsed:.3f}s, over the {_CONDITION_BUDGET_SECONDS}s budget"
    )


@given(expr=_boolean_expr())
def test_evaluation_is_deterministic(expr: str) -> None:
    first = _eval(expr)
    second = _eval(expr)
    if isinstance(first, ConditionError):
        assert isinstance(second, ConditionError)
    else:
        assert first is second or first == second


# ---------------------------------------------------------------------------
#  Mutation attempts always raise (never silently mutate live run state).
# ---------------------------------------------------------------------------

_MUTATIONS = [
    "trigger.update({'x': 1})",
    "trigger.pop('n')",
    "trigger.items.append(4)",
    "trigger.items.pop()",
    "nodes.a.outputs.update({'z': 1})",
    "$trigger.update({'x': 1})",
]


@given(expr=st.sampled_from(_MUTATIONS))
def test_mutation_attempts_always_raise(expr: str) -> None:
    trigger = {"n": 5, "items": [1, 2, 3]}
    nodes = {"a": {"status": "ok", "outputs": {"k": 1}, "error": None}}
    trigger_before = dict(trigger)
    items_before = list(trigger["items"])  # type: ignore[arg-type]
    try:
        evaluate_condition(expr, trigger=trigger, nodes=nodes, run=_RUN)
    except ConditionError:
        pass
    else:
        raise AssertionError(f"expected {expr!r} to raise ConditionError")
    # And, belt-and-suspenders: the attempted mutation never actually landed.
    assert trigger == trigger_before or "outputs" in expr
    assert trigger["items"] == items_before  # type: ignore[index]


def test_mutation_on_nested_dict_never_lands() -> None:
    nodes: dict[str, Any] = {"a": {"status": "ok", "outputs": {"k": 1}, "error": None}}
    try:
        evaluate_condition(
            "nodes.a.outputs.update({'z': 1})", trigger=_TRIGGER, nodes=nodes, run=_RUN
        )
    except ConditionError:
        pass
    else:
        raise AssertionError("expected ConditionError")
    assert nodes["a"]["outputs"] == {"k": 1}


# ---------------------------------------------------------------------------
#  PR 3.3: differential — restricted grammar vs Jinja fallback, on the
#  shared subset both accept and mean the same thing over.
#
#  `_evaluate_condition_jinja` is the oracle: `conditions.py`'s own
#  docstring names it exactly that, and it is the pre-PR-3.3 evaluator
#  kept verbatim. Every ref below resolves to a PRESENT value (never a
#  typo) and every comparison pairs same-typed operands — the two axes
#  the "Deliberate divergences" section covers explicitly instead.
# ---------------------------------------------------------------------------

_D_TRIGGER = {"n": 5, "f": 1.5, "s": "abc", "b": True}
_D_NODES = {"a": {"status": "ok", "outputs": {"k": 7}, "error": "none"}}
_D_RUN = {"id": "r-1", "workflow": "wf", "started_at": "2026-01-01T00:00:00Z"}

_D_NUM_OPERANDS = ["$trigger.n", "$trigger.f", "1", "0", "-5", "1.5", "5"]
_D_STR_OPERANDS = ["$trigger.s", "$nodes.a.status", "'abc'", "'ok'", "'zzz'"]
_D_BOOL_OPERANDS = ["$trigger.b", "true", "false"]
_D_OPS = ["==", "!=", "<", "<=", ">", ">="]


def _diff_eval_restricted(source: str) -> bool:
    return evaluate_condition(source, trigger=_D_TRIGGER, nodes=_D_NODES, run=_D_RUN)


def _diff_eval_jinja(source: str) -> bool:
    return conditions._evaluate_condition_jinja(
        source, trigger=_D_TRIGGER, nodes=_D_NODES, run=_D_RUN
    )


@st.composite
def _typed_comparison(draw: st.DrawFn) -> str:
    operands = draw(st.sampled_from([_D_NUM_OPERANDS, _D_STR_OPERANDS, _D_BOOL_OPERANDS]))
    left = draw(st.sampled_from(operands))
    op = draw(st.sampled_from(_D_OPS))
    right = draw(st.sampled_from(operands))
    term = f"({left} {op} {right})"
    return f"not {term}" if draw(st.booleans()) else term


@st.composite
def _restricted_boolean_expr(draw: st.DrawFn) -> str:
    n_terms = draw(st.integers(min_value=1, max_value=3))
    terms = [draw(_typed_comparison()) for _ in range(n_terms)]
    connector = draw(st.sampled_from(["and", "or"]))
    return f" {connector} ".join(terms)


@given(source=_restricted_boolean_expr())
def test_restricted_and_jinja_agree_on_the_shared_subset(source: str) -> None:
    from d3bs.core.workflow import expr as _expr

    assert _expr.is_restricted(source), f"fuzzer emitted a non-restricted expr: {source!r}"
    assert _diff_eval_restricted(source) == _diff_eval_jinja(source)


# Filters shared by name between the two grammars (Jinja builtins:
# default/lower/upper/trim/length/int/string) — startswith/endswith/
# contains/matches are restricted-grammar-only (not Jinja builtins) and
# so are never comparable this way.
_D_SHARED_FILTERS_STR = ["lower", "upper", "trim", "string"]


@given(
    base=st.sampled_from(_D_STR_OPERANDS),
    filt=st.sampled_from(_D_SHARED_FILTERS_STR),
)
def test_shared_string_filters_agree(base: str, filt: str) -> None:
    source = f"{base} | {filt}"
    assert _diff_eval_restricted(source) == _diff_eval_jinja(source)


@given(base=st.sampled_from(_D_NUM_OPERANDS + ["'42'", "'3.7'", "'notanumber'"]))
def test_shared_int_filter_agrees_on_numeric_and_numeric_strings(base: str) -> None:
    source = f"{base} | int"
    assert _diff_eval_restricted(source) == _diff_eval_jinja(source)


@given(base=st.sampled_from(_D_STR_OPERANDS))
def test_shared_length_filter_agrees_on_strings(base: str) -> None:
    # `length` on a non-sized type (e.g. an int) is one of the documented
    # divergences (Jinja raises, the restricted grammar returns 0) — see
    # `test_length_filter_on_non_container_diverges` below. Only strings
    # (both sides agree len() is well-defined) are fuzzed here.
    source = f"{base} | length == {base} | length"
    assert _diff_eval_restricted(source) == _diff_eval_jinja(source) is True


# ---------------------------------------------------------------------------
#  Deliberate divergences — asserted directly, not fuzzed (see the ADR,
#  docs/adr/0002-condition-language.md, "Consequences").
# ---------------------------------------------------------------------------


def test_divergence_missing_ref_is_null_not_a_raise() -> None:
    """Restricted: a typo'd/missing ref resolves to None, never raises.
    Jinja (StrictUndefined): raises ConditionError. This is the
    headline, intentional divergence of decision #4 — see expr.py's
    module docstring for the tradeoff (a typo'd $nodes.<id> is instead
    caught STATICALLY at document-load time; schema.py)."""
    assert evaluate_condition(
        "$trigger.totally_missing == null", trigger={}, nodes={}, run={}
    ) is True
    with pytest.raises(ConditionError):
        conditions._evaluate_condition_jinja(
            "trigger.totally_missing == none", trigger={}, nodes={}, run={}
        )


def test_divergence_incompatible_ordering_is_false_not_a_raise() -> None:
    assert evaluate_condition(
        "$trigger.s < 5", trigger={"s": "abc"}, nodes={}, run={}
    ) is False
    with pytest.raises(ConditionError):
        conditions._evaluate_condition_jinja(
            "trigger.s < 5", trigger={"s": "abc"}, nodes={}, run={}
        )


def test_divergence_default_filter_does_not_catch_a_real_none_in_jinja() -> None:
    """Jinja's `default()` only replaces Undefined, never a REAL `None`
    value read from the context; the restricted grammar's `default()`
    treats "missing" and "a stored None" identically (both are Python
    `None` once resolved — see expr.py's `_walk_ref`), so it DOES
    replace a real None. Deliberate: it is what makes
    `$nodes.<id>.outputs.x | default('') == 'y'` null-safe regardless of
    whether `x` is absent or explicitly recorded as null."""
    nodes = {"a": {"status": "ok", "outputs": {}, "error": None}}
    assert evaluate_condition(
        "$nodes.a.error | default('none') == 'none'", trigger={}, nodes=nodes, run={}
    ) is True
    assert conditions._evaluate_condition_jinja(
        "nodes.a.error | default('none') == 'none'", trigger={}, nodes=nodes, run={}
    ) is False


def test_divergence_string_filter_on_none() -> None:
    """Restricted: `None | string == ''` (null-safe by design). Jinja:
    `none|string` renders the literal text `'None'` (truthy, non-empty)."""
    nodes = {"a": {"status": "ok", "outputs": {}, "error": None}}
    assert evaluate_condition(
        "$nodes.a.error | string == ''", trigger={}, nodes=nodes, run={}
    ) is True
    assert conditions._evaluate_condition_jinja(
        "nodes.a.error | string", trigger={}, nodes=nodes, run={}
    ) is True  # "None" is truthy


def test_length_filter_on_non_container_diverges() -> None:
    """Restricted: `length` on a non-sized value (e.g. an int) fails
    soft, returning 0 — never raises (see expr.py's module docstring:
    "pure and total"). Jinja's builtin `length` filter raises
    `TypeError: object of type 'int' has no len()`, wrapped as
    ConditionError."""
    assert evaluate_condition(
        "$trigger.n | length == 0", trigger={"n": 5}, nodes={}, run={}
    ) is True
    with pytest.raises(ConditionError):
        conditions._evaluate_condition_jinja(
            "trigger.n | length == 0", trigger={"n": 5}, nodes={}, run={}
        )


def test_divergence_bare_ref_form_always_uses_jinja() -> None:
    """The `$` sigil is MANDATORY in the restricted grammar (sigil
    collapse, decision #4) — a bare (un-sugared) condition, however
    simple, always falls back to the deprecated Jinja evaluator. Not a
    semantic divergence (both would agree if the restricted grammar
    accepted bare refs) — documented because it means EVERY existing
    bare-form condition in the wild keeps its exact pre-PR-3.3 runtime
    behavior (including StrictUndefined raising on a typo) until
    rewritten with the `$` sigil."""
    from d3bs.core.workflow import expr as _expr

    assert not _expr.is_restricted("trigger.n == 5")
