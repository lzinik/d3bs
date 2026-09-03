"""Property tests for `core/workflow/conditions.py` (PR 2.7).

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
"""

from __future__ import annotations

import time
from typing import Any

from hypothesis import given
from hypothesis import strategies as st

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
