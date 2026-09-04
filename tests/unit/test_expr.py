"""Grammar goldens for `core/workflow/expr.py` (PR 3.3 / decision #4):
every operator/filter, precedence, nesting, error positions, the
depth/length caps, null semantics, and the `matches()` regex guard.
"""

from __future__ import annotations

import pytest

from d3bs.core.workflow import expr

CTX = {
    "trigger": {
        "n": 5, "s": "abc", "f": 1.5, "b": True, "items": [1, 2, 3],
        "nested": {"x": 1}, "pull_request": {"number": 42}, "empty": "",
        "zero": 0, "falsy_list": [],
    },
    "nodes": {"a": {"status": "ok", "outputs": {"k": 1}, "error": None}},
    "run": {"id": "r-1", "workflow": "wf", "started_at": "2026-01-01T00:00:00Z"},
}


def _ev(source: str) -> bool:
    return expr.evaluate(source, CTX)


# ---------------------------------------------------------------------------
#  Literals
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source,expected",
    [
        ("'abc' == 'abc'", True),
        ('"abc" == "abc"', True),
        ("'a\\'b' == \"a'b\"", True),
        ('"say \\"hi\\"" == \'say "hi"\'', True),
        ("1 == 1", True),
        ("1.5 == 1.5", True),
        ("-1 == -1", True),
        ("true == true", True),
        ("True == true", True),
        ("false == false", True),
        ("False == false", True),
        ("null == null", True),
        ("None == null", True),
    ],
)
def test_literals(source: str, expected: bool) -> None:
    assert _ev(source) is expected


# ---------------------------------------------------------------------------
#  Refs: dotted paths, [n]/['key'] indexing, missing -> None (never raises)
# ---------------------------------------------------------------------------


def test_ref_dotted_path() -> None:
    assert _ev("$trigger.nested.x == 1") is True
    assert _ev("$nodes.a.status == 'ok'") is True
    assert _ev("$nodes.a.outputs.k == 1") is True
    assert _ev("$nodes.a.error == null") is True
    assert _ev("$run.id == 'r-1'") is True


def test_ref_index_by_number() -> None:
    assert _ev("$trigger.items[0] == 1") is True
    assert _ev("$trigger.items[-1] == 3") is True


def test_ref_index_by_string() -> None:
    assert _ev("$trigger.nested['x'] == 1") is True


def test_missing_ref_is_null_never_raises() -> None:
    assert _ev("$trigger.ghost == null") is True
    assert _ev("$trigger.ghost") is False  # bare ref: null is falsy
    assert _ev("$nodes.ghost.status == 'ok'") is False
    assert _ev("$trigger.nested.deep.deeper == null") is True
    assert _ev("$trigger.items[99] == null") is True
    assert _ev("$trigger.n.cant_descend_into_a_scalar == null") is True


# ---------------------------------------------------------------------------
#  Operators: comparisons, in/not in, and/or/not, precedence
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "source,expected",
    [
        ("$trigger.n == 5", True),
        ("$trigger.n != 5", False),
        ("$trigger.n < 10", True),
        ("$trigger.n <= 5", True),
        ("$trigger.n > 1", True),
        ("$trigger.n >= 5", True),
        ("$trigger.n in [1, 5, 9]", True),
        ("$trigger.n not in [1, 5, 9]", False),
        ("$trigger.n not in [1, 2, 9]", True),
    ],
)
def test_comparison_operators(source: str, expected: bool) -> None:
    assert _ev(source) is expected


def test_incompatible_type_ordering_is_false_not_raise() -> None:
    assert _ev("$trigger.s < 5") is False
    assert _ev("$trigger.s > 5") is False
    assert _ev("5 < $trigger.s") is False


def test_in_on_null_container_is_false() -> None:
    assert _ev("1 in $trigger.ghost") is False
    assert _ev("1 not in $trigger.ghost") is True


def test_boolean_connectors_and_precedence() -> None:
    assert _ev("$trigger.n == 5 and $trigger.s == 'abc'") is True
    assert _ev("$trigger.n == 5 and $trigger.s == 'zzz'") is False
    assert _ev("$trigger.n == 1 or $trigger.s == 'abc'") is True
    assert _ev("not $trigger.b == false") is True
    assert _ev("not ($trigger.n == 5)") is False
    # or binds looser than and: (F and F) or T -> T
    assert _ev("$trigger.n == 1 and $trigger.n == 2 or $trigger.s == 'abc'") is True
    # not binds tighter than and/or
    assert _ev("not $trigger.n == 1 and $trigger.s == 'abc'") is True


def test_parentheses_override_precedence() -> None:
    assert _ev("not ($trigger.n == 1 and $trigger.s == 'abc')") is True


def test_list_literal_membership_and_nesting() -> None:
    assert _ev("$nodes.a.outputs.k in [1, 2, 3]") is True
    assert _ev("$trigger.s in ['abc', 'def']") is True
    assert _ev("(1 in [1, 2]) and (2 in [1, 2])") is True


# ---------------------------------------------------------------------------
#  Filters
# ---------------------------------------------------------------------------


def test_filter_default() -> None:
    assert _ev("$trigger.ghost | default('x') == 'x'") is True
    assert _ev("$trigger.s | default('x') == 'abc'") is True


def test_filter_lower_upper_trim() -> None:
    assert _ev("$trigger.s | upper == 'ABC'") is True
    assert _ev("'ABC' | lower == 'abc'") is True
    assert _ev("'  hi  ' | trim == 'hi'") is True
    # non-string: no-op, never raises
    assert _ev("$trigger.n | upper == 5") is True


def test_filter_length() -> None:
    assert _ev("$trigger.items | length == 3") is True
    assert _ev("$trigger.s | length == 3") is True
    assert _ev("$trigger.ghost | length == 0") is True


def test_filter_int() -> None:
    assert _ev("'42' | int == 42") is True
    assert _ev("'3.7' | int == 3") is True
    assert _ev("'notanumber' | int == 0") is True
    assert _ev("$trigger.ghost | int == 0") is True


def test_filter_string() -> None:
    assert _ev("$trigger.n | string == '5'") is True
    # deliberate divergence from Jinja: null -> '' not 'None'
    assert _ev("$trigger.ghost | string == ''") is True


def test_filter_startswith_endswith_contains() -> None:
    assert _ev("$trigger.s | startswith('ab')") is True
    assert _ev("$trigger.s | endswith('bc')") is True
    assert _ev("$trigger.s | contains('b')") is True
    assert _ev("$trigger.items | contains(2)") is True
    assert _ev("$trigger.n | startswith('5')") is False  # non-string: False, no raise


def test_filter_matches() -> None:
    assert _ev("$trigger.s | matches('^a.c$')") is True
    assert _ev("$trigger.s | matches('zzz')") is False
    assert _ev("$trigger.n | matches('5')") is False  # non-string: False


def test_filter_chaining() -> None:
    assert _ev("$trigger.ghost | default('  HI  ') | trim | lower == 'hi'") is True


# ---------------------------------------------------------------------------
#  Errors — with positions
# ---------------------------------------------------------------------------


def test_unknown_reference_root_errors_with_position() -> None:
    with pytest.raises(expr.ExprError) as ei:
        expr.parse("$stages.x == 1")
    assert ei.value.pos == 1  # right after the "$"


def test_bare_root_with_no_path_errors() -> None:
    with pytest.raises(expr.ExprError):
        expr.parse("$trigger == 1")


def test_unterminated_string_errors_with_position() -> None:
    with pytest.raises(expr.ExprError) as ei:
        expr.parse("$trigger.s == 'abc")
    assert ei.value.pos == 14


def test_unknown_filter_errors() -> None:
    with pytest.raises(expr.ExprError, match="unknown filter"):
        expr.parse("$trigger.s | frobnicate")


def test_filter_wrong_arity_errors() -> None:
    with pytest.raises(expr.ExprError, match="takes 1 argument"):
        expr.parse("$trigger.s | default()")
    with pytest.raises(expr.ExprError, match="takes 0 argument"):
        expr.parse("$trigger.s | lower('x')")


def test_trailing_input_errors() -> None:
    with pytest.raises(expr.ExprError, match="trailing"):
        expr.parse("$trigger.n == 5 5")


def test_unexpected_character_errors() -> None:
    with pytest.raises(expr.ExprError, match="unexpected character"):
        expr.parse("$trigger.n == 5 % 2")


def test_arithmetic_is_not_restricted_grammar() -> None:
    # NO arithmetic, by design (decision #4) — this whole class of
    # expression is rejected here (conditions.py falls back to Jinja).
    assert not expr.is_restricted("$trigger.n + 1 == 6")
    assert not expr.is_restricted("$trigger.n * 2 == 10")


def test_method_calls_are_not_restricted_grammar() -> None:
    assert not expr.is_restricted("$trigger.s.upper() == 'ABC'")


def test_bare_ref_without_dollar_is_not_restricted_grammar() -> None:
    # The `$` sigil is mandatory — sigil collapse (decision #4) means
    # exactly one spelling; a bare ref falls back to Jinja instead.
    assert not expr.is_restricted("trigger.n == 5")


# ---------------------------------------------------------------------------
#  Caps: expression length, AST nesting depth
# ---------------------------------------------------------------------------


def test_expression_length_cap() -> None:
    huge = "$trigger.n == " + "1" * (expr.CONDITION_MAX_LEN + 10)
    with pytest.raises(expr.ExprError, match="exceeds the"):
        expr.parse(huge)


def test_ast_depth_cap() -> None:
    nested = "(" * (expr.MAX_AST_DEPTH + 5) + "$trigger.b" + ")" * (expr.MAX_AST_DEPTH + 5)
    with pytest.raises(expr.ExprError, match="nesting exceeds"):
        expr.parse(nested)


# ---------------------------------------------------------------------------
#  matches() regex guard
# ---------------------------------------------------------------------------


def test_matches_rejects_quantified_group() -> None:
    for bad in ("(a+)+", "(ab)*", "(x)?", "(x){2,}"):
        with pytest.raises(expr.ExprError, match="quantify a group"):
            expr.parse(f"$trigger.s | matches('{bad}')")


def test_matches_rejects_overlong_pattern() -> None:
    with pytest.raises(expr.ExprError, match="exceeds"):
        expr.parse(f"$trigger.s | matches('{'a' * 300}')")


def test_matches_rejects_invalid_regex() -> None:
    with pytest.raises(expr.ExprError, match="not a valid regex"):
        expr.parse("$trigger.s | matches('(unclosed')")


def test_matches_allows_ordinary_quantifiers() -> None:
    assert expr.is_restricted("$trigger.s | matches('a+bc')")
    assert _ev("$trigger.s | matches('a+bc')") is True


# ---------------------------------------------------------------------------
#  is_restricted / referenced_paths
# ---------------------------------------------------------------------------


def test_is_restricted_true_for_valid_expressions() -> None:
    assert expr.is_restricted("$trigger.n == 5 and $nodes.a.status == 'ok'")


def test_is_restricted_false_on_syntax_error() -> None:
    assert not expr.is_restricted("$trigger.n ==")


def test_referenced_paths_collects_every_ref_deduped_and_sorted() -> None:
    ast = expr.parse(
        "$trigger.n == 5 and ($nodes.a.status == 'ok' or $trigger.n == 5) and $run.id == 'r-1'"
    )
    assert expr.referenced_paths(ast) == ["$nodes.a.status", "$run.id", "$trigger.n"]


def test_referenced_paths_includes_index_segments() -> None:
    ast = expr.parse("$trigger.items[0] == 1")
    assert expr.referenced_paths(ast) == ["$trigger.items.0"]


# ---------------------------------------------------------------------------
#  evaluate() accepts a pre-parsed AST too
# ---------------------------------------------------------------------------


def test_evaluate_accepts_preparsed_ast() -> None:
    ast = expr.parse("$trigger.n == 5")
    assert expr.evaluate(ast, CTX) is True
