"""The restricted condition/expression grammar (decision #4, PR 3.3).

A small, dependency-free tokenizer + recursive-descent parser + evaluator
for edge `if:` conditions and other builder-visible boolean expressions.
It replaces full Jinja for the common case; Jinja stays available as a
one-release deprecated fallback (see `conditions.py`) for anything this
grammar does not accept.

Grammar (EBNF; also reproduced in `docs/adr/0002-condition-language.md`)::

    expr        = or_expr
    or_expr     = and_expr ( "or" and_expr )*
    and_expr    = not_expr ( "and" not_expr )*
    not_expr    = "not" not_expr | comparison
    comparison  = value [ comp_op value ]
    comp_op     = "==" | "!=" | "<=" | ">=" | "<" | ">" | "in" | "not" "in"
    value       = postfix ( "|" filter )*
    postfix     = literal | ref | list | "(" expr ")"
    literal     = STRING | NUMBER | "true" | "false" | "null"
                | "True" | "False" | "None"
    list        = "[" [ expr ( "," expr )* [","] ] "]"
    ref         = "$" root ( "." NAME | "[" ( NUMBER | STRING ) "]" )*
    root        = "trigger" | "nodes" | "run"
    filter      = NAME [ "(" [ literal ( "," literal )* ] ")" ]

Deliberately excluded, by design (decision #4): arithmetic (`+ - * / **`),
method calls, attribute access beyond a `$`-ref path, assignment, and any
callable other than the fixed filter set below. The `$` sigil on a ref is
MANDATORY — unlike the legacy Jinja sandbox (`conditions.py`), which also
accepted a bare `trigger.x` form as sugar-free input, this grammar has
exactly one spelling for "reference the run" so a document author is
never in doubt about which dialect is in play. A bare (un-sugared)
condition therefore always falls through to the Jinja fallback in
`conditions.py` — never partially parsed here.

Fixed filter set (all pure, all total — never raise):
``default(x)``, ``lower``, ``upper``, ``trim``, ``length``, ``int``,
``string``, ``startswith(s)``, ``endswith(s)``, ``contains(s)``,
``matches(regex)``. Filter arguments are literals only (no nested refs)
— see `comparison`/`value` above.

Semantics:

- A missing ref (unknown root path segment, out-of-range index, or a
  path that descends into a non-container) resolves to ``None`` — it
  never raises. This is the headline divergence from the Jinja sandbox's
  ``StrictUndefined``, which raises on an unknown attribute; see the ADR
  for the tradeoff (a typo in a `$nodes.<id>` ref is instead caught
  STATICALLY at document-load time in `schema.py`, which can see the
  whole node-id set — an improvement on the old runtime-only check for
  the common case, at the cost of no longer catching a typo'd
  ``$trigger.<key>`` path, which is inherently dynamic).
- Comparisons between incompatible types are ``False`` for ordering
  operators (``< <= > >=``) rather than raising ``TypeError``; ``==``/
  ``!=`` already have this property in plain Python.
- ``in``/``not in`` treat a ``None`` container as empty (``in`` -> False,
  `not in` -> True) rather than raising.
- The final result is coerced to ``bool`` with Python/Jinja-like
  truthiness (``0``, ``""``, ``[]``, ``{}``, ``None``, ``False`` are
  falsy).
- Evaluation is pure and bounded: no I/O, no mutation, AST depth capped
  at `MAX_AST_DEPTH`, source length capped at `CONDITION_MAX_LEN`. It
  needs no wall-clock timeout (unlike the Jinja sandbox, which still
  gets one as a backstop — see `engine.py`'s `_eval_condition`).

Public API: `parse`, `evaluate`, `is_restricted`, `referenced_paths`,
`ExprError`.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

#: Hard ceiling on the SOURCE TEXT of one expression. Kept equal to
#: `schema.CONDITION_MAX_LEN` (the ``EdgeSpec.if_`` pydantic field cap) so
#: this module's own bound is never the SURPRISING one — it also applies
#: to builder-visible expressions this grammar parses outside an edge
#: `if:`, which have no pydantic field to enforce it for them.
CONDITION_MAX_LEN = 1024

#: Hard ceiling on AST nesting depth (parens, nested filters/lists). A
#: parser recursion bound, not a runtime one — evaluation itself is
#: iterative-ish per node and cheap regardless of depth.
MAX_AST_DEPTH = 32

_ROOTS = ("trigger", "nodes", "run")
_KEYWORDS = frozenset(
    {"and", "or", "not", "in", "true", "false", "null", "True", "False", "None"}
)
_FILTER_NAMES = frozenset(
    {
        "default", "lower", "upper", "trim", "length", "int", "string",
        "startswith", "endswith", "contains", "matches",
    }
)
_FILTER_ARITY = {  # name -> exact arg count required
    "default": 1, "lower": 0, "upper": 0, "trim": 0, "length": 0,
    "int": 0, "string": 0, "startswith": 1, "endswith": 1,
    "contains": 1, "matches": 1,
}

_REGEX_MAX_LEN = 200
#: Simple ReDoS guard: refuse to compile a `matches()` pattern that
#: quantifies a GROUP at all (`(...)＋`, `(...)*`, `(...)?`, `(...){n,}`).
#: A quantified group is the shape every catastrophic-backtracking regex
#: needs; banning it outright — rather than trying to detect "nested"
#: quantifiers specifically — is blunt (it also rejects some safe
#: patterns like `(ab)+`) but simple to reason about and to test.
_QUANTIFIED_GROUP_RE = re.compile(r"\)[*+?]|\)\{\d")


class ExprError(Exception):
    """A restricted-grammar expression failed to parse or (rarely) to
    evaluate. Carries the character offset the problem was found at,
    when known."""

    def __init__(self, message: str, pos: int | None = None) -> None:
        self.pos = pos
        located = f"position {pos}: {message}" if pos is not None else message
        super().__init__(located)


# ----------------------------------------------------------------------
#  AST — immutable (frozen dataclasses); never mutated post-parse.
# ----------------------------------------------------------------------


class Node:
    """Base class for every AST node — exists only for `isinstance`."""


@dataclass(frozen=True)
class Lit(Node):
    value: Any


@dataclass(frozen=True)
class ListLit(Node):
    items: tuple[Node, ...]


@dataclass(frozen=True)
class Ref(Node):
    root: str
    #: each segment is either a `str` (attribute/dotted/`['key']`) or an
    #: `int` (`[n]`).
    path: tuple[str | int, ...]


@dataclass(frozen=True)
class FilterCall(Node):
    name: str
    args: tuple[Lit, ...]


@dataclass(frozen=True)
class Value(Node):
    """A postfix operand with zero or more filters applied left to right."""

    base: Node
    filters: tuple[FilterCall, ...]


@dataclass(frozen=True)
class Compare(Node):
    left: Node
    op: str  # "==" "!=" "<" "<=" ">" ">=" "in" "not in"
    right: Node


@dataclass(frozen=True)
class Not(Node):
    operand: Node


@dataclass(frozen=True)
class BoolOp(Node):
    op: str  # "and" | "or"
    values: tuple[Node, ...]


Expr = Node

__all__ = [
    "CONDITION_MAX_LEN",
    "MAX_AST_DEPTH",
    "ExprError",
    "Expr",
    "parse",
    "evaluate",
    "is_restricted",
    "referenced_paths",
]


# ----------------------------------------------------------------------
#  Tokenizer
# ----------------------------------------------------------------------


@dataclass(frozen=True)
class _Token:
    kind: str  # STRING NUMBER NAME DOLLAR . [ ] ( ) , | == != <= >= < > EOF
    text: str
    value: Any = None
    pos: int = 0


_TWO_CHAR_OPS = {"==", "!=", "<=", ">="}
_ONE_CHAR_OPS = {"<", ">"}
_PUNCT = {".", "[", "]", "(", ")", ",", "|"}
_NAME_START_RE = re.compile(r"[A-Za-z_]")
_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_NUMBER_RE = re.compile(r"-?\d+(\.\d+)?")


def _tokenize(text: str) -> list[_Token]:
    if len(text) > CONDITION_MAX_LEN:
        raise ExprError(
            f"expression exceeds the {CONDITION_MAX_LEN}-char cap "
            f"({len(text)} chars)"
        )
    tokens: list[_Token] = []
    i = 0
    n = len(text)
    while i < n:
        c = text[i]
        if c.isspace():
            i += 1
            continue
        if c == "$":
            tokens.append(_Token("DOLLAR", "$", pos=i))
            i += 1
            continue
        if c in ("'", '"'):
            start = i
            quote = c
            i += 1
            buf: list[str] = []
            while True:
                if i >= n:
                    raise ExprError("unterminated string literal", start)
                ch = text[i]
                if ch == "\\" and i + 1 < n:
                    nxt = text[i + 1]
                    escapes = {
                        "n": "\n", "t": "\t", "r": "\r", "\\": "\\",
                        "'": "'", '"': '"',
                    }
                    buf.append(escapes.get(nxt, nxt))
                    i += 2
                    continue
                if ch == quote:
                    i += 1
                    break
                buf.append(ch)
                i += 1
            tokens.append(_Token("STRING", text[start:i], value="".join(buf), pos=start))
            continue
        if c.isdigit() or (c == "-" and i + 1 < n and text[i + 1].isdigit()):
            m = _NUMBER_RE.match(text, i)
            assert m is not None
            raw = m.group(0)
            value: Any = float(raw) if "." in raw else int(raw)
            tokens.append(_Token("NUMBER", raw, value=value, pos=i))
            i = m.end()
            continue
        if _NAME_START_RE.match(c):
            m = _NAME_RE.match(text, i)
            assert m is not None
            raw = m.group(0)
            tokens.append(_Token("NAME", raw, pos=i))
            i = m.end()
            continue
        two = text[i : i + 2]
        if two in _TWO_CHAR_OPS:
            tokens.append(_Token(two, two, pos=i))
            i += 2
            continue
        if c in _ONE_CHAR_OPS:
            tokens.append(_Token(c, c, pos=i))
            i += 1
            continue
        if c in _PUNCT:
            tokens.append(_Token(c, c, pos=i))
            i += 1
            continue
        raise ExprError(f"unexpected character {c!r}", i)
    tokens.append(_Token("EOF", "", pos=n))
    return tokens


# ----------------------------------------------------------------------
#  Parser (recursive descent, depth-bounded)
# ----------------------------------------------------------------------


class _Parser:
    def __init__(self, tokens: list[_Token]) -> None:
        self._toks = tokens
        self._i = 0
        self._depth = 0

    def _peek(self) -> _Token:
        return self._toks[self._i]

    def peek(self) -> _Token:
        """Public accessor — used by module-level `parse()`'s
        trailing-input check after `parse_expr()` returns."""
        return self._peek()

    def _advance(self) -> _Token:
        tok = self._toks[self._i]
        if tok.kind != "EOF":
            self._i += 1
        return tok

    def _expect(self, kind: str) -> _Token:
        tok = self._peek()
        if tok.kind != kind:
            found = repr(tok.text) if tok.text else "end of input"
            raise ExprError(f"expected {kind!r}, found {found}", tok.pos)
        return self._advance()

    def _enter(self) -> None:
        self._depth += 1
        if self._depth > MAX_AST_DEPTH:
            raise ExprError(
                f"expression nesting exceeds the {MAX_AST_DEPTH}-level cap",
                self._peek().pos,
            )

    def _leave(self) -> None:
        self._depth -= 1

    # expr = or_expr
    def parse_expr(self) -> Node:
        self._enter()
        try:
            return self._or_expr()
        finally:
            self._leave()

    def _or_expr(self) -> Node:
        first = self._and_expr()
        values = [first]
        while self._peek().kind == "NAME" and self._peek().text == "or":
            self._advance()
            values.append(self._and_expr())
        return values[0] if len(values) == 1 else BoolOp("or", tuple(values))

    def _and_expr(self) -> Node:
        first = self._not_expr()
        values = [first]
        while self._peek().kind == "NAME" and self._peek().text == "and":
            self._advance()
            values.append(self._not_expr())
        return values[0] if len(values) == 1 else BoolOp("and", tuple(values))

    def _not_expr(self) -> Node:
        if self._peek().kind == "NAME" and self._peek().text == "not":
            self._advance()
            self._enter()
            try:
                return Not(self._not_expr())
            finally:
                self._leave()
        return self._comparison()

    def _comparison(self) -> Node:
        left = self._value()
        op = self._maybe_comp_op()
        if op is None:
            return left
        right = self._value()
        return Compare(left, op, right)

    def _maybe_comp_op(self) -> str | None:
        tok = self._peek()
        if tok.kind in ("==", "!=", "<=", ">=", "<", ">"):
            self._advance()
            return tok.kind
        if tok.kind == "NAME" and tok.text == "in":
            self._advance()
            return "in"
        if tok.kind == "NAME" and tok.text == "not":
            nxt = self._toks[self._i + 1] if self._i + 1 < len(self._toks) else None
            if nxt is not None and nxt.kind == "NAME" and nxt.text == "in":
                self._advance()
                self._advance()
                return "not in"
        return None

    def _value(self) -> Node:
        self._enter()
        try:
            base = self._postfix()
            filters: list[FilterCall] = []
            while self._peek().kind == "|":
                self._advance()
                filters.append(self._filter())
            if not filters:
                return base
            return Value(base, tuple(filters))
        finally:
            self._leave()

    def _filter(self) -> FilterCall:
        tok = self._expect("NAME")
        name = tok.text
        if name not in _FILTER_NAMES:
            raise ExprError(
                f"unknown filter {name!r} (known: {', '.join(sorted(_FILTER_NAMES))})",
                tok.pos,
            )
        args: list[Lit] = []
        if self._peek().kind == "(":
            self._advance()
            if self._peek().kind != ")":
                args.append(self._literal())
                while self._peek().kind == ",":
                    self._advance()
                    args.append(self._literal())
            self._expect(")")
        arity = _FILTER_ARITY[name]
        if len(args) != arity:
            raise ExprError(
                f"filter {name!r} takes {arity} argument(s), got {len(args)}", tok.pos
            )
        if name == "matches":
            _validate_regex_literal(str(args[0].value), tok.pos)
        return FilterCall(name, tuple(args))

    def _postfix(self) -> Node:
        self._enter()
        try:
            tok = self._peek()
            if tok.kind == "DOLLAR":
                return self._ref()
            if tok.kind == "[":
                return self._list_lit()
            if tok.kind == "(":
                self._advance()
                inner = self.parse_expr()
                self._expect(")")
                return inner
            return self._literal()
        finally:
            self._leave()

    def _list_lit(self) -> Node:
        self._expect("[")
        items: list[Node] = []
        if self._peek().kind != "]":
            items.append(self.parse_expr())
            while self._peek().kind == ",":
                self._advance()
                if self._peek().kind == "]":  # trailing comma
                    break
                items.append(self.parse_expr())
        self._expect("]")
        return ListLit(tuple(items))

    def _ref(self) -> Node:
        start = self._peek().pos
        self._expect("DOLLAR")
        root_tok = self._expect("NAME")
        if root_tok.text not in _ROOTS:
            raise ExprError(
                f"unknown reference root {root_tok.text!r} "
                f"(expected one of {', '.join(_ROOTS)})",
                root_tok.pos,
            )
        path: list[str | int] = []
        while True:
            tok = self._peek()
            if tok.kind == ".":
                self._advance()
                seg = self._expect("NAME")
                path.append(seg.text)
                continue
            if tok.kind == "[":
                self._advance()
                idx_tok = self._peek()
                if (idx_tok.kind == "NUMBER" and isinstance(idx_tok.value, int)) or idx_tok.kind == "STRING":
                    self._advance()
                    path.append(idx_tok.value)
                else:
                    raise ExprError(
                        "expected an integer or string index inside [...]", idx_tok.pos
                    )
                self._expect("]")
                continue
            break
        if not path:
            raise ExprError(
                f"a bare ${root_tok.text} with no path is not a valid reference", start
            )
        return Ref(root_tok.text, tuple(path))

    def _literal(self) -> Lit:
        tok = self._peek()
        if tok.kind == "STRING":
            self._advance()
            return Lit(tok.value)
        if tok.kind == "NUMBER":
            self._advance()
            return Lit(tok.value)
        if tok.kind == "NAME" and tok.text in ("true", "True"):
            self._advance()
            return Lit(True)
        if tok.kind == "NAME" and tok.text in ("false", "False"):
            self._advance()
            return Lit(False)
        if tok.kind == "NAME" and tok.text in ("null", "None"):
            self._advance()
            return Lit(None)
        found = repr(tok.text) if tok.text else "end of input"
        raise ExprError(f"expected a literal, ref, list or '(', found {found}", tok.pos)


def _validate_regex_literal(pattern: str, pos: int) -> None:
    if len(pattern) > _REGEX_MAX_LEN:
        raise ExprError(f"matches() pattern exceeds {_REGEX_MAX_LEN} chars", pos)
    if _QUANTIFIED_GROUP_RE.search(pattern):
        raise ExprError(
            "matches() pattern may not quantify a group — e.g. (x)+, (x)*, "
            "(x)?, (x){n,} are rejected as a simple guard against "
            "catastrophic backtracking; quantify the characters directly "
            "instead (e.g. x+ not (x)+)",
            pos,
        )
    try:
        re.compile(pattern)
    except re.error as e:
        raise ExprError(f"matches() pattern is not a valid regex: {e}", pos) from e


def parse(expr: str) -> Node:
    """Parse ``expr`` under the restricted grammar. Raises `ExprError`
    (with a character position) on anything this grammar does not
    accept — including a fully valid Jinja expression that uses
    arithmetic, method calls, or a bare (non-`$`) reference; those are
    the caller's (``conditions.py``'s) cue to fall back."""
    tokens = _tokenize(expr)
    parser = _Parser(tokens)
    node = parser.parse_expr()
    trailing = parser.peek()
    if trailing.kind != "EOF":
        raise ExprError(f"unexpected trailing input {trailing.text!r}", trailing.pos)
    return node


def is_restricted(expr: str) -> bool:
    """True iff ``expr`` parses (without evaluating) under this grammar."""
    try:
        parse(expr)
    except ExprError:
        return False
    return True


# ----------------------------------------------------------------------
#  Evaluator — pure, total, never raises for a well-formed AST.
# ----------------------------------------------------------------------

def _truthy(value: Any) -> bool:
    return bool(value)


def _walk_ref(ref: Ref, ctx: Any) -> Any:
    # NOTE: the engine (`engine._freeze_for_condition`) evaluates
    # conditions over READ-ONLY views — dicts become `MappingProxyType`,
    # lists become `tuple` — for defense in depth against a sandbox gap
    # letting a condition mutate live run state. Every container check
    # here therefore goes through `collections.abc.Mapping`/`Sequence`,
    # never a bare `isinstance(x, dict)`/`(list, tuple)`, so a frozen
    # view walks exactly like a plain dict/list would.
    current: Any = ctx.get(ref.root) if isinstance(ctx, Mapping) else None
    for seg in ref.path:
        if current is None:
            return None
        if isinstance(seg, int):
            if (
                isinstance(current, Sequence)
                and not isinstance(current, (str, bytes))
                and -len(current) <= seg < len(current)
            ):
                current = current[seg]
            else:
                return None
        else:  # str: dict key (dotted attr or ['key'])
            if isinstance(current, Mapping):
                current = current.get(seg)
            else:
                return None
    return current


def _contains(container: Any, item: Any) -> bool:
    if container is None:
        return False
    if isinstance(container, str):
        return isinstance(item, str) and item in container
    if isinstance(container, (Mapping, Sequence)):
        try:
            return item in container
        except TypeError:
            return False
    return False


def _compare(op: str, left: Any, right: Any) -> bool:
    if op == "==":
        return bool(left == right)
    if op == "!=":
        return bool(left != right)
    if op == "in":
        return _contains(right, left)
    if op == "not in":
        return not _contains(right, left)
    # ordering operators: incompatible types -> False, never raise.
    try:
        if op == "<":
            return bool(left < right)
        if op == "<=":
            return bool(left <= right)
        if op == ">":
            return bool(left > right)
        if op == ">=":
            return bool(left >= right)
    except TypeError:
        return False
    raise ExprError(f"unknown comparison operator {op!r}")  # pragma: no cover - unreachable


def _apply_filter(name: str, value: Any, args: tuple[Lit, ...]) -> Any:
    if name == "default":
        return args[0].value if value is None else value
    if name == "lower":
        return value.lower() if isinstance(value, str) else value
    if name == "upper":
        return value.upper() if isinstance(value, str) else value
    if name == "trim":
        return value.strip() if isinstance(value, str) else value
    if name == "length":
        try:
            return len(value)
        except TypeError:
            return 0
    if name == "int":
        try:
            return int(value)
        except (TypeError, ValueError):
            try:
                return int(float(value))
            except (TypeError, ValueError):
                return 0
    if name == "string":
        return "" if value is None else str(value)
    if name == "startswith":
        return isinstance(value, str) and value.startswith(args[0].value)
    if name == "endswith":
        return isinstance(value, str) and value.endswith(args[0].value)
    if name == "contains":
        return _contains(value, args[0].value)
    if name == "matches":
        if not isinstance(value, str):
            return False
        pattern = re.compile(args[0].value)  # already validated + compilable at parse time
        return bool(pattern.search(value))
    raise ExprError(f"unknown filter {name!r}")  # pragma: no cover - rejected at parse time


def _eval(node: Node, ctx: Any) -> Any:
    if isinstance(node, Lit):
        return node.value
    if isinstance(node, ListLit):
        return [_eval(item, ctx) for item in node.items]
    if isinstance(node, Ref):
        return _walk_ref(node, ctx)
    if isinstance(node, Value):
        value = _eval(node.base, ctx)
        for f in node.filters:
            value = _apply_filter(f.name, value, f.args)
        return value
    if isinstance(node, Compare):
        return _compare(node.op, _eval(node.left, ctx), _eval(node.right, ctx))
    if isinstance(node, Not):
        return not _truthy(_eval(node.operand, ctx))
    if isinstance(node, BoolOp):
        results = [_truthy(_eval(v, ctx)) for v in node.values]
        return any(results) if node.op == "or" else all(results)
    raise ExprError(f"unknown AST node {type(node).__name__}")  # pragma: no cover


def evaluate(expr_or_ast: str | Node, ctx: dict[str, Any]) -> bool:
    """Evaluate a restricted-grammar expression (string or pre-parsed
    `Node`) against ``ctx`` (``{"trigger": ..., "nodes": ..., "run": ...}``).
    Raises `ExprError` only for a string that fails to parse; a valid AST
    never raises during evaluation — see the module docstring's semantics
    section."""
    ast = parse(expr_or_ast) if isinstance(expr_or_ast, str) else expr_or_ast
    return _truthy(_eval(ast, ctx))


def _collect_refs(node: Node, out: list[Ref]) -> None:
    if isinstance(node, Ref):
        out.append(node)
    elif isinstance(node, ListLit):
        for item in node.items:
            _collect_refs(item, out)
    elif isinstance(node, Value):
        _collect_refs(node.base, out)
    elif isinstance(node, Compare):
        _collect_refs(node.left, out)
        _collect_refs(node.right, out)
    elif isinstance(node, Not):
        _collect_refs(node.operand, out)
    elif isinstance(node, BoolOp):
        for v in node.values:
            _collect_refs(v, out)


def referenced_paths(ast: Node) -> list[str]:
    """Every `$root.path...` reference the AST touches, as dotted
    strings (e.g. ``"$trigger.pull_request.number"``, ``"$nodes.a.status"``
    — an `[n]`/`['key']` index segment is joined the same way, stringified).
    Sorted and de-duplicated; for validation/builder use (e.g. checking a
    `$nodes.<id>` ref names a real node — see `schema.py`)."""
    refs: list[Ref] = []
    _collect_refs(ast, refs)
    paths = {
        "$" + ".".join([r.root, *(str(seg) for seg in r.path)]) for r in refs
    }
    return sorted(paths)
