"""Edge conditions rendered for humans-and-models.

The verbatim expression is the contract; the appended hint is garnish —
a best-effort English gloss for the common shapes, falling back to a
pointer at ``checkpoint_read``. Deliberately not a full expression
compiler: exported control flow is *instructed*, and the operating model
evaluates the quoted expression against the checkpoint state.

PR 3.3 / decision #4: the CANNED shapes below (``_PATTERNS``) still match
first, unchanged — they operate on the normalized (``$``-stripped) TEXT,
so they fire identically whether the expression is restricted-grammar or
Jinja. What changes is what happens when NONE of them match: an
expression that parses under the restricted grammar (``core.workflow.expr``)
now gets an exact, per-operator/per-filter prose rendering built FROM
THE AST instead of the old generic ``checkpoint_read`` pointer — that
pointer is now reserved for genuinely Jinja-only expressions (the ones
this module still cannot describe more precisely than "go evaluate it").
"""

from __future__ import annotations

import re

from ..core.workflow import expr as _expr
from ..core.workflow.conditions import normalize

_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (
        re.compile(r"^nodes\.(\w+)\.status\s*!=\s*'ok'$"),
        "i.e. node `{0}` did not succeed",
    ),
    (
        re.compile(r"^nodes\.(\w+)\.status\s*==\s*'pending'$"),
        "i.e. node `{0}` has not run yet",
    ),
    (
        re.compile(r"^nodes\.(\w+)\.status\s*==\s*'(\w+)'$"),
        "i.e. node `{0}` ended with status {1}",
    ),
    (
        re.compile(r"^nodes\.(\w+)\.outputs\.(\w+)\b.*"),
        "i.e. check node `{0}`'s recorded output `{1}`",
    ),
    (
        re.compile(r"^trigger\.(\w+)$"),
        "i.e. the run input `{0}` is truthy",
    ),
]

_FALLBACK = (
    "evaluate this against the state from `checkpoint_read` "
    "(`nodes.*` = the recorded nodes map; `trigger.*` = the run inputs)"
)

# ----------------------------------------------------------------------
#  PR 3.3: exact prose per operator/filter, built from the restricted
#  grammar's AST — the fallback for anything `_PATTERNS` above doesn't
#  already have a canned phrase for.
# ----------------------------------------------------------------------

_OP_WORDS = {
    "==": "is", "!=": "is not", "<": "is less than", "<=": "is at most",
    ">": "is greater than", ">=": "is at least",
    "in": "is one of", "not in": "is none of",
}

_FILTER_GLOSS = {
    "lower": "lowercased", "upper": "uppercased", "trim": "trimmed",
    "length": "its length", "int": "as an integer", "string": "as text",
}

_FILTER_PREDICATE_VERB = {
    "startswith": "starts with", "endswith": "ends with",
    "contains": "contains", "matches": "matches the pattern",
}


def _lit_prose(node: _expr.Lit) -> str:
    value = node.value
    if value is None:
        return "unset"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return f"'{value}'"
    return str(value)


def _ref_prose(node: _expr.Ref) -> str:
    verbatim = "$" + ".".join([node.root, *(str(seg) for seg in node.path)])
    if node.root == "nodes" and node.path:
        node_id, rest = node.path[0], node.path[1:]
        if rest == ("status",):
            return f"node `{node_id}`'s status"
        if rest == ("error",):
            return f"node `{node_id}`'s error"
        if len(rest) >= 2 and rest[0] == "outputs":
            key = ".".join(str(seg) for seg in rest[1:])
            return f"node `{node_id}`'s output `{key}`"
        return verbatim
    if node.root == "trigger" and node.path:
        if node.path[0] == "payload":
            if len(node.path) > 1:
                path = ".".join(str(seg) for seg in node.path[1:])
                return f"the webhook payload's `{path}`"
            return "the webhook payload"
        path = ".".join(str(seg) for seg in node.path)
        return f"the run input `{path}`"
    if node.root == "run" and node.path:
        path = ".".join(str(seg) for seg in node.path)
        return f"the run's `{path}`"
    return verbatim


def _node_prose(node: _expr.Node) -> str:
    if isinstance(node, _expr.Lit):
        return _lit_prose(node)
    if isinstance(node, _expr.Ref):
        return _ref_prose(node)
    if isinstance(node, _expr.ListLit):
        return "[" + ", ".join(_node_prose(item) for item in node.items) + "]"
    if isinstance(node, _expr.Value):
        prose = _node_prose(node.base)
        for f in node.filters:
            if f.name == "default":
                prose = f"{prose} (defaulting to {_lit_prose(f.args[0])} if unset)"
            elif f.name in _FILTER_GLOSS:
                prose = f"{prose}, {_FILTER_GLOSS[f.name]}"
            elif f.name in _FILTER_PREDICATE_VERB:
                prose = f"{prose} {_FILTER_PREDICATE_VERB[f.name]} {_lit_prose(f.args[0])}"
        return prose
    if isinstance(node, _expr.Compare):
        return f"{_node_prose(node.left)} {_OP_WORDS[node.op]} {_node_prose(node.right)}"
    if isinstance(node, _expr.Not):
        return f"not ({_node_prose(node.operand)})"
    if isinstance(node, _expr.BoolOp):
        joiner = " and " if node.op == "and" else " or "
        return joiner.join(_node_prose(v) for v in node.values)
    return "?"  # pragma: no cover - exhaustive over expr.Node's subclasses


def describe_condition(expr: str) -> str:
    """`` `<expr>` — <hint>``. Always quotes the expression verbatim."""
    normalized = normalize(expr).strip()
    hint: str | None = None
    for pattern, template in _PATTERNS:
        m = pattern.match(normalized)
        if m:
            hint = template.format(*m.groups())
            break
    if hint is None:
        try:
            ast = _expr.parse(expr)
        except _expr.ExprError:
            hint = _FALLBACK
        else:
            hint = "i.e. " + _node_prose(ast)
    return f"`{expr}` — {hint}"
