"""Native evaluation of workflow edge conditions.

Legacy `skip_if` (core/pipeline.py) renders the expression to a *string*
and coerces truthiness — so a Python ``None`` renders ``"None"`` which is
truthy. This module fixes that class of bug by construction: expressions
are compiled with :meth:`jinja2.Environment.compile_expression`, which
returns the **native** Python value; the edge fires iff ``bool(value)``.

Sugar: the roadmap writes conditions as ``$nodes.check.status == 'failed'``.
``$`` is not a valid Jinja identifier character, so ``$trigger`` /
``$nodes`` / ``$run`` are normalized to the bare names before compilation.
Bare names (skip_if style) work unchanged.

The compile cache is a bounded LRU (the legacy `_skip_if_cache` is
unbounded — do not copy that).
"""

from __future__ import annotations

import re
from collections import OrderedDict
from typing import Any

from jinja2 import StrictUndefined, TemplateError
from jinja2.sandbox import SandboxedEnvironment

_SUGAR_RE = re.compile(r"\$(trigger|nodes|run)\b")

_CACHE_MAX = 256

_env = SandboxedEnvironment(undefined=StrictUndefined, autoescape=False)

# expr string -> compiled expression callable. OrderedDict as LRU.
_cache: OrderedDict[str, Any] = OrderedDict()


class ConditionError(Exception):
    """An edge condition failed to compile or evaluate."""


def normalize(expr: str) -> str:
    """Strip the `$` sugar from the three context roots."""
    return _SUGAR_RE.sub(r"\1", expr)


def compile_condition(expr: str) -> Any:
    """Compile (with caching) an edge condition to a native-value callable.

    Raises ConditionError on template syntax errors.
    """
    cached = _cache.get(expr)
    if cached is not None:
        _cache.move_to_end(expr)
        return cached
    try:
        compiled = _env.compile_expression(normalize(expr), undefined_to_none=False)
    except TemplateError as e:
        raise ConditionError(f"condition {expr!r} failed to compile: {e}") from e
    _cache[expr] = compiled
    if len(_cache) > _CACHE_MAX:
        _cache.popitem(last=False)
    return compiled


def evaluate_condition(
    expr: str,
    *,
    trigger: dict[str, Any],
    nodes: dict[str, Any],
    run: dict[str, Any],
) -> bool:
    """Evaluate an edge condition against the run context. Native truthiness.

    ``nodes`` must be total over every node id in the doc (the engine
    pre-populates ``{"status": "pending", "outputs": {}, "error": None}``)
    so conditions over not-yet-run nodes are well-defined, while a typo'd
    node id still raises via StrictUndefined.
    """
    compiled = compile_condition(expr)
    try:
        # bool() stays inside the try: sandbox/undefined violations surface
        # lazily as raising Undefined objects whose raise fires on coercion.
        return bool(compiled(trigger=trigger, nodes=nodes, run=run))
    except TemplateError as e:
        raise ConditionError(f"condition {expr!r} failed to evaluate: {e}") from e
    except Exception as e:  # sandbox violations, attribute errors on odd values
        raise ConditionError(f"condition {expr!r} raised: {e}") from e


def cache_info() -> tuple[int, int]:
    """(current size, max size) — exposed for the bounded-cache test."""
    return len(_cache), _CACHE_MAX
