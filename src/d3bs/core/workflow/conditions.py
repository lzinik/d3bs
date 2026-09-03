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

M1 hardening: conditions are untrusted-ish expressions over run data (a
``$trigger`` payload is caller-controlled) evaluated SYNCHRONOUSLY inside
the drive loop, so three separate gaps mattered:

- ``SandboxedEnvironment`` is mutable — ``$trigger.update({...})`` passed
  jinja2's own sandbox checks and silently mutated live run state for the
  rest of the drive. Fixed by switching to
  :class:`~jinja2.sandbox.ImmutableSandboxedEnvironment`.
- Ordinary arithmetic on attacker-influenced operands can allocate or
  compute without bound: ``'a' * 10**10`` (~10 GB), ``2 ** 2000000000``
  (minutes of CPU). jinja2's sandbox does not intercept binops by
  default — :class:`_HardenedEnvironment` below does, refusing the
  operation BEFORE it runs (never allocating/computing the huge result in
  the first place — a timeout after the fact would still have paid for
  the allocation).
- ``range()``/globals: jinja2's own ``range()`` guard (``MAX_RANGE`` =
  100_000) is looser than we want, and ``namespace()`` in particular hands
  back a fresh *mutable* object that ``ImmutableSandboxedEnvironment``
  does not itself protect (it only wraps the built-in mutable types with
  its own checks, not user-facing helpers) — irrelevant to a boolean
  expression either way, so it and the other template-generation globals
  are removed outright.

The caller (``engine._fire_edges``) additionally runs evaluation in a
worker thread under a wall-clock ``asyncio.wait_for`` timeout — a backstop
for whatever the checks below don't anticipate, not the primary defense
(cancelling the awaiting task does not stop a wedged OS thread).
"""

from __future__ import annotations

import re
from collections import OrderedDict
from typing import Any

from jinja2 import StrictUndefined, TemplateError
from jinja2.sandbox import ImmutableSandboxedEnvironment

_SUGAR_RE = re.compile(r"\$(trigger|nodes|run)\b")

_CACHE_MAX = 256

# ----------------------------------------------------------------------
#  Binop guards (M1) — checked BEFORE the operation runs, never after.
# ----------------------------------------------------------------------
_MAX_SEQ_LEN = 64 * 1024  # `*`/`+` result cap, in chars (str) or items (list)
_MAX_POW_EXPONENT = 64
_MAX_POW_MAGNITUDE_BITS = 256  # i.e. refuse a `**` result bigger than 2**256
_MAX_RANGE_ITEMS = 10_000

_SEQ_TYPES = (str, bytes, list, tuple)


class ConditionError(Exception):
    """An edge condition failed to compile or evaluate."""


def _check_mul(left: Any, right: Any) -> None:
    """`seq * n` / `n * seq`: refuse before allocating an oversized result."""
    for seq, factor in ((left, right), (right, left)):
        if (
            isinstance(seq, _SEQ_TYPES)
            and isinstance(factor, int)
            and not isinstance(factor, bool)
        ):
            length = len(seq) * abs(factor)
            if length > _MAX_SEQ_LEN:
                raise OverflowError(
                    f"`*` would produce a sequence of {length} items/chars "
                    f"(> {_MAX_SEQ_LEN} cap)"
                )


def _check_pow(left: Any, right: Any) -> None:
    """`base ** exponent`: refuse a huge exponent or a huge result, without
    ever computing either — `bit_length()`/comparisons here are O(digits),
    not O(value)."""
    if isinstance(right, bool) or not isinstance(right, (int, float)):
        return
    if abs(right) > _MAX_POW_EXPONENT:
        raise OverflowError(
            f"`**` exponent {right!r} exceeds the cap of {_MAX_POW_EXPONENT}"
        )
    if (
        isinstance(left, int)
        and not isinstance(left, bool)
        and isinstance(right, int)
        and right > 1
    ):
        base_bits = max(abs(left).bit_length(), 1)
        if base_bits * right > _MAX_POW_MAGNITUDE_BITS:
            raise OverflowError(
                f"`**` result of {left!r} ** {right!r} would exceed "
                f"2**{_MAX_POW_MAGNITUDE_BITS}"
            )


def _check_add(left: Any, right: Any) -> None:
    """`seq + seq`: refuse before allocating an oversized result. Numeric
    `+` is untouched — it is not a memory amplifier the way sequence
    concatenation is."""
    if isinstance(left, _SEQ_TYPES) and isinstance(right, _SEQ_TYPES):
        length = len(left) + len(right)
        if length > _MAX_SEQ_LEN:
            raise OverflowError(
                f"`+` would produce a sequence of {length} items/chars "
                f"(> {_MAX_SEQ_LEN} cap)"
            )


def _safe_range(*args: int) -> range:
    rng = range(*args)
    if len(rng) > _MAX_RANGE_ITEMS:
        raise OverflowError(
            f"range() of {len(rng)} items exceeds the cap of {_MAX_RANGE_ITEMS}"
        )
    return rng


class _HardenedEnvironment(ImmutableSandboxedEnvironment):
    """The condition sandbox: immutable + intercepted arithmetic + a
    tighter `range()` + no template-generation globals a boolean
    expression has no legitimate use for."""

    intercepted_binops = frozenset({"*", "**", "+"})

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.globals["range"] = _safe_range
        # `namespace()` hands back a fresh mutable object; `lipsum`/
        # `cycler`/`joiner` are template-generation helpers with no
        # bearing on a boolean expression. `dict` (the type) stays —
        # constructing a literal dict is harmless and legitimate.
        for name in ("lipsum", "cycler", "joiner", "namespace"):
            self.globals.pop(name, None)

    def call_binop(self, context: Any, operator: str, left: Any, right: Any) -> Any:
        if operator == "*":
            _check_mul(left, right)
        elif operator == "**":
            _check_pow(left, right)
        elif operator == "+":
            _check_add(left, right)
        return super().call_binop(context, operator, left, right)


_env = _HardenedEnvironment(undefined=StrictUndefined, autoescape=False)

# expr string -> compiled expression callable. OrderedDict as LRU.
_cache: OrderedDict[str, Any] = OrderedDict()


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

    Synchronous and potentially slow/CPU-bound by design (the binop guards
    above bound it, but do not make it instantaneous) — callers that need
    a wall-clock backstop (the engine) run this in a worker thread with a
    timeout rather than awaiting it directly.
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
