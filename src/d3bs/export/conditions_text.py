"""Edge conditions rendered for humans-and-models.

The verbatim expression is the contract; the appended hint is garnish —
a best-effort English gloss for the common shapes, falling back to a
pointer at ``checkpoint_read``. Deliberately not a full expression
compiler: exported control flow is *instructed*, and the operating model
evaluates the quoted expression against the checkpoint state.
"""

from __future__ import annotations

import re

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


def describe_condition(expr: str) -> str:
    """`` `<expr>` — <hint>``. Always quotes the expression verbatim."""
    normalized = normalize(expr).strip()
    hint = _FALLBACK
    for pattern, template in _PATTERNS:
        m = pattern.match(normalized)
        if m:
            hint = template.format(*m.groups())
            break
    return f"`{expr}` — {hint}"
