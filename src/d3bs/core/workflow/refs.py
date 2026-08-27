"""`$`-reference resolution for workflow documents.

Grammar:

- A string that is EXACTLY a reference resolves to the referenced value
  of any type (dicts included):

  - ``$trigger.<path>``            — the run's trigger payload (= run inputs)
  - ``$nodes.<id>.status``         — a node's latest terminal status
  - ``$nodes.<id>.outputs.<key>…`` — a node's recorded outputs
  - ``$nodes.<id>.error``          — a node's error string (or None)
  - ``$run.id | $run.workflow | $run.started_at``

- References may also be EMBEDDED inside longer strings
  (``branch: d3bs/$trigger.ticket_id``): each ``$trigger./$nodes./$run.``
  token is substituted in place. Embedded tokens must resolve to
  scalars; token path segments are word characters only, so punctuation
  (``:``, ``-``, ``/`` …) ends a token. ``$$`` escapes a literal ``$``.

- Any other string starting with ``$`` is still handed to the resolver
  so typos (``$triger.x``) fail loudly instead of passing as literals.

The dotted walk itself — including the security rule that rejects empty or
``_``-prefixed path parts (blocking ``__class__``-style escapes) — is
delegated to :func:`d3bs.core.pipeline._resolve_ref` so there is exactly one
implementation of the traversal in the codebase.

On top of the flat resolver this module adds :func:`resolve_structure`,
which recursively resolves references inside nested dicts/lists — needed
for action nodes' ``with:`` blocks.
"""

from __future__ import annotations

import re
from typing import Any

from ..pipeline import PipelineError, _resolve_ref

#: a value that IS a reference (resolves to any type, dicts included).
#: Hyphens stay legal in whole-ref segments for backward compatibility.
_WHOLE_REF_RE = re.compile(r"^\$(trigger|nodes|run)(\.[A-Za-z0-9_-]+)*$")

#: interpolation tokens inside longer strings; ``$$`` escapes a literal
#: ``$``. Segments are word-chars only so ``d3bs/$trigger.id-suffix``
#: ends the token at the hyphen.
_EMBED_RE = re.compile(r"\$\$|\$(?:trigger|nodes|run)(?:\.[A-Za-z0-9_]+)+")


class WorkflowRefError(Exception):
    """A `$` reference could not be resolved against the run context."""


def resolve_ref(ref: str, ctx: dict[str, Any]) -> Any:
    """Resolve one whole-string value; non-`$` strings pass through."""
    try:
        return _resolve_ref(ref, ctx)
    except PipelineError as e:
        raise WorkflowRefError(str(e)) from e


def resolve_value(value: str, ctx: dict[str, Any]) -> Any:
    """One string value: whole ref, embedded interpolation, or literal."""
    if _WHOLE_REF_RE.match(value):
        return resolve_ref(value, ctx)

    def _sub(m: re.Match[str]) -> str:
        token = m.group(0)
        if token == "$$":
            return "$"
        resolved = resolve_ref(token, ctx)
        if not isinstance(resolved, (str, int, float, bool)):
            raise WorkflowRefError(
                f"{token!r} resolves to {type(resolved).__name__}; only "
                "scalar values can be embedded in a longer string"
            )
        return str(resolved)

    if "$" in value:
        substituted, n = _EMBED_RE.subn(_sub, value)
        if n:
            return substituted
    # No interpolation token: literals pass through, and `$`-prefixed
    # near-misses keep failing loudly exactly as before.
    return resolve_ref(value, ctx)


def resolve_structure(value: Any, ctx: dict[str, Any]) -> Any:
    """Recursively resolve `$` refs inside nested dicts / lists / scalars.

    Dict *keys* are never treated as references — only values are.
    """
    if isinstance(value, str):
        return resolve_value(value, ctx)
    if isinstance(value, dict):
        return {k: resolve_structure(v, ctx) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve_structure(v, ctx) for v in value]
    return value
