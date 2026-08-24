"""`$`-reference resolution for workflow documents.

Grammar (a string value starting with ``$`` is a reference):

- ``$trigger.<path>``            — the run's trigger payload (= run inputs)
- ``$nodes.<id>.status``         — a node's latest terminal status
- ``$nodes.<id>.outputs.<key>…`` — a node's recorded outputs
- ``$nodes.<id>.error``          — a node's error string (or None)
- ``$run.id | $run.workflow | $run.started_at``

The dotted walk itself — including the security rule that rejects empty or
``_``-prefixed path parts (blocking ``__class__``-style escapes) — is
delegated to :func:`d3bs.core.pipeline._resolve_ref` so there is exactly one
implementation of the traversal in the codebase.

On top of the flat resolver this module adds :func:`resolve_structure`,
which recursively resolves references inside nested dicts/lists — needed
for action nodes' ``with:`` blocks.
"""

from __future__ import annotations

from typing import Any

from ..pipeline import PipelineError, _resolve_ref


class WorkflowRefError(Exception):
    """A `$` reference could not be resolved against the run context."""


def resolve_ref(ref: str, ctx: dict[str, Any]) -> Any:
    """Resolve one value; non-`$` strings pass through as literals."""
    try:
        return _resolve_ref(ref, ctx)
    except PipelineError as e:
        raise WorkflowRefError(str(e)) from e


def resolve_structure(value: Any, ctx: dict[str, Any]) -> Any:
    """Recursively resolve `$` refs inside nested dicts / lists / scalars.

    Dict *keys* are never treated as references — only values are.
    """
    if isinstance(value, str):
        return resolve_ref(value, ctx)
    if isinstance(value, dict):
        return {k: resolve_structure(v, ctx) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve_structure(v, ctx) for v in value]
    return value
