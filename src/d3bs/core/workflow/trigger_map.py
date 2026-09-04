"""``$payload``/``$trigger.payload`` dot-path resolution for webhook
trigger mappings.

Deliberately minimal — a dot-path walker, not an expression language:
``$trigger.payload.pull_request.number``, ``$payload.commits.0.id``.
Literals pass through unchanged. Paths are parse-validated at document
load so a bad mapping fails at save time, not at delivery time.

PR 3.3 / decision #4 (sigil collapse): ``$trigger.payload.<path>`` is the
canonical spelling — it folds `trigger.map`'s dialect into the SAME
reference family edge conditions and node params use, so a document
never has to context-switch between "$payload" (map only) and
"$trigger" (everywhere else). ``$payload.<path>`` keeps resolving
(``schema.py`` warns at load time when it's used) for one release.
``resolve_map`` also always attaches the untouched delivery payload
under the ``"payload"`` key of the run's trigger inputs (unless the
document's own mapping already defines one explicitly) — that's what
makes ``$trigger.payload.<anything>`` resolvable from edge conditions
and node ``with:``/``inputs:`` too, not just from `trigger.map` values,
with no change needed to `refs.py`/`expr.py` (both already walk
`$trigger.<anything>` generically).
"""

from __future__ import annotations

import re
from typing import Any

#: canonical form
_TRIGGER_PAYLOAD_REF = re.compile(r"^\$trigger\.payload(?:\.[A-Za-z0-9_-]+)+$")
#: deprecated form — kept working for one release (schema.py warns)
_LEGACY_PAYLOAD_REF = re.compile(r"^\$payload(?:\.[A-Za-z0-9_-]+)+$")


class TriggerMapError(ValueError):
    pass


def is_payload_ref(value: Any) -> bool:
    """True for EITHER spelling — ``$trigger.payload.<path>`` (canonical)
    or the deprecated ``$payload.<path>``."""
    return isinstance(value, str) and (
        value.startswith("$trigger.payload") or value.startswith("$payload")
    )


def is_legacy_payload_ref(value: Any) -> bool:
    """True only for the deprecated ``$payload.<path>`` spelling — used by
    `schema.py` to emit the load-time deprecation warning."""
    return isinstance(value, str) and value.startswith("$payload")


def validate_payload_ref(value: str) -> None:
    if not (_TRIGGER_PAYLOAD_REF.match(value) or _LEGACY_PAYLOAD_REF.match(value)):
        raise TriggerMapError(
            f"invalid payload reference {value!r} — expected "
            "$trigger.payload.<dot.path> (segments: letters, digits, _, -); "
            "$payload.<dot.path> is also accepted but deprecated"
        )


def resolve_ref(ref: str, payload: dict[str, Any]) -> Any:
    """Walk one ``$trigger.payload.a.b.0.c`` (or legacy ``$payload.a.b.0.c``)
    path; raise TriggerMapError on a missing segment (the dispatcher
    turns that into a nack)."""
    node: Any = payload
    if ref.startswith("$trigger.payload"):
        parts = ref.split(".")[2:]  # drop "$trigger", "payload"
        walked = "$trigger.payload"
    else:
        parts = ref.split(".")[1:]  # drop "$payload"
        walked = "$payload"
    for part in parts:
        if isinstance(node, list):
            try:
                node = node[int(part)]
            except (ValueError, IndexError) as exc:
                raise TriggerMapError(
                    f"payload path {walked}.{part} not found (list of "
                    f"{len(node)})"
                ) from exc
        elif isinstance(node, dict):
            if part not in node:
                raise TriggerMapError(f"payload path {walked}.{part} not found")
            node = node[part]
        else:
            raise TriggerMapError(
                f"payload path {walked} is a leaf; cannot descend into {part!r}"
            )
        walked = f"{walked}.{part}"
    return node


def resolve_map(mapping: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """Mapping values are literals or $trigger.payload/$payload refs;
    returns run inputs.

    PR 3.3: always attaches the raw ``payload`` under the ``"payload"``
    key too (``dict.setdefault`` — an explicit ``map: {payload: ...}``
    entry, if a document ever declares one, wins), so
    ``$trigger.payload.<anything>`` resolves from edge conditions and
    node params for a webhook-triggered run, not just from values
    explicitly listed in `trigger.map`.
    """
    out: dict[str, Any] = {}
    for name, value in mapping.items():
        out[name] = resolve_ref(value, payload) if is_payload_ref(value) else value
    out.setdefault("payload", payload)
    return out
