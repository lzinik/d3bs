"""``$payload`` dot-path resolution for webhook trigger mappings.

Deliberately minimal — a dot-path walker, not an expression language:
``$payload.pull_request.number``, ``$payload.commits.0.id``. Literals
pass through unchanged. Paths are parse-validated at document load so a
bad mapping fails at save time, not at delivery time.
"""

from __future__ import annotations

import re
from typing import Any

_PAYLOAD_REF = re.compile(r"^\$payload(?:\.[A-Za-z0-9_-]+)+$")


class TriggerMapError(ValueError):
    pass


def is_payload_ref(value: Any) -> bool:
    return isinstance(value, str) and value.startswith("$payload")


def validate_payload_ref(value: str) -> None:
    if not _PAYLOAD_REF.match(value):
        raise TriggerMapError(
            f"invalid payload reference {value!r} — expected "
            "$payload.<dot.path> (segments: letters, digits, _, -)"
        )


def resolve_ref(ref: str, payload: dict[str, Any]) -> Any:
    """Walk one ``$payload.a.b.0.c`` path; raise TriggerMapError on a
    missing segment (the dispatcher turns that into a nack)."""
    node: Any = payload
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
    """Mapping values are literals or $payload refs; returns run inputs."""
    out: dict[str, Any] = {}
    for name, value in mapping.items():
        out[name] = resolve_ref(value, payload) if is_payload_ref(value) else value
    return out
