"""$payload dot-path resolution."""

from __future__ import annotations

import pytest

from d3bs.core.workflow.trigger_map import (
    TriggerMapError,
    resolve_map,
    resolve_ref,
    validate_payload_ref,
)

PAYLOAD = {
    "pull_request": {"number": 42, "title": "fix"},
    "repository": {"full_name": "acme/web"},
    "commits": [{"id": "abc"}, {"id": "def"}],
}


def test_resolve_paths_and_literals() -> None:
    assert resolve_ref("$payload.pull_request.number", PAYLOAD) == 42
    assert resolve_ref("$payload.commits.1.id", PAYLOAD) == "def"
    inputs = resolve_map(
        {"pr": "$payload.pull_request.number", "actor": "bot", "n": 7}, PAYLOAD
    )
    assert inputs == {"pr": 42, "actor": "bot", "n": 7}


def test_missing_paths_raise_with_location() -> None:
    with pytest.raises(TriggerMapError, match=r"\$payload\.pull_request\.ghost not found"):
        resolve_ref("$payload.pull_request.ghost", PAYLOAD)
    with pytest.raises(TriggerMapError, match="list of 2"):
        resolve_ref("$payload.commits.9.id", PAYLOAD)
    with pytest.raises(TriggerMapError, match="is a leaf"):
        resolve_ref("$payload.pull_request.number.deep", PAYLOAD)


def test_ref_syntax_validation() -> None:
    validate_payload_ref("$payload.a.b-c.0")
    for bad in ("$payload", "$payload.", "$payload..x", "$payload.a b"):
        with pytest.raises(TriggerMapError):
            validate_payload_ref(bad)
