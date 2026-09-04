"""Property tests for `core/workflow/trigger_map.py` (PR 2.7).

Invariants under test:
  - a `$payload.<path>` reference walks the SAME way a plain reference
    walker would (dict-key / list-index descent), for any generated JSON
    payload and any valid path into it
  - a missing path segment (dict key absent, list index out of range, or
    descending into a leaf) raises `TriggerMapError` — never a silent
    `None` or a raw `KeyError`/`IndexError`
  - a value that is not a `$payload...` string is a literal and passes
    through `resolve_map` untouched
"""

from __future__ import annotations

from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from d3bs.core.workflow.trigger_map import (
    TriggerMapError,
    is_payload_ref,
    resolve_map,
    resolve_ref,
    validate_payload_ref,
)

_key = st.text(
    alphabet=st.characters(whitelist_categories=("Ll", "Nd")), min_size=1, max_size=8
).filter(lambda s: s.isascii())

_leaf = st.one_of(
    st.text(max_size=10),
    st.integers(min_value=-1000, max_value=1000),
    st.booleans(),
    st.none(),
)


def _walk(node: Any, parts: list[str]) -> Any:
    """A reference walker independent of trigger_map's own implementation
    — the oracle the property compares against."""
    cur = node
    for part in parts:
        if isinstance(cur, list):
            cur = cur[int(part)]
        elif isinstance(cur, dict):
            cur = cur[part]
        else:
            raise ValueError("cannot descend further")
    return cur


@st.composite
def _payload_and_path(draw: st.DrawFn) -> tuple[dict[str, Any], list[str], Any]:
    depth = draw(st.integers(min_value=1, max_value=3))
    parts: list[str] = []
    leaf = draw(_leaf)
    node: Any = leaf
    for _ in range(depth):
        if draw(st.booleans()):
            # dict level
            key = draw(_key)
            node = {key: node}
            parts.append(key)
        else:
            # list level: wrap at a random index, pad the rest with a filler
            idx = draw(st.integers(min_value=0, max_value=3))
            filler_count = idx
            lst = [None] * filler_count + [node]
            node = lst
            parts.append(str(idx))
    parts.reverse()
    payload = {"root": node}
    parts = ["root", *parts]
    return payload, parts, leaf


@given(data=_payload_and_path())
def test_resolve_ref_matches_reference_walker(data: tuple[dict[str, Any], list[str], Any]) -> None:
    payload, parts, leaf = data
    ref = "$payload." + ".".join(parts)
    validate_payload_ref(ref)  # must be considered well-formed
    assert resolve_ref(ref, payload) == leaf
    assert resolve_ref(ref, payload) == _walk(payload, parts)


@given(data=_payload_and_path())
def test_resolve_map_equals_walker_for_scalar_leaves(
    data: tuple[dict[str, Any], list[str], Any]
) -> None:
    payload, parts, leaf = data
    mapping = {"out": "$payload." + ".".join(parts)}
    out = resolve_map(mapping, payload)
    # PR 3.3: resolve_map always attaches the raw payload too, under
    # "payload" — that's what makes $trigger.payload.* resolve from
    # conditions/params for a webhook-triggered run.
    assert out == {"out": leaf, "payload": payload}


@given(data=_payload_and_path(), extra=_key)
def test_missing_segment_raises_trigger_map_error(
    data: tuple[dict[str, Any], list[str], Any], extra: str
) -> None:
    payload, parts, leaf = data
    # Descending one segment PAST the leaf always fails: either the leaf
    # is a scalar (cannot descend into it at all) or, on the rare chance
    # the leaf itself is a dict/list (not generated here, so always a
    # scalar) this still exercises "path not found".
    bad_ref = "$payload." + ".".join(parts) + f".{extra}"
    try:
        resolve_ref(bad_ref, payload)
    except TriggerMapError:
        pass
    else:
        raise AssertionError(f"expected TriggerMapError for {bad_ref!r} over leaf {leaf!r}")


@given(idx=st.integers(min_value=10, max_value=20))
def test_list_index_out_of_range_raises(idx: int) -> None:
    payload = {"commits": [{"id": "a"}, {"id": "b"}]}
    try:
        resolve_ref(f"$payload.commits.{idx}", payload)
    except TriggerMapError:
        pass
    else:
        raise AssertionError("expected TriggerMapError for an out-of-range list index")


@given(key=_key)
def test_missing_dict_key_raises(key: str) -> None:
    payload: dict[str, Any] = {"a": 1}
    ref = f"$payload.{key}"
    if key == "a":
        assert resolve_ref(ref, payload) == 1
        return
    try:
        resolve_ref(ref, payload)
    except TriggerMapError:
        pass
    else:
        raise AssertionError(f"expected TriggerMapError for missing key {key!r}")


# ---------------------------------------------------------------------------
#  Literal passthrough: anything not starting with "$payload" is untouched.
# ---------------------------------------------------------------------------


@given(
    value=st.one_of(
        st.text(max_size=15).filter(lambda s: not s.startswith("$payload")),
        st.integers(), st.booleans(), st.none(),
    )
)
def test_non_payload_values_are_literals(value: Any) -> None:
    assert is_payload_ref(value) is False
    out = resolve_map({"k": value}, {"anything": "here"})
    assert out == {"k": value, "payload": {"anything": "here"}}


@given(bad=st.sampled_from(["$payload", "$payload.", "$payload..a", "payload.a", "$Payload.a"]))
def test_malformed_payload_refs_rejected_by_validate(bad: str) -> None:
    try:
        validate_payload_ref(bad)
    except TriggerMapError:
        pass
    else:
        raise AssertionError(f"expected TriggerMapError for malformed ref {bad!r}")
