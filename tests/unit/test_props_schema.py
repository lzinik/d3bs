"""Property tests for `core/workflow/schema.py` (PR 2.7).

Invariants under test:
  - a random VALID document round-trips through `load_workflow_doc` ->
    dump -> `load_workflow_doc` unchanged
  - an unknown key injected into any `extra="forbid"` model (NodeSpec,
    EdgeSpec, TriggerSpec, LimitsSpec, WorkflowDoc) yields an ANCHORED
    error naming the right node/edge
  - every Phase-1 numeric ceiling accepts the cap and rejects cap+1
"""

from __future__ import annotations

import copy
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from d3bs.core.workflow.schema import (
    AGENT_TIMEOUT_SECONDS_CAP,
    BACKOFF_SECONDS_CAP,
    CONDITION_MAX_LEN,
    MAX_DURATION_CAP_DAYS,
    MAX_FIRES_CAP,
    MAX_LLM_CALLS_CAP,
    MAX_NODE_EXECUTIONS_CAP,
    NODE_TIMEOUT_SECONDS_CAP,
    RETRY_MAX_CAP,
    TIMER_DURATION_CAP_DAYS,
    WorkflowValidationError,
    load_workflow_doc,
)

# ---------------------------------------------------------------------------
#  Random-but-valid document generation for the round-trip property.
# ---------------------------------------------------------------------------

_ID_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789_"


def _id_strategy(prefix: str) -> st.SearchStrategy[str]:
    return st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789_", min_size=1, max_size=8).map(
        lambda s: f"{prefix}{s}"
    )


_safe_text = st.text(
    alphabet=st.characters(blacklist_characters="$", max_codepoint=0x2603), max_size=30
)


@st.composite
def _node(draw: st.DrawFn, node_id: str, kind: str) -> dict[str, Any]:
    node: dict[str, Any] = {"id": node_id}
    if kind == "action":
        node["type"] = "action"
        node["action"] = "sidefx.write"
        if draw(st.booleans()):
            node["retry"] = {
                "max": draw(st.integers(min_value=0, max_value=RETRY_MAX_CAP)),
                "backoff_seconds": draw(st.floats(min_value=0, max_value=10, allow_nan=False)),
            }
        if draw(st.booleans()):
            node["timeout_seconds"] = draw(st.floats(min_value=1, max_value=100, allow_nan=False))
    elif kind == "agent":
        node["type"] = "agent"
        if draw(st.booleans()):
            node["agent"] = "reviewer"
            if draw(st.booleans()):
                node["model"] = "some-model"
        else:
            node["runner"] = "builtin:validator"
        if draw(st.booleans()):
            node["needs_workspace"] = draw(st.booleans())
    elif kind == "timer":
        node["type"] = "timer"
        node["duration"] = f"{draw(st.integers(min_value=1, max_value=5))}s"
    else:  # human
        node["type"] = "human"
        if draw(st.booleans()):
            node["prompt"] = draw(_safe_text)
        if draw(st.booleans()):
            node["choices"] = draw(
                st.lists(
                    st.sampled_from(["approve", "reject", "escalate", "hold"]),
                    min_size=1, max_size=4, unique=True,
                )
            )
        if draw(st.booleans()):
            node["timeout"] = f"{draw(st.integers(min_value=1, max_value=5))}s"
    if draw(st.booleans()):
        node["edge_mode"] = draw(st.sampled_from(["all", "first"]))
    return node


@st.composite
def _workflow_doc_raw(draw: st.DrawFn) -> dict[str, Any]:
    n = draw(st.integers(min_value=1, max_value=4))
    kinds = draw(
        st.lists(
            st.sampled_from(["action", "agent", "timer", "human"]), min_size=n, max_size=n
        )
    )
    ids = [f"n{i}" for i in range(n)]
    nodes = [draw(_node(ids[i], kinds[i])) for i in range(n)]
    edges = [{"from": ids[i], "to": ids[i + 1]} for i in range(n - 1)]
    edges.append({"from": ids[-1], "to": "done"})
    max_dur_days = draw(st.integers(min_value=1, max_value=MAX_DURATION_CAP_DAYS))
    return {
        "workflow": draw(_id_strategy("wf_")),
        "description": draw(_safe_text),
        "nodes": nodes,
        "edges": edges,
        "limits": {
            "max_node_executions": draw(st.integers(min_value=1, max_value=1000)),
            "max_duration": f"{max_dur_days}d",
            "max_llm_calls": draw(st.integers(min_value=0, max_value=100)),
        },
    }


@given(raw=_workflow_doc_raw())
def test_valid_doc_round_trips_unchanged(raw: dict[str, Any]) -> None:
    doc = load_workflow_doc(raw)
    dumped = doc.model_dump(mode="json", by_alias=True)
    doc2 = load_workflow_doc(dumped)
    redumped = doc2.model_dump(mode="json", by_alias=True)
    assert dumped == redumped


# ---------------------------------------------------------------------------
#  Unknown key at each extra="forbid" model -> anchored structured error.
# ---------------------------------------------------------------------------


def _base_doc() -> dict[str, Any]:
    return {
        "workflow": "wf",
        "nodes": [{"id": "a", "type": "action", "action": "sidefx.write"}],
        "edges": [{"from": "a", "to": "done"}],
        "limits": {"max_node_executions": 5, "max_duration": "1h", "max_llm_calls": 0},
    }


@given(site=st.sampled_from(["node", "edge", "trigger", "limits", "doc"]))
def test_unknown_key_yields_anchored_error(site: str) -> None:
    raw = copy.deepcopy(_base_doc())
    if site == "node":
        raw["nodes"][0]["bogus_field"] = 1
    elif site == "edge":
        raw["edges"][0]["bogus_field"] = 1
    elif site == "trigger":
        raw["trigger"] = {"bogus_field": 1}
    elif site == "limits":
        raw["limits"]["bogus_field"] = 1
    else:  # doc
        raw["bogus_top_level_field"] = 1

    try:
        load_workflow_doc(raw)
    except WorkflowValidationError as e:
        assert e.structured, f"expected anchored structured errors for site={site}"
        if site == "node":
            assert any(v.get("node_id") == "a" for v in e.structured), e.structured
        elif site == "edge":
            assert any(v.get("edge_index") == 0 for v in e.structured), e.structured
    else:
        raise AssertionError(f"expected WorkflowValidationError for site={site}")


# ---------------------------------------------------------------------------
#  Numeric ceilings: accept cap, reject cap+1.
# ---------------------------------------------------------------------------


def _duration_str(days: int) -> str:
    return f"{days}d"


def _at(raw: dict[str, Any], accept: bool) -> None:
    """Load `raw`; must succeed iff `accept`."""
    if accept:
        load_workflow_doc(raw)  # must not raise
    else:
        try:
            load_workflow_doc(raw)
        except WorkflowValidationError:
            pass
        else:
            raise AssertionError(f"expected rejection: {raw}")


@given(accept=st.booleans())
def test_max_duration_cap(accept: bool) -> None:
    days = MAX_DURATION_CAP_DAYS if accept else MAX_DURATION_CAP_DAYS + 1
    raw = _base_doc()
    raw["limits"]["max_duration"] = _duration_str(days)
    _at(raw, accept)


@given(accept=st.booleans())
def test_timer_duration_cap(accept: bool) -> None:
    days = TIMER_DURATION_CAP_DAYS if accept else TIMER_DURATION_CAP_DAYS + 1
    raw = _base_doc()
    raw["nodes"] = [{"id": "t", "type": "timer", "duration": _duration_str(days)}]
    raw["edges"] = [{"from": "t", "to": "done"}]
    _at(raw, accept)


@given(accept=st.booleans())
def test_retry_max_cap(accept: bool) -> None:
    value = RETRY_MAX_CAP if accept else RETRY_MAX_CAP + 1
    raw = _base_doc()
    raw["nodes"][0]["retry"] = {"max": value}
    _at(raw, accept)


@given(accept=st.booleans())
def test_backoff_seconds_cap(accept: bool) -> None:
    value = BACKOFF_SECONDS_CAP if accept else BACKOFF_SECONDS_CAP + 1
    raw = _base_doc()
    raw["nodes"][0]["retry"] = {"max": 1, "backoff_seconds": value}
    _at(raw, accept)


@given(accept=st.booleans())
def test_node_timeout_seconds_cap(accept: bool) -> None:
    value = NODE_TIMEOUT_SECONDS_CAP if accept else NODE_TIMEOUT_SECONDS_CAP + 1
    raw = _base_doc()
    raw["nodes"][0]["timeout_seconds"] = value
    _at(raw, accept)


@given(accept=st.booleans())
def test_agent_timeout_seconds_cap(accept: bool) -> None:
    value = AGENT_TIMEOUT_SECONDS_CAP if accept else AGENT_TIMEOUT_SECONDS_CAP + 1
    raw = _base_doc()
    raw["nodes"] = [{"id": "a", "type": "agent", "runner": "builtin:validator", "timeout_seconds": value}]
    raw["edges"] = [{"from": "a", "to": "done"}]
    _at(raw, accept)


@given(accept=st.booleans())
def test_max_node_executions_cap(accept: bool) -> None:
    value = MAX_NODE_EXECUTIONS_CAP if accept else MAX_NODE_EXECUTIONS_CAP + 1
    raw = _base_doc()
    raw["limits"]["max_node_executions"] = value
    _at(raw, accept)


@given(accept=st.booleans())
def test_max_llm_calls_cap(accept: bool) -> None:
    value = MAX_LLM_CALLS_CAP if accept else MAX_LLM_CALLS_CAP + 1
    raw = _base_doc()
    raw["limits"]["max_llm_calls"] = value
    _at(raw, accept)


@given(accept=st.booleans())
def test_max_fires_cap(accept: bool) -> None:
    value = MAX_FIRES_CAP if accept else MAX_FIRES_CAP + 1
    raw = _base_doc()
    raw["edges"][0]["max_fires"] = value
    _at(raw, accept)


@given(accept=st.booleans())
def test_condition_max_len_cap(accept: bool) -> None:
    length = CONDITION_MAX_LEN if accept else CONDITION_MAX_LEN + 1
    raw = _base_doc()
    raw["edges"][0]["if"] = "true" + " " * (length - 4)
    assert len(raw["edges"][0]["if"]) == length
    if accept:
        load_workflow_doc(raw)
    else:
        # Over the Field(max_length=...) cap: pydantic raises before the
        # condition is ever compiled, so this is a plain ValidationError
        # (still wrapped as WorkflowValidationError by load_workflow_doc).
        try:
            load_workflow_doc(raw)
        except (WorkflowValidationError, ValidationError):
            pass
        else:
            raise AssertionError("expected rejection over CONDITION_MAX_LEN")
