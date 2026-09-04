"""Structured (anchored) validation errors — B3.

Table-driven over every validator branch: schema field errors anchor to
node/edge/field; model-level graph errors are parsed from their message
by patterns colocated with the messages in schema.py."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from d3bs.api import create_app
from d3bs.core.workflow.schema import WorkflowValidationError, load_workflow_doc

from .test_api_auth import TOKEN, make_client, make_runtime_builder
from .test_api_runs import AUTH, _registry

pytestmark = pytest.mark.anyio

LIMITS = {"max_node_executions": 5, "max_duration": "1h", "max_llm_calls": 2}
BASE: dict[str, Any] = {
    "workflow": "wf",
    "limits": LIMITS,
    "nodes": [{"id": "a", "type": "action", "action": "x.y"}],
    "edges": [{"from": "a", "to": "done"}],
}


def _structured(raw: dict[str, Any]) -> list[dict[str, Any]]:
    with pytest.raises(WorkflowValidationError) as exc:
        load_workflow_doc(raw)
    assert str(exc.value).startswith("invalid workflow document:")  # flat form intact
    return exc.value.structured


# One case per validator branch: (name, doc-override, expected-anchor-subset)
CASES: list[tuple[str, dict[str, Any], dict[str, Any]]] = [
    (
        "bad_node_id",
        {"nodes": [{"id": "BAD-ID", "type": "action", "action": "x"}]},
        {"node_id": "BAD-ID", "edge_index": None},
    ),
    (
        "exactly_one_of_agent_runner",
        {"nodes": [{"id": "a", "type": "agent"}]},
        {"node_id": "a"},
    ),
    (
        "action_model_forbidden",
        {"nodes": [{"id": "a", "type": "action", "action": "x", "model": "m1"}]},
        {"node_id": "a"},
    ),
    (
        "bad_timer_duration",
        {"nodes": [{"id": "a", "type": "timer", "duration": "5x"}]},
        {"node_id": "a"},
    ),
    (
        "node_field_error_anchors_field",
        {"nodes": [{"id": "a", "type": "action", "action": "x", "retry": {"max": -1}}]},
        {"node_id": "a", "field": "retry.max"},
    ),
    (
        "extra_forbidden_field",
        # PR 5.1: `prompt` is now a REAL (human-only) NodeSpec field, so it
        # no longer exercises pydantic's own `extra="forbid"` — a genuinely
        # unknown field name is needed for that.
        {"nodes": [{"id": "a", "type": "action", "action": "x", "bogus_field": "no"}]},
        {"node_id": "a", "field": "bogus_field"},
    ),
    (
        "edge_bad_endpoint",
        {"edges": [{"from": "a", "to": "ghost"}, {"from": "a", "to": "done"}]},
        {"edge_index": 0, "node_id": None},
    ),
    (
        "edge_condition_compile",
        {"edges": [{"from": "a", "to": "done", "if": "$$$borken"}]},
        {"edge_index": 0},
    ),
    (
        "no_terminal_edge",
        {
            "nodes": [
                {"id": "a", "type": "action", "action": "x"},
                {"id": "b", "type": "action", "action": "x"},
            ],
            "edges": [{"from": "a", "to": "b"}],
        },
        {"node_id": None, "edge_index": None, "field": None},
    ),
    (
        "start_missing",
        {"start": "ghost"},
        {"field": "start"},
    ),
    (
        "limits_missing",
        {"limits": None},
        {"field": "limits"},
    ),
    (
        "limits_field",
        {"limits": {**LIMITS, "max_node_executions": 0}},
        {"field": "limits.max_node_executions"},
    ),
    (
        "trigger_webhook_needs_provider",
        {"trigger": {"type": "webhook"}},
        {"field": "trigger"},
    ),
]


@pytest.mark.parametrize("name,override,expected", CASES, ids=[c[0] for c in CASES])
def test_anchors_per_validator_branch(
    name: str, override: dict[str, Any], expected: dict[str, Any]
) -> None:
    raw = {**BASE, **{k: v for k, v in override.items() if v is not None}}
    if override.get("limits", "keep") is None:
        raw.pop("limits")
    entries = _structured(raw)
    assert entries, name
    match = next(
        (e for e in entries if all(e.get(k) == v for k, v in expected.items())),
        None,
    )
    assert match is not None, f"{name}: no entry matching {expected} in {entries}"
    assert match["msg"] and isinstance(match["loc"], list)


def test_list_shaped_messages_expand_per_id() -> None:
    entries = _structured(
        {
            **BASE,
            "nodes": [
                {"id": "a", "type": "action", "action": "x"},
                {"id": "orphan", "type": "action", "action": "x"},
                {"id": "island", "type": "action", "action": "x"},
            ],
        }
    )
    unreachable = {e["node_id"] for e in entries if "unreachable" in e["msg"]}
    assert unreachable == {"orphan", "island"}


def test_duplicate_ids_expand_per_id() -> None:
    entries = _structured(
        {
            **BASE,
            "nodes": [
                {"id": "a", "type": "action", "action": "x"},
                {"id": "a", "type": "action", "action": "y"},
            ],
        }
    )
    assert any(e["node_id"] == "a" and "duplicate" in e["msg"] for e in entries)


def test_valid_doc_has_no_structured_errors() -> None:
    doc = load_workflow_doc(dict(BASE))
    assert doc.workflow == "wf"


# ---------------------------------------------------------------------------
#  API: additive shape
# ---------------------------------------------------------------------------

BAD_YAML = """\
workflow: my_wf
nodes:
  - id: a
    type: agent
edges:
  - from: a
    to: done
limits:
  max_node_executions: 5
  max_duration: 1h
  max_llm_calls: 2
"""


def _app(tmp_path: Path, **kw: Any) -> Any:
    return create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry(), **kw),
        token=TOKEN,
    )


async def test_validate_endpoint_additive_shape(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        # invalid: old keys byte-identical in meaning, new key anchored
        body = (
            await client.post(
                "/api/workflows/validate", headers=AUTH, json={"yaml": BAD_YAML}
            )
        ).json()
        assert body["ok"] is False
        assert len(body["errors"]) == 1 and "invalid workflow document" in body["errors"][0]
        assert body["warnings"] == []
        anchored = body["errors_structured"]
        assert anchored and anchored[0]["node_id"] == "a"

        # yaml-parse failure: structured list present but empty
        body = (
            await client.post(
                "/api/workflows/validate", headers=AUTH, json={"yaml": ":\nnot yaml: ["}
            )
        ).json()
        assert body["ok"] is False and body["errors_structured"] == []

        # valid: ok/doc unchanged, structured empty
        good = BAD_YAML.replace("type: agent", "type: agent\n    agent: ticket_reader")
        body = (
            await client.post(
                "/api/workflows/validate", headers=AUTH, json={"yaml": good}
            )
        ).json()
        assert body["ok"] is True and body["doc"]["workflow"] == "my_wf"
        assert body["errors_structured"] == []


async def test_put_422_carries_structured(tmp_path: Path) -> None:
    app = _app(tmp_path)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.put(
            "/api/workflows/my_wf", headers=AUTH, json={"yaml": BAD_YAML}
        )
        assert resp.status_code == 422
        detail = resp.json()["detail"]
        assert "errors" in detail and detail["errors_structured"][0]["node_id"] == "a"
