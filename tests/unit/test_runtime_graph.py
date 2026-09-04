"""GraphGuide: entry/winners/next_after/eligible/terminal_reached, over a
small inline WorkflowDoc mirroring engine.py's routing semantics; plus the
runtime/** determinism guard (no engine.py, no claude_agent_sdk).
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.runtime.graph import GraphError, GraphGuide, load_graph_doc

# ---------------------------------------------------------------------------
#  Fixture doc: entry node with edge_mode "first", a max_fires-capped
#  loop-back, a catch-all terminal edge, and a plain cycle back to entry.
#  Edge indices (doc order): 0 check->done, 1 check->fix (max_fires=2),
#  2 check->failed, 3 fix->check.
# ---------------------------------------------------------------------------

DEMO_DOC: dict[str, Any] = {
    "workflow": "graph_demo",
    "trigger": {"inputs": {"target": "!required"}},
    "start": "check",
    "nodes": [
        {
            "id": "check", "type": "action", "action": "demo.check",
            "edge_mode": "first",
            "with": {"x": "$trigger.target"},
            "outputs": ["state"],
        },
        {"id": "fix", "type": "action", "action": "demo.fix", "with": {}},
    ],
    "edges": [
        {"from": "check", "to": "done",
         "if": "$nodes.check.outputs.state | default('') == 'merged'"},
        {"from": "check", "to": "fix",
         "if": "$nodes.check.outputs.state | default('') == 'broken'",
         "max_fires": 2},
        {"from": "check", "to": "failed"},
        {"from": "fix", "to": "check"},
    ],
    "limits": {"max_node_executions": 20, "max_duration": "1h", "max_llm_calls": 0},
}

#: A doc whose only edge condition references a node id that does not
#: exist — StrictUndefined raises at evaluation time (schema validation
#: only checks the `$`-root, not that a referenced node id is real).
BAD_CONDITION_DOC: dict[str, Any] = {
    "workflow": "bad_condition_demo",
    "start": "a",
    "nodes": [{"id": "a", "type": "action", "action": "demo.a", "with": {}}],
    "edges": [
        {"from": "a", "to": "done", "if": "$nodes.ghost.status == 'ok'"},
        {"from": "a", "to": "failed"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}


def _guide() -> GraphGuide:
    return GraphGuide(load_workflow_doc(DEMO_DOC))


def _state(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "workflow": "graph_demo",
        "run_id": "exp-1",
        "created_at": "2026-01-01T00:00:00+00:00",
        "trigger": {"target": "t"},
        "nodes": {},
        "fires": {},
        "history": [],
    }
    base.update(over)
    return base


# ---------------------------------------------------------------------------
#  entry_nodes
# ---------------------------------------------------------------------------


def test_entry_nodes_is_start() -> None:
    assert _guide().entry_nodes() == ["check"]


# ---------------------------------------------------------------------------
#  winners / next_after — live previews
# ---------------------------------------------------------------------------


def test_winners_first_mode_picks_first_true_edge() -> None:
    guide = _guide()
    state = _state(nodes={"check": {"outputs": {"state": "merged"}, "seq": 1}})
    assert guide.winners("check", state) == [(0, "check->done[0]", "done")]


def test_winners_second_condition_when_first_false() -> None:
    guide = _guide()
    state = _state(nodes={"check": {"outputs": {"state": "broken"}, "seq": 1}})
    assert guide.winners("check", state) == [(1, "check->fix[1]", "fix")]


def test_winners_max_fires_skips_to_next_edge() -> None:
    guide = _guide()
    state = _state(
        nodes={"check": {"outputs": {"state": "broken"}, "seq": 1}},
        fires={"check->fix[1]": 2},  # cap reached
    )
    # idx1 (fix) is capped -> skipped; falls through to the unconditional
    # catch-all (idx2, failed) even though its own condition is "broken".
    assert guide.winners("check", state) == [(2, "check->failed[2]", "failed")]


def test_winners_catch_all_when_no_condition_matches() -> None:
    guide = _guide()
    state = _state(nodes={"check": {"outputs": {"state": "in_progress"}, "seq": 1}})
    assert guide.winners("check", state) == [(2, "check->failed[2]", "failed")]


def test_next_after_matches_winners_targets() -> None:
    guide = _guide()
    state = _state(nodes={"check": {"outputs": {"state": "merged"}, "seq": 1}})
    assert guide.next_after("check", state) == ["done"]


def test_winners_unconditional_edge_always_fires() -> None:
    guide = _guide()
    state = _state(nodes={"fix": {"outputs": {}, "seq": 1}})
    assert guide.winners("fix", state) == [(3, "fix->check[3]", "check")]


def test_winners_raises_graph_error_on_bad_condition() -> None:
    guide = GraphGuide(load_workflow_doc(BAD_CONDITION_DOC))
    state = _state(workflow="bad_condition_demo", nodes={"a": {"outputs": {}, "seq": 1}})
    with pytest.raises(GraphError, match="a->done"):
        guide.winners("a", state)


def test_winners_unknown_node_raises_key_error() -> None:
    with pytest.raises(KeyError):
        _guide().winners("ghost", _state())


# ---------------------------------------------------------------------------
#  terminal_reached — snapshot replay
# ---------------------------------------------------------------------------


def test_terminal_reached_none_with_empty_history() -> None:
    assert _guide().terminal_reached(_state()) is None


def test_terminal_reached_reads_last_node_snapshot() -> None:
    state = _state(
        nodes={"check": {"next": ["failed"], "seq": 1}},
        history=[{"seq": 1, "node_id": "check", "status": "ok"}],
    )
    assert _guide().terminal_reached(state) == "failed"


def test_terminal_reached_none_when_next_is_not_terminal() -> None:
    state = _state(
        nodes={"check": {"next": ["fix"], "seq": 1}},
        history=[{"seq": 1, "node_id": "check", "status": "ok"}],
    )
    assert _guide().terminal_reached(state) is None


# ---------------------------------------------------------------------------
#  eligible — snapshot replay, consumption via `seq`
# ---------------------------------------------------------------------------


def test_eligible_before_any_record_is_entry_only() -> None:
    assert _guide().eligible(_state()) == ["check"]


def test_eligible_reflects_unconsumed_snapshot_target() -> None:
    state = _state(nodes={"check": {"next": ["fix"], "seq": 1}})
    assert _guide().eligible(state) == ["fix"]


def test_eligible_excludes_already_consumed_target() -> None:
    # fix (seq 2) already recorded AFTER check's firing (seq 1) that
    # targeted it — that specific firing is consumed; check is not
    # eligible again until it re-fires with a fresh, higher seq.
    state = _state(
        nodes={
            "check": {"next": ["fix"], "seq": 1},
            "fix": {"next": ["check"], "seq": 2},
        }
    )
    assert _guide().eligible(state) == ["check"]


def test_eligible_reflects_new_firing_after_loop_back() -> None:
    # check re-fired (seq 3) after fix consumed its first firing (seq 2
    # < 3) — fix becomes eligible again exactly at the new seq.
    state = _state(
        nodes={
            "check": {"next": ["fix"], "seq": 3},
            "fix": {"next": ["check"], "seq": 2},
        }
    )
    assert _guide().eligible(state) == ["fix"]


def test_eligible_excludes_terminal_targets() -> None:
    state = _state(nodes={"check": {"next": ["failed"], "seq": 1}})
    assert _guide().eligible(state) == []


def test_eligible_max_fires_exhaustion_reflected_in_snapshot() -> None:
    # The snapshot IS the enforcement point: once a commit's own
    # `winners()` call sees the cap reached, its persisted `next` no
    # longer names the capped edge's target at all.
    state = _state(
        nodes={"check": {"next": ["failed"], "seq": 3}},  # what winners()
        # would have produced for a "broken" outcome once fires hit cap
        fires={"check->fix[1]": 2},
    )
    assert "fix" not in _guide().eligible(state)


# ---------------------------------------------------------------------------
#  load_graph_doc
# ---------------------------------------------------------------------------


def test_load_graph_doc_json(tmp_path: Path) -> None:
    import json

    path = tmp_path / "workflow.json"
    path.write_text(json.dumps(DEMO_DOC), encoding="utf-8")
    doc = load_graph_doc(path)
    assert doc.workflow == "graph_demo"


def test_load_graph_doc_yaml(tmp_path: Path) -> None:
    import yaml

    path = tmp_path / "workflow.yaml"
    path.write_text(yaml.safe_dump(DEMO_DOC), encoding="utf-8")
    doc = load_graph_doc(path)
    assert doc.workflow == "graph_demo"


def test_load_graph_doc_no_env_expansion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Unlike `load_workflow_yaml`, a pack's workflow.json must never
    depend on the machine running d3bs-runtime — env refs stay literal
    (and, being outside `with:`, schema validation rejects them outright
    per H5's reference-placement rule)."""
    import json

    monkeypatch.setenv("SOME_HOST_VAR", "leaked")
    doc = dict(DEMO_DOC)
    doc["description"] = "${SOME_HOST_VAR}"
    path = tmp_path / "workflow.json"
    path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(Exception, match="secret and environment references"):
        load_graph_doc(path)


def test_load_graph_doc_rejects_non_mapping(tmp_path: Path) -> None:
    path = tmp_path / "workflow.json"
    path.write_text("[1, 2, 3]", encoding="utf-8")
    with pytest.raises(ValueError, match="must be a mapping"):
        load_graph_doc(path)


# ---------------------------------------------------------------------------
#  Determinism guard: runtime/** stays free of engine.py and
#  claude_agent_sdk (the latter is also covered by
#  tests/unit/test_workflow_import_clean.py — this test focuses on the
#  engine.py half, which that file's FORBIDDEN tuple does not cover).
# ---------------------------------------------------------------------------

_FORBIDDEN = ("claude_agent_sdk", "d3bs.core.workflow.engine")


def _imports_of(path: Path) -> list[str]:
    import d3bs

    root = Path(d3bs.__file__).parent
    pkg_parts = ["d3bs", *path.relative_to(root).parent.parts]
    tree = ast.parse(path.read_text(), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base = ".".join(pkg_parts[: len(pkg_parts) - (node.level - 1)])
                found.append(f"{base}.{node.module or ''}".rstrip("."))
            elif node.module:
                found.append(node.module)
    return found


def test_runtime_package_never_imports_engine_or_sdk() -> None:
    import d3bs.runtime as runtime_pkg

    runtime_dir = Path(runtime_pkg.__file__).parent
    offenders: list[str] = []
    for path in sorted(runtime_dir.glob("*.py")):
        for imported in _imports_of(path):
            for forbidden in _FORBIDDEN:
                if imported == forbidden or imported.startswith(forbidden + "."):
                    offenders.append(f"{path.name} imports {imported}")
    assert offenders == [], f"runtime/** must stay engine-free: {offenders}"
