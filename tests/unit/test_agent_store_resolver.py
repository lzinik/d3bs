"""Stored agents: derive_parameters, dict loaders, the resolver chain,
and the engine's awaitable-resolver support (B1)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from d3bs.core.agent_loader import (
    AgentSpec,
    agent_dict_from_row,
    derive_parameters,
    load_agent_from_dict,
)
from d3bs.core.config import ConfigError
from d3bs.core.workflow.engine import WorkflowEngine
from d3bs.core.workflow.schema import load_workflow_doc
from d3bs.core.workflow.store import SqliteWorkflowStore
from d3bs.core.workflow.store_protocol import AgentRow
from d3bs.workflow_runtime import build_agent_resolver

from .test_workflow_engine import FakeClock, ScriptedRunner, _limits

pytestmark = pytest.mark.anyio


# ---------------------------------------------------------------------------
#  derive_parameters
# ---------------------------------------------------------------------------


def test_derive_parameters_basic() -> None:
    assert derive_parameters("Fix {{ mr_id }} in {{ repo_path }}.") == [
        "mr_id",
        "repo_path",
    ]


def test_derive_parameters_with_filter_and_control_flow() -> None:
    tpl = "{% if diff %}{{ diff | truncate_diff }}{% endif %} for {{ ticket }}"
    assert derive_parameters(tpl) == ["diff", "ticket"]


def test_derive_parameters_none() -> None:
    assert derive_parameters("static text, no variables") == []


def test_derive_parameters_syntax_error() -> None:
    with pytest.raises(ConfigError, match="parse failed"):
        derive_parameters("{% if broken %}no endif")


# ---------------------------------------------------------------------------
#  agent_dict_from_row + load_agent_from_dict
# ---------------------------------------------------------------------------


def _row(**over: Any) -> AgentRow:
    from datetime import UTC, datetime

    base: dict[str, Any] = {
        "name": "probe",
        "description": "a probe",
        "prompt_template": "Handle {{ mr_id }} now.",
        "model": None,
        "tools": ["Read"],
        "max_iterations": 5,
        "timeout_seconds": 60.0,
        "hooks": {},
        "created_at": datetime.now(UTC),
        "updated_at": datetime.now(UTC),
    }
    base.update(over)
    return AgentRow(**base)


def test_dict_from_row_derives_parameters_and_keeps_template_verbatim() -> None:
    d = agent_dict_from_row(_row(prompt_template="A ${VAR} stays: {{ x }}"))
    assert d["parameters"] == ["x"]
    # ${VAR} text is inert — stored templates are never env-expanded.
    assert d["prompt"] == "A ${VAR} stays: {{ x }}"


def test_load_agent_from_dict_renders_and_validates() -> None:
    spec = load_agent_from_dict(agent_dict_from_row(_row()), parameters={"mr_id": "42"})
    assert isinstance(spec, AgentSpec)
    assert spec.prompt == "Handle 42 now."
    assert spec.prompt_template == "Handle {{ mr_id }} now."
    assert spec.parameters == ["mr_id"]


def test_load_agent_from_dict_hook_coercion() -> None:
    row = _row(hooks={"PreToolUse": [{"match": "Bash", "handler": "h"}]})
    spec = load_agent_from_dict(agent_dict_from_row(row), parameters={"mr_id": "1"})
    assert spec.hooks["PreToolUse"][0].handler == "h"


def test_load_agent_from_dict_missing_parameter_is_config_error() -> None:
    with pytest.raises(ConfigError):
        load_agent_from_dict(agent_dict_from_row(_row()), parameters={})


def test_load_agent_from_dict_invalid_hook_event_is_config_error() -> None:
    row = _row(hooks={"NotAnEvent": []})
    with pytest.raises(ConfigError, match="validation failed"):
        load_agent_from_dict(agent_dict_from_row(row), parameters={"mr_id": "1"})


# ---------------------------------------------------------------------------
#  Resolver chain: stored > file overlay > builtin
# ---------------------------------------------------------------------------


async def _store_with(*rows: dict[str, Any]) -> SqliteWorkflowStore:
    store = SqliteWorkflowStore(":memory:")
    await store.init()
    for r in rows:
        await store.put_agent(
            r["name"],
            description=r.get("description", ""),
            prompt_template=r["prompt_template"],
            model=r.get("model"),
            tools=r.get("tools", []),
            max_iterations=r.get("max_iterations"),
            timeout_seconds=r.get("timeout_seconds"),
            hooks=r.get("hooks", {}),
        )
    return store


async def test_resolver_without_store_is_sync() -> None:
    resolve = build_agent_resolver()
    # The real builtin template dereferences ticket attributes; a mock
    # satisfies any access under StrictUndefined.
    spec = resolve("ticket_reader", {"ticket": MagicMock()})
    assert isinstance(spec, AgentSpec)  # not a coroutine


async def test_stored_agent_shadows_builtin() -> None:
    store = await _store_with(
        {"name": "ticket_reader", "prompt_template": "Shadowed: {{ ticket }}"}
    )
    resolve = build_agent_resolver(store=store)
    spec = await resolve("ticket_reader", {"ticket": "T-9"})
    assert spec.prompt == "Shadowed: T-9"
    await store.close()


async def test_store_miss_falls_back_to_builtin() -> None:
    store = await _store_with()
    resolve = build_agent_resolver(store=store)
    spec = await resolve("ticket_reader", {"ticket": MagicMock()})
    assert spec.name == "ticket_reader"
    assert spec.prompt  # the real builtin template rendered
    await store.close()


async def test_store_miss_falls_back_to_file_overlay(tmp_path: Path) -> None:
    agents_dir = tmp_path / "agents"
    agents_dir.mkdir()
    (agents_dir / "ticket_reader.yaml").write_text(
        'prompt: "Overlaid {{ ticket }}"\n', encoding="utf-8"
    )
    store = await _store_with()
    resolve = build_agent_resolver(tmp_path, store=store)
    spec = await resolve("ticket_reader", {"ticket": "T-3"})
    assert spec.prompt == "Overlaid T-3"
    await store.close()


async def test_stored_wins_over_file_overlay(tmp_path: Path) -> None:
    agents_dir = tmp_path / "agents"
    agents_dir.mkdir()
    (agents_dir / "ticket_reader.yaml").write_text(
        'prompt: "Overlaid {{ ticket }}"\n', encoding="utf-8"
    )
    store = await _store_with(
        {"name": "ticket_reader", "prompt_template": "Stored {{ ticket }}"}
    )
    resolve = build_agent_resolver(tmp_path, store=store)
    spec = await resolve("ticket_reader", {"ticket": "T-4"})
    assert spec.prompt == "Stored T-4"
    await store.close()


async def test_unknown_name_error_lists_stored_agents() -> None:
    store = await _store_with({"name": "custom_helper", "prompt_template": "X"})
    resolve = build_agent_resolver(store=store)
    with pytest.raises(ConfigError) as exc:
        await resolve("nope", {})
    assert "custom_helper" in str(exc.value)
    assert "ticket_reader" in str(exc.value)  # builtins still listed
    await store.close()


# ---------------------------------------------------------------------------
#  Engine: awaitable resolver end-to-end
# ---------------------------------------------------------------------------


async def test_engine_runs_agent_node_via_async_store_resolver() -> None:
    store = SqliteWorkflowStore(":memory:")
    await store.init()
    await store.put_agent(
        "stored_probe",
        description="stored",
        prompt_template="Say hi to {{ who }}.",
        model=None,
        tools=[],
        max_iterations=2,
        timeout_seconds=30.0,
        hooks={},
    )
    runner = ScriptedRunner()
    engine = WorkflowEngine(
        store=store,
        registry=__import__(
            "d3bs.core.workflow.actions", fromlist=["ActionRegistry"]
        ).ActionRegistry(),
        stage_runner=runner,  # type: ignore[arg-type]
        agent_resolver=build_agent_resolver(store=store),
        sandbox_factory=lambda: MagicMock(),
        clock=FakeClock(),
    )
    doc = load_workflow_doc(
        {
            "workflow": "wf",
            "limits": _limits(),
            "trigger": {"type": "manual", "inputs": {"who": "!required"}},
            "nodes": [
                {
                    "id": "greet",
                    "type": "agent",
                    "agent": "stored_probe",
                    "inputs": {"who": "$trigger.who"},
                }
            ],
            "edges": [{"from": "greet", "to": "done"}],
        }
    )
    run_id = await engine.start_run(doc, {"who": "world"})
    await engine.execute(run_id)
    run = await store.get_run(run_id)
    assert run is not None and run.status == "done"
    # the resolver-loaded spec reached the stage runner rendered
    (call,) = runner.calls
    assert call[0] == "greet"
    execs = await store.list_executions(run_id)
    assert [e.status for e in execs] == ["ok"]
    await store.close()


async def test_engine_async_resolver_failure_maps_to_node_failed() -> None:
    store = SqliteWorkflowStore(":memory:")
    await store.init()
    engine = WorkflowEngine(
        store=store,
        registry=__import__(
            "d3bs.core.workflow.actions", fromlist=["ActionRegistry"]
        ).ActionRegistry(),
        stage_runner=ScriptedRunner(),  # type: ignore[arg-type]
        agent_resolver=build_agent_resolver(store=store),
        sandbox_factory=lambda: MagicMock(),
        clock=FakeClock(),
    )
    doc = load_workflow_doc(
        {
            "workflow": "wf",
            "limits": _limits(),
            "nodes": [{"id": "a", "type": "agent", "agent": "ghost_agent"}],
            "edges": [
                {"from": "a", "to": "done"},
                {"from": "a", "to": "failed", "if": "$nodes.a.outputs.x | default('') == 'never'"},
            ],
        }
    )
    run_id = await engine.start_run(doc, {})
    await engine.execute(run_id)
    execs = await store.list_executions(run_id)
    assert execs[0].status == "failed"
    assert "agent spec load failed" in (execs[0].error or "")
    await store.close()
