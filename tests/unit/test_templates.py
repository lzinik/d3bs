"""Curated templates: every one loads, validates, and uses only
registered actions + builtin agents (so the gallery never ships a doc
that 422s on save)."""

from __future__ import annotations

import pytest

from d3bs.agents import BUILTIN_AGENTS
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.core.workflow.builtin_actions import register_builtin_actions
from d3bs.core.workflow.schema import load_workflow, load_workflow_yaml_text
from d3bs.workflows import BUILTIN_WORKFLOWS, list_templates


def _registry_names() -> set[str]:
    reg = ActionRegistry()
    register_builtin_actions(reg)
    return set(reg.names())


def test_templates_present() -> None:
    names = {t["name"] for t in list_templates()}
    assert names == {
        "ci_watch_diagnose",
        "mr_watchdog",
        "pr_triage_hook",
        "ticket_autofix",
    }


@pytest.mark.parametrize("template", list_templates(), ids=lambda t: t["name"])
def test_template_valid_and_uses_known_pieces(template: dict[str, str]) -> None:
    doc = load_workflow_yaml_text(template["yaml"])
    assert doc.workflow == template["name"]
    assert template["description"]
    # not a builtin name (a stored copy would 409 at PUT)
    assert doc.workflow not in BUILTIN_WORKFLOWS

    actions = _registry_names()
    agents = set(BUILTIN_AGENTS)
    for node in doc.nodes:
        if node.action is not None:
            assert node.action in actions, f"{doc.workflow}: unknown action {node.action}"
        if node.agent is not None:
            assert node.agent in agents, f"{doc.workflow}: unknown agent {node.agent}"

    # no ${VAR} refs — hosted serve-mode save rejects them
    assert "${" not in template["yaml"]


def test_template_names_unique() -> None:
    names = [t["name"] for t in list_templates()]
    assert len(names) == len(set(names))


def test_builtins_and_templates_declare_consumed_outputs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Every `$nodes.<id>.outputs.<key>` a shipped doc consumes is declared
    by the producing node — shipped docs must never trip the schema's
    undeclared-output-reference warning (editor scaffolding honesty)."""
    with caplog.at_level("WARNING"):
        for name in BUILTIN_WORKFLOWS:
            load_workflow(name)
        for template in list_templates():
            load_workflow_yaml_text(template["yaml"])
    offending = [
        r.getMessage()
        for r in caplog.records
        if "`outputs:` declaration" in r.message
    ]
    assert offending == []
