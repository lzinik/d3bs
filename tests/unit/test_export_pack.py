"""Exporter: renderers, pack assembly, no-secrets guarantee."""

from __future__ import annotations

import json
from pathlib import Path

from d3bs.core.workflow.schema import load_workflow, load_workflow_doc
from d3bs.export import export_pack
from d3bs.export.conditions_text import describe_condition
from d3bs.export.runbook import build_runbook

# ---------------------------------------------------------------------------
#  describe_condition
# ---------------------------------------------------------------------------


def test_describe_condition_hints() -> None:
    assert "did not succeed" in describe_condition("$nodes.validator.status != 'ok'")
    assert "has not run yet" in describe_condition("$nodes.diagnose.status == 'pending'")
    assert "recorded output `mr_state`" in describe_condition(
        "$nodes.check.outputs.mr_state | default('') in ['merged', 'closed']"
    )
    assert "run input `skip_tests`" in describe_condition("$trigger.skip_tests")
    out = describe_condition("1 + 1 > 0")
    assert "`1 + 1 > 0`" in out and "checkpoint_read" in out
    # the verbatim expression is ALWAYS present
    expr = "$nodes.check.outputs.ci_status | default('') == 'failed'"
    assert f"`{expr}`" in describe_condition(expr)


def test_describe_condition_restricted_ast_prose_fallback() -> None:
    """PR 3.3: a restricted-grammar expression that matches none of the
    canned `_PATTERNS` shapes gets an exact per-operator/per-filter
    prose built FROM THE AST — never the generic checkpoint_read
    pointer (that stays reserved for Jinja-only expressions)."""
    out = describe_condition("$trigger.n > 5 and $nodes.a.status == 'ok'")
    assert "checkpoint_read" not in out
    assert "the run input `n` is greater than 5" in out
    assert "node `a`'s status is 'ok'" in out

    out2 = describe_condition("$trigger.s | upper == 'ABC'")
    assert "run input `s`, uppercased is 'ABC'" in out2

    out3 = describe_condition("not ($trigger.b == true)")
    assert "not (the run input `b` is true)" in out3

    out4 = describe_condition("$trigger.n in [1, 2, 3]")
    assert "the run input `n` is one of [1, 2, 3]" in out4

    out5 = describe_condition("$trigger.s | startswith('a')")
    assert "the run input `s` starts with 'a'" in out5


def test_describe_condition_genuinely_jinja_only_keeps_checkpoint_read_fallback() -> None:
    # Arithmetic and a bare (non-$) ref never parse under the restricted
    # grammar (decision #4's mandatory-$ sigil) — the fallback pointer
    # is the best this module can do for those.
    assert "checkpoint_read" in describe_condition("trigger.n == 5")
    assert "checkpoint_read" in describe_condition("2 ** 10 > 0")


# ---------------------------------------------------------------------------
#  Runbook content
# ---------------------------------------------------------------------------


def test_babysitter_runbook_content() -> None:
    doc = load_workflow("ci_babysitter")
    text = build_runbook(doc)
    # fidelity banner + protocol
    assert "ENFORCED by code" in text and "INSTRUCTED" in text
    assert "checkpoint_init" in text and "checkpoint_read" in text
    # every node has a section
    for node_id in ("check", "diagnose", "report", "nap"):
        assert f"### Node `{node_id}`" in text
    # curated tool + timer honesty + verbatim condition
    assert "`repo_check_mr`" in text
    assert "Wait 5m" in text and "not a daemon" in text
    assert "$nodes.check.outputs.mr_state | default('') in ['merged', 'closed']" in text
    # limits restated
    assert "2000 node executions" in text and "14d" in text
    # required inputs table
    assert "| `mr_id` | **required** |" in text
    # terminal routing uses run_status
    assert 'run_status: "done"' in text
    # PR 5.7: the sidecar-knows-the-graph protocol text
    assert "checkpoint_next" in text
    assert "the sidecar knows the graph" in text.lower()
    assert "run_status: \"escalated\"" in text


def test_ticket_to_mr_runbook_content() -> None:
    doc = load_workflow("ticket_to_mr")
    text = build_runbook(doc)
    # the feedback edge cap sentence
    assert "at most 2× per run" in text
    # runner nodes render manual procedures with fidelity notes
    assert "Manual procedure" in text
    assert "git diff HEAD" in text            # diff_capture
    assert "test suite and linter" in text    # validator
    # workspace-bound curated tools mention the workspace arg
    assert "`git_create_branch`" in text and "working copy" in text
    # non-curated actions are rendered as explicitly unavailable, not
    # routed through a run_action escape hatch (removed — C1)
    assert 'Not available in export mode' in text and 'escalate.post_needs_human' in text
    assert 'run_action' not in text
    # agent nodes point at their cards
    assert "agents/implementer.md" in text


def test_human_node_runbook_content() -> None:
    doc = load_workflow_doc(
        {
            "workflow": "approval_demo",
            "nodes": [
                {
                    "id": "gate",
                    "type": "human",
                    "prompt": "Ship $trigger.change_id?",
                    "choices": ["approve", "reject"],
                    "timeout": "2h",
                },
                {"id": "ship", "type": "action", "action": "repo.check_mr"},
            ],
            "edges": [
                {
                    "from": "gate", "to": "ship",
                    "if": "$nodes.gate.outputs.decision == 'approve'",
                },
                {"from": "gate", "to": "failed"},
                {"from": "ship", "to": "done"},
            ],
            "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
        }
    )
    text = build_runbook(doc)
    assert "### Node `gate`" in text
    assert "STOP and ask the user:" in text
    # the prompt is shown as-authored (may embed $trigger/$nodes refs the
    # harness resolves via checkpoint_read per the Protocol section).
    assert "Ship $trigger.change_id?" in text
    assert "Offer exactly these choices: `approve`, `reject`." in text
    assert 'checkpoint_node {node_id: "gate", status: "ok", outputs: {decision:' in text
    assert "If the user does not respond within 2h" in text
    assert 'outputs: {decision: "timeout"}}' in text
    # routing still described generically via describe_condition
    assert "recorded output `decision`" in text


_GENERIC_ACTIONS_DOC: dict[str, object] = {
    "workflow": "generic_actions_demo",
    "start": "fetch",
    "nodes": [
        {"id": "fetch", "type": "action", "action": "http.fetch",
         "with": {"url": "https://example.com/status"}},
        {"id": "runcmd", "type": "action", "action": "shell.run",
         "with": {"argv": ["make", "test"]}},
        {"id": "proxy", "type": "action", "action": "mcp.call",
         "with": {"server": "x", "tool": "y"}},
    ],
    "edges": [
        {"from": "fetch", "to": "runcmd"},
        {"from": "runcmd", "to": "proxy"},
        {"from": "proxy", "to": "done"},
    ],
    "limits": {"max_node_executions": 10, "max_duration": "1h", "max_llm_calls": 0},
}


def test_runbook_generic_action_curated_tools() -> None:
    """PR 5.7: http.fetch/http.request/shell.run got sidecar wrappers
    (PR 5.3's fourth generic action, mcp.call, deliberately did not)."""
    doc = load_workflow_doc(_GENERIC_ACTIONS_DOC)
    text = build_runbook(doc)
    assert "`http_fetch`" in text
    assert "`shell_run`" in text
    # shell.run is workspace-bound, like the git_* tools
    assert "working copy" in text


def test_runbook_mcp_call_explicit_out_of_scope() -> None:
    doc = load_workflow_doc(_GENERIC_ACTIONS_DOC)
    text = build_runbook(doc)
    assert "Not available in export mode" in text
    assert "`mcp.call` has no runtime tool" in text
    assert "second hop" in text
    assert "`mcp_call`" not in text  # no such tool exists to reference


# ---------------------------------------------------------------------------
#  Pack assembly
# ---------------------------------------------------------------------------


def test_pack_inventory_and_formats(tmp_path: Path) -> None:
    doc = load_workflow("ci_babysitter")
    written = export_pack(doc, tmp_path / "pack")
    names = {p.relative_to(tmp_path / "pack").as_posix() for p in written}
    assert names == {
        "runbook.md",
        "agents/ci_failure_analyst.md",
        "workflow.json",
        ".mcp.json",
        "mcp.generic.json",
        "README.md",
    }

    claude_only = export_pack(doc, tmp_path / "pack2", formats={"claude"})
    names2 = {p.name for p in claude_only}
    assert ".mcp.json" in names2 and "mcp.generic.json" not in names2


def test_mcp_config_shape(tmp_path: Path) -> None:
    export_pack(load_workflow("ci_babysitter"), tmp_path)
    cfg = json.loads((tmp_path / ".mcp.json").read_text())
    server = cfg["mcpServers"]["d3bs"]
    assert server["command"] == "d3bs-runtime"
    assert server["env"] == {}  # never any credentials
    generic = json.loads((tmp_path / "mcp.generic.json").read_text())
    assert generic["servers"][0]["transport"] == "stdio"


def test_all_renderings_pass_workflow_flag(tmp_path: Path) -> None:
    """PR 5.7: every MCP-config rendering points the sidecar at the
    pack's own workflow.json — that's what turns on graph enforcement
    (out-of-order refusal, real next/eligible, hard budget stop)."""
    import tomllib

    export_pack(
        load_workflow("ci_babysitter"), tmp_path,
        formats={"claude", "generic", "codex", "gemini"},
    )
    claude = json.loads((tmp_path / ".mcp.json").read_text())
    args = claude["mcpServers"]["d3bs"]["args"]
    assert "--workflow" in args and "workflow.json" in args
    assert args.index("--workflow") + 1 == args.index("workflow.json")

    generic = json.loads((tmp_path / "mcp.generic.json").read_text())
    assert generic["servers"][0]["args"] == args

    gemini = json.loads((tmp_path / ".gemini" / "settings.json").read_text())
    assert gemini["mcpServers"]["d3bs"]["args"] == args

    toml = tomllib.loads((tmp_path / "mcp.codex.toml").read_text())
    assert toml["mcp_servers"]["d3bs"]["args"] == args


def test_agent_card_ships_unrendered_template(tmp_path: Path) -> None:
    export_pack(load_workflow("ci_babysitter"), tmp_path)
    card = (tmp_path / "agents/ci_failure_analyst.md").read_text()
    # H6: `check` is fenced via the `untrusted()` template helper rather
    # than spliced inline; either way the template ships UNRENDERED.
    assert "{{ untrusted('ci payload', check, mr_id) }}" in card
    assert "{{ repo_path }}" in card
    assert "validate_output" in card and "checkpoint_node" in card
    assert "record_ci_diagnosis" in card


def test_readme_env_vars_follow_doc_actions(tmp_path: Path) -> None:
    export_pack(load_workflow("ci_babysitter"), tmp_path / "bs")
    readme = (tmp_path / "bs/README.md").read_text()
    assert "GITHUB_TOKEN" in readme
    assert "JIRA_URL" not in readme  # babysitter has no jira actions

    export_pack(load_workflow("ticket_to_mr"), tmp_path / "t2m")
    readme = (tmp_path / "t2m/README.md").read_text()
    assert "JIRA_URL" in readme and "GITLAB_TOKEN" in readme


def test_readme_mentions_workflow_flag(tmp_path: Path) -> None:
    export_pack(load_workflow("ci_babysitter"), tmp_path)
    readme = (tmp_path / "README.md").read_text()
    assert "--workflow workflow.json" in readme
    assert "this pack directory" in readme.lower()


def test_no_secrets_in_pack(tmp_path: Path, monkeypatch) -> None:
    # Deliberately NOT token-pattern-shaped (pattern-realistic strings
    # belong only in the allowlisted scrubber-test file — they trip the
    # repo's gitleaks scan). The no-secrets guarantee only needs values
    # to grep for.
    fake = {
        "GITHUB_TOKEN": "fake-github-secret-0123456789",
        "GITLAB_TOKEN": "fake-gitlab-secret-0123456789",
        "JIRA_TOKEN": "fake-jira-secret-0123456789",
    }
    for key, value in fake.items():
        monkeypatch.setenv(key, value)
    for name in ("ci_babysitter", "ticket_to_mr"):
        written = export_pack(
            load_workflow(name), tmp_path / name,
            formats={"claude", "generic", "codex", "gemini"},
        )
        for path in written:
            content = path.read_text()
            for value in fake.values():
                assert value not in content, f"secret leaked into {path.name}"


def test_ticket_to_mr_pack_has_all_agent_cards(tmp_path: Path) -> None:
    written = export_pack(load_workflow("ticket_to_mr"), tmp_path)
    cards = {p.name for p in written if p.parent.name == "agents"}
    assert cards == {
        "ticket_reader.md", "context_gatherer.md", "implementer.md", "mr_author.md",
    }


def test_reexport_overwrites_cleanly(tmp_path: Path) -> None:
    doc = load_workflow("ci_babysitter")
    first = export_pack(doc, tmp_path)
    second = export_pack(doc, tmp_path)
    assert {p.name for p in first} == {p.name for p in second}
    assert (tmp_path / "runbook.md").read_text().startswith("# Runbook")


def test_all_formats_inventory(tmp_path: Path) -> None:
    doc = load_workflow("ci_babysitter")
    written = export_pack(
        doc, tmp_path / "all", formats={"claude", "generic", "codex", "gemini"}
    )
    names = {p.relative_to(tmp_path / "all").as_posix() for p in written}
    assert names == {
        "runbook.md",
        "agents/ci_failure_analyst.md",
        "workflow.json",
        ".mcp.json",
        "mcp.generic.json",
        "AGENTS.md",
        "mcp.codex.toml",
        "GEMINI.md",
        ".gemini/settings.json",
        "README.md",
    }


def test_codex_gemini_configs_parse_and_carry_no_env(tmp_path: Path) -> None:
    import json as _json
    import tomllib

    export_pack(
        load_workflow("ci_babysitter"), tmp_path, formats={"codex", "gemini"}
    )
    toml = tomllib.loads((tmp_path / "mcp.codex.toml").read_text())
    assert toml["mcp_servers"]["d3bs"]["command"] == "d3bs-runtime"
    assert "env" not in toml["mcp_servers"]["d3bs"]  # no credentials
    gem = _json.loads((tmp_path / ".gemini" / "settings.json").read_text())
    assert gem["mcpServers"]["d3bs"]["command"] == "d3bs-runtime"
    assert gem["mcpServers"]["d3bs"]["env"] == {}


def test_gemini_doc_content(tmp_path: Path) -> None:
    """GEMINI.md mirrors the AGENTS.md composition (the gap noted before
    live verification: only AGENTS.md was content-checked)."""
    export_pack(load_workflow("ci_babysitter"), tmp_path, formats={"gemini"})
    gem = (tmp_path / "GEMINI.md").read_text()
    assert gem.startswith("# GEMINI.md — ci_babysitter")
    assert ".gemini/settings.json" in gem  # the VERIFIED registration
    assert "--skip-trust" in gem  # headless trust flag, verified live
    assert "#### Node `check` (action)" in gem
    assert "## Agent cards" in gem
    assert "{{ untrusted('ci payload', check, mr_id) }}" in gem


def test_agents_doc_shifts_headings_but_not_fenced_prompts(tmp_path: Path) -> None:
    from d3bs.export.inline_doc import shift_headings

    export_pack(load_workflow("ci_babysitter"), tmp_path, formats={"codex"})
    agents = (tmp_path / "AGENTS.md").read_text()
    # the runbook's "## Procedure"/"### Node" shifted +1 under ## Runbook
    assert "#### Node `check` (action)" in agents  # was ### Node
    assert "## Agent cards" in agents
    # the agent card's role-prompt template survived un-rendered
    assert "{{ untrusted('ci payload', check, mr_id) }}" in agents

    # unit: a # line INSIDE a fence is not shifted
    md = "# Heading\n\n```\n# not a heading\n```\n"
    shifted = shift_headings(md, 2)
    assert "### Heading" in shifted
    assert "# not a heading" in shifted and "### not a heading" not in shifted
