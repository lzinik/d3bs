"""`d3bs workflow` CLI: list/run/resume/status/watch, exit codes, --input."""

from __future__ import annotations

import textwrap
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import typer
from typer.testing import CliRunner

# `_build_workflow_runtime`/`_cancel_via_api` live in `d3bs.cli._workflow`
# (PR 3.2 split `cli.py` into a package, then split platform.py's
# `workflow *` section into its own module to stay under the
# ~1,200-line guideline) — monkeypatch them there, where the
# `workflow *` commands actually look the names up.
import d3bs.cli._workflow as cli_mod
from d3bs.cli import _parse_inputs, app
from d3bs.core.config import DevflowConfig
from d3bs.core.workflow.actions import ActionContext, ActionRegistry
from d3bs.workflow_runtime import build_runtime

from .test_workflow_engine import ScriptedRunner

runner = CliRunner()


def _fake_runtime_builder(tmp_path: Path, registry: ActionRegistry):
    def _builder(config_path: Any, db: Any, overrides_dir: Any):
        return build_runtime(
            DevflowConfig(),
            db_path=db if db is not None else tmp_path / "wf.db",
            providers={},
            stage_runner=ScriptedRunner(),  # type: ignore[arg-type]
            sandbox_factory=lambda: MagicMock(),
            registry=registry,
        )

    return _builder


@pytest.fixture
def fake_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ActionRegistry:
    registry = ActionRegistry()

    async def ping(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {"pong": args.get("value", 0)}

    registry.register("test.ping", ping, idempotent=True)
    monkeypatch.setattr(cli_mod, "_build_workflow_runtime", _fake_runtime_builder(tmp_path, registry))
    # `workflow watch` now takes the same web.lock `d3bs web` holds
    # (H10c), keyed off default_db_path() regardless of --db — isolate
    # it to tmp_path so CLI tests never touch the real state dir.
    monkeypatch.setenv("D3BS_STATE_DIR", str(tmp_path / "state"))
    return registry


def _write_doc(tmp_path: Path, *, timer: bool = False) -> Path:
    if timer:
        body = """
        workflow: cli_test
        trigger: {type: manual, inputs: {value: "!required"}}
        nodes:
          - {id: a, type: action, action: test.ping, with: {value: "$trigger.value"}}
          - {id: nap, type: timer, duration: 5m}
        edges:
          - {from: a, to: nap}
          - {from: nap, to: done}
        limits: {max_node_executions: 10, max_duration: 1h, max_llm_calls: 0}
        """
    else:
        body = """
        workflow: cli_test
        trigger: {type: manual, inputs: {value: "!required"}}
        nodes:
          - {id: a, type: action, action: test.ping, with: {value: "$trigger.value"}}
        edges:
          - {from: a, to: done}
        limits: {max_node_executions: 10, max_duration: 1h, max_llm_calls: 0}
        """
    p = tmp_path / "wf.yaml"
    p.write_text(textwrap.dedent(body))
    return p


def _write_human_doc(tmp_path: Path) -> Path:
    body = """
    workflow: cli_gate_test
    nodes:
      - {id: gate, type: human, prompt: "Ship it?", edge_mode: first, outputs: [decision]}
      - {id: ship, type: action, action: test.ping}
      - {id: reject_note, type: action, action: test.ping}
    edges:
      - {from: gate, to: ship, if: "$nodes.gate.outputs.decision == 'approve'"}
      - {from: gate, to: reject_note, if: "$nodes.gate.outputs.decision == 'reject'"}
      - {from: gate, to: failed}
      - {from: ship, to: done}
      - {from: reject_note, to: done}
    limits: {max_node_executions: 10, max_duration: 1h, max_llm_calls: 0}
    """
    p = tmp_path / "gate.yaml"
    p.write_text(textwrap.dedent(body))
    return p


# ---------------------------------------------------------------------------


def test_parse_inputs_json_coercion() -> None:
    out = _parse_inputs(["mr_id=5", "skip=true", "name=plain text", "n=1.5"])
    assert out == {"mr_id": 5, "skip": True, "name": "plain text", "n": 1.5}
    with pytest.raises(typer.BadParameter):
        _parse_inputs(["novalue"])


def test_workflow_list_shows_builtins() -> None:
    result = runner.invoke(app, ["workflow", "list"])
    assert result.exit_code == 0
    assert "ci_babysitter" in result.output
    assert "ticket_to_mr" in result.output


def test_run_yaml_doc_to_done(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path)
    result = runner.invoke(
        app, ["workflow", "run", str(doc), "--input", "value=42", "--db", str(tmp_path / "wf.db")]
    )
    assert result.exit_code == 0, result.output
    assert "status: done" in result.output


def test_run_missing_required_input_exits_2(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path)
    result = runner.invoke(app, ["workflow", "run", str(doc)])
    assert result.exit_code == 2
    assert "value" in result.output


def test_run_unknown_builtin_exits_2(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    result = runner.invoke(app, ["workflow", "run", "no_such_workflow"])
    assert result.exit_code == 2
    assert "unknown workflow" in result.output


def test_run_parks_then_watch_once_resumes(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path, timer=True)
    db = tmp_path / "wf.db"
    result = runner.invoke(
        app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)]
    )
    assert result.exit_code == 0, result.output
    assert "status: parked" in result.output
    assert "workflow watch" in result.output

    # not due yet: tick resumes nothing
    result = runner.invoke(app, ["workflow", "watch", "--once", "--db", str(db)])
    assert result.exit_code == 0
    assert "resumed 0" in result.output

    # force-resume via the resume command instead
    status = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = status.output.split()[0]
    result = runner.invoke(
        app, ["workflow", "resume", run_id, "--force", "--db", str(db)]
    )
    assert result.exit_code == 0, result.output
    assert "status: done" in result.output


def test_status_listing_and_detail(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    db = tmp_path / "wf.db"
    empty = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    assert empty.exit_code == 0
    assert "no workflow runs" in empty.output

    doc = _write_doc(tmp_path)
    runner.invoke(app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)])
    listing = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    assert listing.exit_code == 0
    assert "cli_test" in listing.output

    run_id = listing.output.split()[0]
    detail = runner.invoke(app, ["workflow", "status", run_id, "--db", str(db)])
    assert detail.exit_code == 0
    assert "done" in detail.output
    assert "#  1 a" in detail.output

    missing = runner.invoke(app, ["workflow", "status", "ghost", "--db", str(db)])
    assert missing.exit_code == 1


def _valid_workflow_yaml(name: str, marker: str) -> str:
    """A schema-valid document (unlike `store_contract.py`'s bare
    ``workflow: <name>\\n`` fixtures) — `restore` re-validates through
    `load_workflow_doc`, so these tests need something that actually
    passes."""
    return textwrap.dedent(f"""\
        workflow: {name}
        description: {marker}
        nodes:
          - id: ping
            type: action
            action: x.a
        edges:
          - from: ping
            to: done
        limits:
          max_node_executions: 10
          max_duration: 1h
          max_llm_calls: 5
        """)


def _seed_workflow_db(db: Path, name: str = "wf") -> None:
    """Seed a SQLite workflow store with two revisions of ``name``,
    offline — there is no CLI `put` command, so this goes straight to
    the store the same way the web API's PUT would."""
    import asyncio

    from d3bs.core.workflow.store import WorkflowStore

    async def _do() -> None:
        store = WorkflowStore(db)
        await store.put_workflow(
            name, _valid_workflow_yaml(name, "v1"), created_by="alice", message="init"
        )
        await store.put_workflow(name, _valid_workflow_yaml(name, "v2"), created_by="bob")
        await store.close()

    asyncio.run(_do())


def test_workflow_revisions_list_show_restore(tmp_path: Path) -> None:
    db = tmp_path / "wf.db"
    _seed_workflow_db(db)

    listing = runner.invoke(app, ["workflow", "revisions", "wf", "--db", str(db)])
    assert listing.exit_code == 0
    lines = [line for line in listing.output.splitlines() if line.strip()]
    assert len(lines) == 2
    assert "rev    2" in lines[0] and "bob" in lines[0]
    assert "rev    1" in lines[1] and "alice" in lines[1]

    show = runner.invoke(app, ["workflow", "revision-show", "wf", "1", "--db", str(db)])
    assert show.exit_code == 0
    assert "workflow: wf" in show.output and "description: v1" in show.output

    missing = runner.invoke(app, ["workflow", "revision-show", "wf", "99", "--db", str(db)])
    assert missing.exit_code == 1

    restore = runner.invoke(app, ["workflow", "restore", "wf", "1", "--db", str(db)])
    assert restore.exit_code == 0
    assert "restored wf to rev 1 (new rev 3)" in restore.output

    listing2 = runner.invoke(app, ["workflow", "revisions", "wf", "--db", str(db)])
    lines2 = [line for line in listing2.output.splitlines() if line.strip()]
    assert len(lines2) == 3
    assert "restore of rev 1" in lines2[0]


def test_workflow_revisions_unknown_workflow_exits_1(tmp_path: Path) -> None:
    db = tmp_path / "wf.db"
    result = runner.invoke(app, ["workflow", "revisions", "ghost", "--db", str(db)])
    assert result.exit_code == 1


def test_workflow_restore_invalid_revision_exits_1(tmp_path: Path) -> None:
    """A revision whose yaml no longer parses is refused and nothing
    is written — same contract as the web API's restore 422."""
    import asyncio

    from d3bs.core.workflow.store import WorkflowStore

    db = tmp_path / "wf.db"
    _seed_workflow_db(db)

    async def _corrupt() -> None:
        store = WorkflowStore(db)
        await store._raw_execute(
            "INSERT INTO workflow_revisions"
            " (name, rev, yaml, created_at, created_by, message)"
            " VALUES ('wf', 99, 'not: [valid', datetime('now'), 'test', NULL)"
        )
        await store.close()

    asyncio.run(_corrupt())

    result = runner.invoke(app, ["workflow", "restore", "wf", "99", "--db", str(db)])
    assert result.exit_code == 1
    assert "no longer validates" in result.output
def test_schedules_listing(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    """PR 5.2: `d3bs workflow schedules` lists the `schedule` trigger
    binding projection — name, cron, tz, next/last fire, last run id."""
    import asyncio as _asyncio
    from datetime import UTC as _UTC
    from datetime import datetime as _dt

    from d3bs.core.workflow.store import WorkflowStore

    db = tmp_path / "wf.db"
    empty = runner.invoke(app, ["workflow", "schedules", "--db", str(db)])
    assert empty.exit_code == 0
    assert "no schedule trigger bindings" in empty.output

    async def _seed() -> None:
        store = WorkflowStore(db)
        await store.sync_schedule(
            "cron_wf", cron="0 9 * * *", timezone="UTC",
            now=_dt(2026, 1, 1, tzinfo=_UTC),
        )
        await store.close()

    _asyncio.run(_seed())
    listing = runner.invoke(app, ["workflow", "schedules", "--db", str(db)])
    assert listing.exit_code == 0
    assert "cron_wf" in listing.output
    assert "0 9 * * *" in listing.output
    assert "UTC" in listing.output


def test_resume_unknown_run_exits_1(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    result = runner.invoke(app, ["workflow", "resume", "nope", "--db", str(tmp_path / "wf.db")])
    assert result.exit_code == 1
    assert "unknown run" in result.output


def test_cancel_parked_run_immediately(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path, timer=True)
    db = tmp_path / "wf.db"
    runner.invoke(app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)])
    status = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = status.output.split()[0]

    result = runner.invoke(app, ["workflow", "cancel", run_id, "--db", str(db)])
    assert result.exit_code == 0, result.output
    assert "status: cancelled" in result.output

    detail = runner.invoke(app, ["workflow", "status", run_id, "--db", str(db)])
    assert "cancelled" in detail.output


def test_cancel_running_run_sets_flag_only(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    """No driver is around to notice a bare CLI process's cancel request
    for a row genuinely 'running' — the store call still succeeds and
    reports 'running' (flag set, not yet finalized)."""
    import asyncio as _asyncio

    from d3bs.core.workflow.store import WorkflowStore

    db = tmp_path / "wf.db"

    async def seed() -> None:
        store = WorkflowStore(db)
        await store.create_run(run_id="r1", workflow_name="wf", doc_json="{}", trigger={})
        await store.close()

    _asyncio.run(seed())
    result = runner.invoke(app, ["workflow", "cancel", "r1", "--db", str(db)])
    assert result.exit_code == 0, result.output
    assert "status: running" in result.output


def test_cancel_unknown_run_exits_1(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    result = runner.invoke(app, ["workflow", "cancel", "nope", "--db", str(tmp_path / "wf.db")])
    assert result.exit_code == 1
    assert "unknown run" in result.output


def test_cancel_terminal_run_exits_1(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path)
    db = tmp_path / "wf.db"
    runner.invoke(app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)])
    status = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = status.output.split()[0]

    result = runner.invoke(app, ["workflow", "cancel", run_id, "--db", str(db)])
    assert result.exit_code == 1
    assert "terminal" in result.output


def test_cancel_routes_through_api_when_web_lock_held(
    tmp_path: Path, fake_runtime: ActionRegistry, monkeypatch: pytest.MonkeyPatch
) -> None:
    """H10/Decision 22: with `d3bs web` up, `workflow cancel` must not
    touch the SQLite file as a second writer — it goes through the API
    instead (mocked here; the real HTTP round trip is exercised by the
    API-level tests in test_api_runs.py)."""
    import fcntl

    from d3bs.core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    held = lock_path.open("w")
    fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    called: list[str] = []

    async def fake_cancel_via_api(run_id: str) -> int:
        called.append(run_id)
        typer.echo("status: cancel_requested")
        return 0

    monkeypatch.setattr(cli_mod, "_cancel_via_api", fake_cancel_via_api)
    try:
        result = runner.invoke(
            app, ["workflow", "cancel", "some-run", "--db", str(tmp_path / "wf.db")]
        )
        assert result.exit_code == 0, result.output
        assert called == ["some-run"]
        assert "status: cancel_requested" in result.output
    finally:
        held.close()


# ---------------------------------------------------------------------------
#  workflow input (PR 5.1)
# ---------------------------------------------------------------------------


def test_input_happy_path_resumes_the_run(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_human_doc(tmp_path)
    db = tmp_path / "wf.db"
    result = runner.invoke(app, ["workflow", "run", str(doc), "--db", str(db)])
    assert result.exit_code == 0, result.output
    assert "status: parked" in result.output
    listing = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = listing.output.split()[0]

    status = runner.invoke(app, ["workflow", "status", run_id, "--db", str(db)])
    assert "waiting: gate" in status.output
    assert "choices: approve, reject" in status.output
    assert "prompt: Ship it?" in status.output

    result = runner.invoke(
        app,
        [
            "workflow", "input", run_id,
            "--decision", "approve", "--comment", "lgtm",
            "--db", str(db),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "status: done" in result.output

    detail = runner.invoke(app, ["workflow", "status", run_id, "--db", str(db)])
    assert "done" in detail.output
    assert "gate" in detail.output and "ok" in detail.output


def test_input_choice_validation_rejects_unknown_decision(
    tmp_path: Path, fake_runtime: ActionRegistry
) -> None:
    doc = _write_human_doc(tmp_path)
    db = tmp_path / "wf.db"
    runner.invoke(app, ["workflow", "run", str(doc), "--db", str(db)])
    listing = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = listing.output.split()[0]

    result = runner.invoke(
        app, ["workflow", "input", run_id, "--decision", "bogus", "--db", str(db)]
    )
    assert result.exit_code == 2
    assert "is not one of" in result.output


def test_input_no_waiting_node_exits_1(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    """A run can be `parked` with no human node at all involved (a
    timer) — `workflow input` must refuse distinctly from the
    terminal/not-parked cases."""
    doc = _write_doc(tmp_path, timer=True)
    db = tmp_path / "wf.db"
    runner.invoke(app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)])
    status = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = status.output.split()[0]

    result = runner.invoke(
        app, ["workflow", "input", run_id, "--decision", "approve", "--db", str(db)]
    )
    assert result.exit_code == 1
    assert "has no human node waiting for input" in result.output


def test_input_terminal_run_exits_1(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    doc = _write_doc(tmp_path)
    db = tmp_path / "wf.db"
    runner.invoke(app, ["workflow", "run", str(doc), "--input", "value=1", "--db", str(db)])
    status = runner.invoke(app, ["workflow", "status", "--db", str(db)])
    run_id = status.output.split()[0]

    result = runner.invoke(
        app, ["workflow", "input", run_id, "--decision", "approve", "--db", str(db)]
    )
    assert result.exit_code == 1
    assert "terminal" in result.output


def test_input_routes_through_api_when_web_lock_held(
    tmp_path: Path, fake_runtime: ActionRegistry
) -> None:
    import fcntl

    from d3bs.core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    held = lock_path.open("w")
    fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        result = runner.invoke(
            app,
            [
                "workflow", "input", "some-run",
                "--decision", "approve", "--db", str(tmp_path / "wf.db"),
            ],
        )
        assert result.exit_code == 2
        assert "d3bs web" in result.output
    finally:
        held.close()


def test_watch_bad_interval_exits_2(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    result = runner.invoke(app, ["workflow", "watch", "--interval", "soon", "--db", str(tmp_path / "wf.db")])
    assert result.exit_code == 2


def test_watch_refuses_when_web_lock_held(tmp_path: Path, fake_runtime: ActionRegistry) -> None:
    """H10c: `workflow watch` must take the same web.lock `d3bs web`
    holds — previously it ran unguarded, so a UI-driven `d3bs web`
    process and a foreground `workflow watch` could both resume the
    same parked run."""
    import fcntl

    from d3bs.core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    held = lock_path.open("w")
    fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        result = runner.invoke(
            app, ["workflow", "watch", "--once", "--db", str(tmp_path / "wf.db")]
        )
        assert result.exit_code == 2
        assert "d3bs web" in result.output
    finally:
        held.close()


# ---------------------------------------------------------------------------
#  workflow export
# ---------------------------------------------------------------------------


def test_export_builtin_happy_path(tmp_path: Path) -> None:
    out = tmp_path / "pack"
    result = runner.invoke(app, ["workflow", "export", "ci_babysitter", "--out", str(out)])
    assert result.exit_code == 0, result.output
    assert (out / "runbook.md").is_file()
    assert (out / ".mcp.json").is_file()
    assert "runbook.md" in result.output


def test_export_unknown_workflow_exits_2(tmp_path: Path) -> None:
    result = runner.invoke(
        app, ["workflow", "export", "no_such", "--out", str(tmp_path / "x")]
    )
    assert result.exit_code == 2
    assert "unknown workflow" in result.output


def test_export_nonempty_dir_needs_force(tmp_path: Path) -> None:
    out = tmp_path / "pack"
    out.mkdir()
    (out / "junk.txt").write_text("x")
    result = runner.invoke(app, ["workflow", "export", "ci_babysitter", "--out", str(out)])
    assert result.exit_code == 2
    assert "not empty" in result.output
    result = runner.invoke(
        app, ["workflow", "export", "ci_babysitter", "--out", str(out), "--force"]
    )
    assert result.exit_code == 0


def test_export_format_claude_only(tmp_path: Path) -> None:
    out = tmp_path / "pack"
    result = runner.invoke(
        app, ["workflow", "export", "ci_babysitter", "--out", str(out), "--format", "claude"]
    )
    assert result.exit_code == 0
    assert (out / ".mcp.json").is_file()
    assert not (out / "mcp.generic.json").exists()

    bad = runner.invoke(
        app, ["workflow", "export", "ci_babysitter", "--out", str(tmp_path / "y"), "--format", "nope"]
    )
    assert bad.exit_code == 2


def test_export_comma_formats(tmp_path: Path) -> None:
    out = tmp_path / "multi"
    result = runner.invoke(
        app,
        ["workflow", "export", "ci_babysitter", "--out", str(out),
         "--format", "claude,codex,gemini"],
    )
    assert result.exit_code == 0
    assert (out / "AGENTS.md").exists()
    assert (out / ".gemini" / "settings.json").exists()
    assert not (out / "mcp.generic.json").exists()  # generic not requested


def test_export_both_alias(tmp_path: Path) -> None:
    out = tmp_path / "both"
    result = runner.invoke(
        app, ["workflow", "export", "ci_babysitter", "--out", str(out), "--format", "both"]
    )
    assert result.exit_code == 0
    names = {p.name for p in out.iterdir()}
    assert ".mcp.json" in names and "mcp.generic.json" in names
    assert "AGENTS.md" not in names  # 'both' = default pair only


def test_export_bogus_format_exits_2(tmp_path: Path) -> None:
    result = runner.invoke(
        app,
        ["workflow", "export", "ci_babysitter", "--out", str(tmp_path / "x"),
         "--format", "claude,jenkins"],
    )
    assert result.exit_code == 2
    assert "jenkins" in result.output or "must be from" in result.output
