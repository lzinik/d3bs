"""`d3bs legacy ...` group + hidden top-level aliases (Phase 3.1 — legacy
freeze, decision #2, plan §5).

Coverage:
  - `d3bs legacy --help` lists every moved command.
  - `d3bs --help` lists `legacy` LAST and does not list the moved
    commands/groups (`solve`, `comments`, `pipelines`, `run`, `agent`,
    `daemon`) — they still work, just hidden.
  - Every moved command — invoked either as `d3bs legacy <cmd>` or via
    its old top-level alias — prints the deprecation notice to stderr
    exactly once.
"""

from __future__ import annotations

import re
from typing import Any

import pytest
import typer
from typer.testing import CliRunner

from d3bs.cli import _LEGACY_DEPRECATION_MSG, app
from d3bs.core.config import ConfigError

runner = CliRunner()

# See test_cli_daemon_web.py: force a wide, colorless terminal so --help
# text is stable across CI's narrow/non-tty runner and a wide local one.
_HELP_ENV = {"COLUMNS": "200", "NO_COLOR": "1", "TERM": "dumb", "TTY_COMPATIBLE": "0"}


@pytest.fixture(autouse=True)
def _no_forced_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    """Typer computes `rich_utils.FORCE_TERMINAL` ONCE at import time
    (True when GITHUB_ACTIONS / FORCE_COLOR / PY_COLORS is set) and passes
    it to rich as `force_terminal`. With `TERM=dumb` in _HELP_ENV, rich
    then reports a fixed 80x25 size and ignores COLUMNS, so on a GitHub
    runner the commands panel is rendered at 80 columns and long help
    strings are cut — the per-invoke env above cannot undo an import-time
    decision. Reset the flag so rich falls back to the (non-tty) runner
    stream and honours COLUMNS everywhere."""
    import typer.rich_utils

    monkeypatch.setattr(typer.rich_utils, "FORCE_TERMINAL", None)
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


def _resolve_command(*path: str) -> Any:
    """Resolve a (possibly nested) Typer command — see test_cli_daemon_web.py
    for why this duck-types on `.commands` rather than using --help text or
    an isinstance check against click.Group."""
    cmd: Any = typer.main.get_command(app)
    for name in path:
        cmd = cmd.commands[name]
    return cmd


def _raise_config_error(*_a: Any, **_kw: Any) -> Any:
    raise ConfigError("no config in this test")


def _underlying(cmd: Any) -> Any:
    """The real function a Click/Typer command wraps.

    Typer builds a fresh thin wrapper function per `.command()`
    registration, so two registrations of the *same* function object
    (our alias pattern) produce callbacks that are `==` in behavior but
    not `is` the same object. `__wrapped__` (set by `functools.wraps`)
    points back to the shared original — compare that instead.
    """
    return getattr(cmd.callback, "__wrapped__", cmd.callback)


# ---------------------------------------------------------------------------
#  Top-level `--help`: legacy lists last; moved names are hidden
# ---------------------------------------------------------------------------


# 80 is the width Rich falls back to with no terminal attached (CI, a
# pipe) and the one most terminals still default to, so the note has to
# survive there — not only on a wide developer terminal. Asserting only
# at 200 hid a real truncation: the row came out "... removed in" with
# the version cut off for anyone at 80 columns.
@pytest.mark.parametrize("columns", ["80", "200"])
def test_top_level_help_lists_legacy_last_with_deprecation_note(columns: str) -> None:
    result = runner.invoke(app, ["--help"], env={**_HELP_ENV, "COLUMNS": columns})
    assert result.exit_code == 0

    # "legacy" must be the last VISIBLE command in the rendered panel.
    # `list_commands` returns Click's actual render order (registration
    # order, not alphabetical — see cli.py's comment on the final
    # `app.add_typer(legacy_app, ...)` call); filter to what --help would
    # actually show, i.e. skip hidden commands, exactly as Click's own
    # help formatter does.
    root = typer.main.get_command(app)
    ctx = typer.Context(root)
    visible = [
        name
        for name in root.list_commands(ctx)
        if not root.get_command(ctx, name).hidden
    ]
    assert visible, "no visible top-level commands found"
    assert visible[-1] == "legacy", f"expected legacy last, got order: {visible}"

    # The rendered `--help` panel truncates each row's help text with an
    # ellipsis once the terminal is narrow (Rich reads $TERMINAL_WIDTH,
    # which is what GitHub Actions' runner renders at — 80 columns — even
    # though `_HELP_ENV` asks for COLUMNS=200). That truncation silently
    # ate the "(deprecated, removed in v0.3)" note in CI while this test
    # kept passing locally on a wide terminal. Assert against the note's
    # actual source instead: the `legacy_app` Typer group's registered
    # `help=` text (see `legacy.py`), which the rendered panel is built
    # from but which is independent of render width.
    legacy_cmd = root.get_command(ctx, "legacy")
    assert legacy_cmd is not None and legacy_cmd.help is not None
    assert "(deprecated, removed in v0.3)" in legacy_cmd.help


@pytest.mark.parametrize(
    "hidden_name", ["solve", "comments", "pipelines", "run", "agent", "daemon"]
)
def test_top_level_help_does_not_list_moved_commands(hidden_name: str) -> None:
    result = runner.invoke(app, ["--help"], env=_HELP_ENV)
    assert result.exit_code == 0
    output = _strip_ansi(result.output)
    # A bare-word match at the start of a commands-panel row; avoids false
    # positives from the word appearing inside another command's help text.
    assert not re.search(rf"^\s{{1}}{hidden_name}\s", output, flags=re.MULTILINE), (
        f"{hidden_name!r} should be hidden from top-level --help, found in:\n{output}"
    )


def test_legacy_help_lists_every_moved_command() -> None:
    result = runner.invoke(app, ["legacy", "--help"], env=_HELP_ENV)
    assert result.exit_code == 0
    output = _strip_ansi(result.output)
    for name in ("solve", "comments", "pipelines", "run", "agent", "daemon"):
        assert name in output, f"{name!r} missing from `d3bs legacy --help`:\n{output}"


# ---------------------------------------------------------------------------
#  The moved commands and their old-name aliases still resolve as real
#  Click commands (registered on both parents, same underlying function).
# ---------------------------------------------------------------------------


def test_solve_alias_and_legacy_solve_are_the_same_function() -> None:
    alias_cmd = _resolve_command("solve")
    legacy_cmd = _resolve_command("legacy", "solve")
    assert _underlying(alias_cmd) is _underlying(legacy_cmd)


def test_agent_run_alias_and_legacy_agent_run_are_the_same_function() -> None:
    alias_cmd = _resolve_command("agent", "run")
    legacy_cmd = _resolve_command("legacy", "agent", "run")
    assert _underlying(alias_cmd) is _underlying(legacy_cmd)


def test_daemon_start_alias_and_legacy_daemon_start_are_the_same_function() -> None:
    alias_cmd = _resolve_command("daemon", "start")
    legacy_cmd = _resolve_command("legacy", "daemon", "start")
    assert _underlying(alias_cmd) is _underlying(legacy_cmd)


# ---------------------------------------------------------------------------
#  Deprecation notice: prints to stderr exactly once, from every entry
#  point (canonical `d3bs legacy <cmd>` and the old top-level alias),
#  regardless of how the command itself ultimately fails/succeeds.
# ---------------------------------------------------------------------------


def test_pipelines_alias_prints_notice_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """`pipelines` needs no config/network, so this exercises a full,
    successful run rather than short-circuiting on a config error."""
    result = runner.invoke(app, ["pipelines"])
    assert result.exit_code == 0
    assert result.stderr.count(_LEGACY_DEPRECATION_MSG) == 1
    assert "solve_ticket" in result.stdout  # the command's real output ran


def test_legacy_pipelines_prints_notice_once() -> None:
    result = runner.invoke(app, ["legacy", "pipelines"])
    assert result.exit_code == 0
    assert result.stderr.count(_LEGACY_DEPRECATION_MSG) == 1


@pytest.mark.parametrize(
    "invocation",
    [
        ["solve", "PROJ-1", "--repo", "team/app"],
        ["legacy", "solve", "PROJ-1", "--repo", "team/app"],
        ["comments", "42", "--repo", "team/app"],
        ["legacy", "comments", "42", "--repo", "team/app"],
        ["run", "analyze", "PROJ-1", "--repo", "team/app"],
        ["legacy", "run", "analyze", "PROJ-1", "--repo", "team/app"],
        ["agent", "run", "ticket_reader", "--repo", "team/app"],
        ["legacy", "agent", "run", "ticket_reader", "--repo", "team/app"],
    ],
    ids=lambda v: " ".join(v),
)
def test_notice_prints_exactly_once_from_every_entry_point(
    monkeypatch: pytest.MonkeyPatch, invocation: list[str]
) -> None:
    # Every moved command's very first statement is `_legacy_notice()`,
    # followed by `resolve_config(...)`. Forcing that to raise makes each
    # invocation fail fast and deterministically without touching the
    # network, the OS keyring, or a sandbox — while still proving the
    # notice fired exactly once ahead of the failure.
    # solve/comments/pipelines/run/agent-run/daemon-start all live in
    # `d3bs.cli.legacy` (PR 3.2 split `cli.py` into a package) and look
    # up `resolve_config` in THAT module's globals, not the package
    # root's — patch it there.
    import d3bs.cli.legacy as cli_mod

    monkeypatch.setattr(cli_mod, "resolve_config", _raise_config_error)
    result = runner.invoke(app, invocation)
    assert result.stderr.count(_LEGACY_DEPRECATION_MSG) == 1, result.stderr
    assert result.exit_code == 2, (result.exit_code, result.stderr)


def test_daemon_start_and_legacy_daemon_start_notice_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # solve/comments/pipelines/run/agent-run/daemon-start all live in
    # `d3bs.cli.legacy` (PR 3.2 split `cli.py` into a package) and look
    # up `resolve_config` in THAT module's globals, not the package
    # root's — patch it there.
    import d3bs.cli.legacy as cli_mod

    monkeypatch.setattr(cli_mod, "resolve_config", _raise_config_error)
    for invocation in (["daemon", "start"], ["legacy", "daemon", "start"]):
        result = runner.invoke(app, invocation)
        assert result.stderr.count(_LEGACY_DEPRECATION_MSG) == 1, result.stderr
        assert result.exit_code == 2, (result.exit_code, result.stderr)


def test_daemon_status_and_legacy_daemon_status_notice_once() -> None:
    # `daemon status` takes no config; it tries to reach a local daemon
    # over HTTP and fails fast (connection refused) — the notice must
    # still fire exactly once ahead of that failure.
    for invocation in (
        ["daemon", "status", "--port", "1"],
        ["legacy", "daemon", "status", "--port", "1"],
    ):
        result = runner.invoke(app, invocation)
        assert result.stderr.count(_LEGACY_DEPRECATION_MSG) == 1, result.stderr
        assert result.exit_code == 1, (result.exit_code, result.stderr)
