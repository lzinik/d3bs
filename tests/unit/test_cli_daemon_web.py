"""`d3bs daemon start` bind default and `d3bs web` token-echo behavior.

Regression coverage for M21 (daemon default bind changed from 0.0.0.0 to
127.0.0.1) and L6 (the web bearer token is no longer echoed to stdout on
every start — only on first generation or with --show-token).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import typer
from typer.testing import CliRunner

from d3bs.cli import _web_token_lines, app

runner = CliRunner()

# CI runs pytest with a narrow/non-tty terminal, which makes rich/click wrap
# (and sometimes split mid-token) --help text differently than a wide local
# terminal. Force a wide, colorless, dumb terminal so --help text is stable,
# and strip any ANSI that leaks through anyway.
_HELP_ENV = {"COLUMNS": "200", "NO_COLOR": "1", "TERM": "dumb"}
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


def _resolve_command(*path: str) -> Any:
    """Resolve a (possibly nested) Typer command to its underlying command.

    Traverses via `.commands` (a name -> command dict) rather than
    `click.Group.get_command` / `isinstance(cmd, click.Group)`: this typer
    version vendors its own click fork (`typer._click`), whose Group/Command
    classes do NOT subclass the real installed `click.core.Group`/`Command`,
    so an isinstance check against the real `click` package silently fails
    (every command looks like "not a group"). Duck-typing on `.commands`
    sidesteps that entirely, and also bypasses --help text rendering (and
    therefore terminal-width/ANSI wrapping) completely.
    """
    cmd: Any = typer.main.get_command(app)
    for name in path:
        cmd = cmd.commands[name]
    return cmd


def _option_names(cmd: Any) -> set[str]:
    names: set[str] = set()
    for param in cmd.params:
        opts = getattr(param, "opts", None)
        if not opts:
            continue
        names.update(opts)
        names.update(getattr(param, "secondary_opts", None) or [])
    return names


def test_daemon_start_help_shows_loopback_default() -> None:
    result = runner.invoke(app, ["daemon", "start", "--help"], env=_HELP_ENV)
    assert result.exit_code == 0
    output = _strip_ansi(result.output)
    # The default value itself must be loopback, not the wildcard bind.
    assert "127.0.0.1" in output

    # Robust check, independent of --help text/wrapping entirely: the
    # option's actual registered default.
    cmd = _resolve_command("daemon", "start")
    host_param = next(p for p in cmd.params if "--host" in getattr(p, "opts", []))
    assert host_param.default == "127.0.0.1"


def test_web_command_has_show_token_flag() -> None:
    # Introspect the command's parameters rather than parsing --help text:
    # at CI's narrower terminal width, rich/click can wrap an option name
    # across lines (or split it with ANSI codes), which broke a prior
    # version of this test that did `assert "--show-token" in result.output`.
    cmd = _resolve_command("web")
    assert "--show-token" in _option_names(cmd)

    # --help should still run cleanly (smoke check), without asserting on
    # exact wrapped/styled text.
    result = runner.invoke(app, ["web", "--help"], env=_HELP_ENV)
    assert result.exit_code == 0


def test_web_token_lines_hides_value_by_default(tmp_path: Path) -> None:
    """On a normal (non-first) start, the token value must not appear."""
    lines = _web_token_lines(
        token="s3cr3t-token-value",
        token_file=tmp_path / "web_token",
        show_token=False,
        token_existed=True,
    )
    assert not any("s3cr3t-token-value" in line for line in lines)
    assert any(str(tmp_path / "web_token") in line for line in lines)
    assert any("--show-token" in line for line in lines)


def test_web_token_lines_shows_value_on_first_run(tmp_path: Path) -> None:
    """First-run UX: the token wasn't on disk yet, so print it once."""
    lines = _web_token_lines(
        token="s3cr3t-token-value",
        token_file=tmp_path / "web_token",
        show_token=False,
        token_existed=False,
    )
    assert any("s3cr3t-token-value" in line for line in lines)


def test_web_token_lines_shows_value_with_show_token_flag(tmp_path: Path) -> None:
    lines = _web_token_lines(
        token="s3cr3t-token-value",
        token_file=tmp_path / "web_token",
        show_token=True,
        token_existed=True,
    )
    assert any("s3cr3t-token-value" in line for line in lines)
