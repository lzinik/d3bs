"""`d3bs daemon start` bind default and `d3bs web` token-echo behavior.

Regression coverage for M21 (daemon default bind changed from 0.0.0.0 to
127.0.0.1) and L6 (the web bearer token is no longer echoed to stdout on
every start — only on first generation or with --show-token).
"""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from d3bs.cli import _web_token_lines, app

runner = CliRunner()


def test_daemon_start_help_shows_loopback_default() -> None:
    result = runner.invoke(app, ["daemon", "start", "--help"])
    assert result.exit_code == 0
    # The default value itself must be loopback, not the wildcard bind.
    assert "[default: 127.0.0.1]" in result.output


def test_web_help_shows_show_token_flag() -> None:
    result = runner.invoke(app, ["web", "--help"])
    assert result.exit_code == 0
    assert "--show-token" in result.output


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
