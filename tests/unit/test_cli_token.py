"""`d3bs token create|list|revoke` (PR 5.6) — works offline against the
token sqlite file, no `d3bs web` process required."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from d3bs.cli import app

runner = CliRunner()

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


@pytest.fixture(autouse=True)
def _state_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("D3BS_STATE_DIR", str(tmp_path / "state"))


def test_create_prints_token_once() -> None:
    result = runner.invoke(app, ["token", "create", "ci"])
    assert result.exit_code == 0
    output = _strip_ansi(result.output)
    assert "d3bsw_" in output
    assert "ci" in output


def test_create_duplicate_label_fails() -> None:
    runner.invoke(app, ["token", "create", "ci"])
    result = runner.invoke(app, ["token", "create", "ci"])
    assert result.exit_code == 1
    assert "already exists" in _strip_ansi(result.output)


def test_create_invalid_label_fails() -> None:
    result = runner.invoke(app, ["token", "create", "bad/label"])
    assert result.exit_code == 1
    assert "invalid label" in _strip_ansi(result.output)


def test_list_empty() -> None:
    result = runner.invoke(app, ["token", "list"])
    assert result.exit_code == 0
    assert "no named tokens" in _strip_ansi(result.output)


def test_list_shows_label_no_secret() -> None:
    create = runner.invoke(app, ["token", "create", "ci"])
    token_value = next(
        line for line in create.output.splitlines() if line.startswith("token:")
    ).split("token: ", 1)[1].strip()

    result = runner.invoke(app, ["token", "list"])
    output = _strip_ansi(result.output)
    assert "ci" in output
    assert "active" in output
    assert token_value not in output


def test_revoke_by_label_then_list_shows_revoked() -> None:
    runner.invoke(app, ["token", "create", "ci"])
    revoke = runner.invoke(app, ["token", "revoke", "ci"])
    assert revoke.exit_code == 0
    assert "revoked" in _strip_ansi(revoke.output)

    result = runner.invoke(app, ["token", "list"])
    assert "revoked" in _strip_ansi(result.output)


def test_revoke_by_id() -> None:
    create = runner.invoke(app, ["token", "create", "laptop"])
    token_id = next(
        line for line in create.output.splitlines() if line.startswith("id:")
    ).split()[1]

    result = runner.invoke(app, ["token", "revoke", token_id])
    assert result.exit_code == 0


def test_revoke_unknown_fails() -> None:
    result = runner.invoke(app, ["token", "revoke", "no-such-token"])
    assert result.exit_code == 1
    assert "no active token matching" in _strip_ansi(result.output)
