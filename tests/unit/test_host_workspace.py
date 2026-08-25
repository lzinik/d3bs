"""HostWorkspace: host exec semantics, timeout, non-destructive destroy."""

from __future__ import annotations

from pathlib import Path

import pytest

from d3bs.runtime.host_workspace import HostWorkspace


async def test_exec_runs_in_bound_directory(tmp_path: Path) -> None:
    (tmp_path / "hello.txt").write_text("hi")
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("ls && pwd")
    assert result.ok
    assert "hello.txt" in result.stdout
    assert str(tmp_path.resolve()) in result.stdout


async def test_exec_captures_exit_code_and_stderr(tmp_path: Path) -> None:
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("echo oops >&2; exit 3")
    assert result.exit_code == 3
    assert "oops" in result.stderr


async def test_timeout_kills_and_reports_124(tmp_path: Path) -> None:
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("sleep 5", timeout=0.2)
    assert result.exit_code == 124
    assert "timeout after 0.2s" in result.stderr


def test_missing_directory_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not an existing directory"):
        HostWorkspace(tmp_path / "ghost")


async def test_destroy_preserves_files(tmp_path: Path) -> None:
    precious = tmp_path / "precious.txt"
    precious.write_text("do not delete")
    ws = HostWorkspace(tmp_path)
    assert ws.container_id == "host-workspace"
    await ws.destroy()
    assert ws.container_id is None
    assert precious.read_text() == "do not delete"


async def test_git_terminal_prompt_forced_off(tmp_path: Path) -> None:
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("printenv GIT_TERMINAL_PROMPT")
    assert result.stdout.strip() == "0"


async def test_user_env_passes_through(tmp_path: Path) -> None:
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("printenv MY_EXTRA", env={"MY_EXTRA": "yes"})
    assert result.stdout.strip() == "yes"
