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


# ---------------------------------------------------------------------------
#  Pinned workspace root (C1)
# ---------------------------------------------------------------------------


def test_workspace_inside_root_accepted(tmp_path: Path) -> None:
    root = tmp_path / "root"
    sub = root / "sub"
    sub.mkdir(parents=True)
    ws = HostWorkspace(sub, root=root)
    assert ws.workspace_path() == str(sub.resolve())


def test_workspace_equal_to_root_accepted(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    ws = HostWorkspace(root, root=root)
    assert ws.workspace_path() == str(root.resolve())


def test_workspace_outside_root_rejected(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(ValueError, match="outside the pinned root"):
        HostWorkspace(outside, root=root)


def test_workspace_symlink_escape_rejected(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    escape = root / "escape"
    escape.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="outside the pinned root"):
        HostWorkspace(escape, root=root)


def test_no_root_pin_is_unrestricted(tmp_path: Path) -> None:
    """Direct callers (e.g. other tests) may omit root for an
    unrestricted instance; only the sidecar's pinned root is enforced."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    HostWorkspace(elsewhere)  # does not raise


# ---------------------------------------------------------------------------
#  Environment allowlist (C1)
# ---------------------------------------------------------------------------


async def test_env_allowlist_excludes_dangerous_vars(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LD_PRELOAD", "/tmp/evil.so")
    monkeypatch.setenv("GIT_SSH_COMMAND", "evil-ssh-wrapper")
    monkeypatch.setenv("GIT_PROXY_COMMAND", "evil-proxy")
    monkeypatch.setenv("GIT_EXTERNAL_DIFF", "evil-diff")
    monkeypatch.setenv("DYLD_INSERT_LIBRARIES", "/tmp/evil.dylib")
    monkeypatch.setenv("GITLAB_TOKEN", "fake-x-secret-0123456789")
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("printenv")
    for leaked in (
        "LD_PRELOAD",
        "GIT_SSH_COMMAND",
        "GIT_PROXY_COMMAND",
        "GIT_EXTERNAL_DIFF",
        "DYLD_INSERT_LIBRARIES",
        "GITLAB_TOKEN",
        "fake-x-secret-0123456789",
    ):
        assert leaked not in result.stdout
    assert "GIT_TERMINAL_PROMPT=0" in result.stdout
    assert "GIT_CONFIG_NOSYSTEM=1" in result.stdout


async def test_env_allowlist_keeps_path_and_home(tmp_path: Path) -> None:
    ws = HostWorkspace(tmp_path)
    result = await ws.exec("printenv PATH HOME")
    assert result.ok
    assert result.stdout.strip()
