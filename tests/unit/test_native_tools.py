"""Generic-driver native toolbox: file ops, guard containment, Bash, run_tests."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from d3bs.core.drivers.native_tools import (
    NativeToolbox,
    check_workspace_containment,
)
from d3bs.core.sandbox import ExecResult


class FakeSandbox:
    def __init__(self, exec_map: dict[str, ExecResult] | None = None) -> None:
        self.cmds: list[str] = []
        self.exec_map = exec_map or {}
        self._ws = "/tmp/fake-ws"

    def workspace_path(self) -> str:
        return self._ws

    async def exec(self, command: str, timeout: float = 60.0, env: Any = None) -> ExecResult:
        self.cmds.append(command)
        for pattern, result in self.exec_map.items():
            if pattern in command:
                return result
        return ExecResult(0, "ok-out", "")


def _toolbox(tmp_path: Path, sandbox: FakeSandbox | None = None, **kw: Any) -> NativeToolbox:
    return NativeToolbox(workspace=str(tmp_path), sandbox=sandbox, **kw)


# ---------------------------------------------------------------------------
#  Guard (ported hook semantics)
# ---------------------------------------------------------------------------


def test_guard_denies_read_write_edit_without_path(tmp_path: Path) -> None:
    for tool in ("Read", "Write", "Edit"):
        reason = check_workspace_containment(tool, {}, str(tmp_path))
        assert reason is not None and "without a recognisable" in reason
    # Glob/Grep exempt: default to cwd = workspace
    assert check_workspace_containment("Grep", {}, str(tmp_path)) is None
    assert check_workspace_containment("Glob", {}, str(tmp_path)) is None


def test_guard_denies_escape_absolute_and_relative(tmp_path: Path) -> None:
    reason = check_workspace_containment("Read", {"file_path": "/etc/passwd"}, str(tmp_path))
    assert reason is not None and "outside the sandbox workspace" in reason
    reason = check_workspace_containment("Read", {"file_path": "../../etc/passwd"}, str(tmp_path))
    assert reason is not None and "outside the sandbox workspace" in reason


def test_guard_denies_symlink_escape(tmp_path: Path) -> None:
    outside = tmp_path.parent / "outside-secret.txt"
    outside.write_text("secret")
    link = tmp_path / "innocent.txt"
    os.symlink(outside, link)
    reason = check_workspace_containment("Read", {"file_path": "innocent.txt"}, str(tmp_path))
    assert reason is not None and "outside the sandbox workspace" in reason


def test_guard_allows_workspace_paths_relative_joins_workspace(tmp_path: Path) -> None:
    (tmp_path / "sub").mkdir()
    assert check_workspace_containment("Read", {"file_path": "sub/x.py"}, str(tmp_path)) is None
    assert (
        check_workspace_containment("Write", {"file_path": str(tmp_path / "y.py")}, str(tmp_path))
        is None
    )


async def test_execute_applies_guard(tmp_path: Path) -> None:
    tb = _toolbox(tmp_path)
    out = await tb.execute("Read", {"file_path": "/etc/passwd"})
    assert out.startswith("Error:") and "outside the sandbox workspace" in out


# ---------------------------------------------------------------------------
#  File tools
# ---------------------------------------------------------------------------


async def test_read_write_edit_round_trip(tmp_path: Path) -> None:
    tb = _toolbox(tmp_path)
    out = await tb.execute("Write", {"file_path": "pkg/mod.py", "content": "x = 1\ny = 2\n"})
    assert out.startswith("Wrote 12 bytes")

    out = await tb.execute("Read", {"file_path": "pkg/mod.py"})
    assert out == "x = 1\ny = 2\n"

    out = await tb.execute("Edit", {"file_path": "pkg/mod.py", "old_string": "x = 1", "new_string": "x = 42"})
    assert out.startswith("Edited")
    assert (tmp_path / "pkg/mod.py").read_text() == "x = 42\ny = 2\n"


async def test_read_offset_limit_and_missing(tmp_path: Path) -> None:
    (tmp_path / "f.txt").write_text("a\nb\nc\nd\n")
    tb = _toolbox(tmp_path)
    assert await tb.execute("Read", {"file_path": "f.txt", "offset": 2, "limit": 2}) == "b\nc\n"
    out = await tb.execute("Read", {"file_path": "ghost.txt"})
    assert out.startswith("Error: file not found")


async def test_edit_uniqueness_rules(tmp_path: Path) -> None:
    (tmp_path / "f.txt").write_text("dup dup\n")
    tb = _toolbox(tmp_path)
    out = await tb.execute("Edit", {"file_path": "f.txt", "old_string": "dup", "new_string": "x"})
    assert "not unique" in out and "2 matches" in out
    out = await tb.execute(
        "Edit", {"file_path": "f.txt", "old_string": "dup", "new_string": "x", "replace_all": True}
    )
    assert "2 replacements" in out
    assert (tmp_path / "f.txt").read_text() == "x x\n"
    out = await tb.execute("Edit", {"file_path": "f.txt", "old_string": "zzz", "new_string": "q"})
    assert "not found" in out


async def test_glob_and_grep(tmp_path: Path) -> None:
    (tmp_path / "src").mkdir()
    (tmp_path / "src/a.py").write_text("def alpha():\n    return 1\n")
    (tmp_path / "src/b.py").write_text("def beta():\n    return 2\n")
    (tmp_path / "bin.dat").write_bytes(b"\x00\x01\x02")
    tb = _toolbox(tmp_path)

    out = await tb.execute("Glob", {"pattern": "src/*.py"})
    assert out == "src/a.py\nsrc/b.py"

    out = await tb.execute("Grep", {"pattern": r"def \w+"})
    assert "src/a.py:1:def alpha():" in out
    assert "src/b.py:1:def beta():" in out
    assert "bin.dat" not in out  # binary skipped

    out = await tb.execute("Grep", {"pattern": "beta", "path": "src/b.py"})
    assert out == "src/b.py:1:def beta():"

    assert await tb.execute("Grep", {"pattern": "nomatch-xyz"}) == "(no matches)"
    out = await tb.execute("Grep", {"pattern": "("})
    assert out.startswith("Error: invalid regex")


# ---------------------------------------------------------------------------
#  Bash + run_tests
# ---------------------------------------------------------------------------


async def test_bash_runs_in_sandbox(tmp_path: Path) -> None:
    sandbox = FakeSandbox({"fail": ExecResult(2, "out", "boom")})
    tb = _toolbox(tmp_path, sandbox=sandbox, exec_timeout=77.0)
    out = json.loads(await tb.execute("Bash", {"command": "echo hi"}))
    assert out == {"exit_code": 0, "stdout_tail": "ok-out", "stderr_tail": ""}
    assert sandbox.cmds == ["echo hi"]

    out = json.loads(await tb.execute("Bash", {"command": "fail now"}))
    assert out["exit_code"] == 2 and out["stderr_tail"] == "boom"


async def test_bash_without_sandbox_or_command(tmp_path: Path) -> None:
    tb = _toolbox(tmp_path)
    assert (await tb.execute("Bash", {"command": "x"})).startswith("Error: Bash unavailable")
    tb2 = _toolbox(tmp_path, sandbox=FakeSandbox())
    assert (await tb2.execute("Bash", {"command": ""})).startswith("Error: Bash command")


async def test_run_tests_seeded_cache_and_allowlist(tmp_path: Path) -> None:
    sandbox = FakeSandbox({"pytest": ExecResult(0, "3 passed", "")})
    tb = _toolbox(tmp_path, sandbox=sandbox, preferred_test_command="pytest -q")
    out = json.loads(await tb.execute_run_tests({"command": ""}))
    assert out["passed"] is True and out["command"] == "pytest -q"
    # seeded cache: no `ls` detection round-trip happened
    assert all("ls " not in c for c in sandbox.cmds)

    out = await tb.execute_run_tests({"command": "rm -rf /"})
    assert "only accepts recognised test-runner commands" in out


async def test_unknown_tool_and_exception_surface_as_text(tmp_path: Path) -> None:
    tb = _toolbox(tmp_path)
    assert (await tb.execute("Teleport", {})).startswith("Error: unknown native tool")
