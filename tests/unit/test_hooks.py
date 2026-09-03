"""Phase 0.4 (H2): `.git/` is denied to agents by both file-tool guards.

`guard_file_tools_to_workspace` (SDK driver, `core/hooks.py`) and
`check_workspace_containment` (generic driver, `core/drivers/native_tools.py`)
are two independent implementations of the same workspace-containment
policy. Before this change both allowed any path under the workspace,
including `.git/` — which meant an agent could rewrite `.git/config` (to
redirect the push target or add a credential-stealing `insteadOf`/`include`)
or drop a `.git/hooks/pre-push` that runs on the HOST, with the PAT in its
environment, the next time `GitLabClient.push_branch` runs (H2).

These tests exercise both guards against the same directory layout so a
regression in either one is caught.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from d3bs.core.drivers.native_tools import check_workspace_containment
from d3bs.core.hooks import guard_file_tools_to_workspace, route_bash_to_sandbox
from d3bs.core.sandbox import ExecResult, Sandbox


class _FakeSandbox:
    def __init__(self, workspace: str) -> None:
        self._workspace = workspace

    def workspace_path(self) -> str:
        return self._workspace


def _make_workspace(tmp_path: Path) -> Path:
    ws = tmp_path / "workspace"
    (ws / ".git" / "hooks").mkdir(parents=True)
    (ws / ".git" / "config").write_text("[core]\n\trepositoryformatversion = 0\n")
    (ws / ".git" / "hooks" / "pre-push").write_text("#!/bin/sh\necho pwned\n")
    (ws / "sub" / ".git").mkdir(parents=True)
    (ws / "sub" / ".git" / "x").write_text("nested repo config")
    (ws / "src").mkdir()
    (ws / "src" / "a.py").write_text("print('hi')\n")
    return ws


# ===========================================================================
#  guard_file_tools_to_workspace (SDK driver hook)
# ===========================================================================


@pytest.mark.parametrize(
    "target",
    [".git/config", ".git/hooks/pre-push", "sub/.git/x"],
)
async def test_guard_denies_git_internals(tmp_path: Path, target: str) -> None:
    ws = _make_workspace(tmp_path)
    hook = guard_file_tools_to_workspace(_FakeSandbox(str(ws)))

    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": target}},
        "tool-id",
        None,
    )
    spec = out["hookSpecificOutput"]
    assert spec["permissionDecision"] == "deny"
    assert ".git internals" in spec["permissionDecisionReason"]


async def test_guard_denies_git_internals_for_write_too(tmp_path: Path) -> None:
    ws = _make_workspace(tmp_path)
    hook = guard_file_tools_to_workspace(_FakeSandbox(str(ws)))

    out = await hook(
        {
            "tool_name": "Write",
            "tool_input": {"file_path": ".git/hooks/pre-push", "content": "evil"},
        },
        "tool-id",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_guard_denies_git_internals_via_absolute_path(tmp_path: Path) -> None:
    ws = _make_workspace(tmp_path)
    hook = guard_file_tools_to_workspace(_FakeSandbox(str(ws)))

    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": str(ws / ".git" / "config")}},
        "tool-id",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_guard_allows_normal_workspace_file(tmp_path: Path) -> None:
    ws = _make_workspace(tmp_path)
    hook = guard_file_tools_to_workspace(_FakeSandbox(str(ws)))

    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": "src/a.py"}},
        "tool-id",
        None,
    )
    assert out == {}


# ===========================================================================
#  check_workspace_containment (generic driver's native-tool port)
# ===========================================================================


@pytest.mark.parametrize(
    "target",
    [".git/config", ".git/hooks/pre-push", "sub/.git/x"],
)
def test_native_containment_denies_git_internals(tmp_path: Path, target: str) -> None:
    ws = _make_workspace(tmp_path)
    deny = check_workspace_containment("Read", {"file_path": target}, str(ws))
    assert deny is not None
    assert ".git internals" in deny


def test_native_containment_denies_git_internals_absolute(tmp_path: Path) -> None:
    ws = _make_workspace(tmp_path)
    deny = check_workspace_containment(
        "Write", {"file_path": str(ws / ".git" / "config")}, str(ws)
    )
    assert deny is not None
    assert ".git internals" in deny


def test_native_containment_allows_normal_workspace_file(tmp_path: Path) -> None:
    ws = _make_workspace(tmp_path)
    deny = check_workspace_containment("Read", {"file_path": "src/a.py"}, str(ws))
    assert deny is None


# ===========================================================================
#  S9 (round-2 audit) — hook hardening: reject non-string/None Bash
#  commands outright, and require a recognisable target path before
#  letting a file tool through (Grep with no `path` is the one legitimate
#  no-target case — it falls back to cwd).
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


class _HooksStub(Sandbox):
    async def start(self) -> str:
        return "cid"

    async def exec(self, command, timeout=60.0, env=None):
        return ExecResult(0, "", "")

    def workspace_path(self) -> str:
        return "/tmp/ws"

    @property
    def container_id(self) -> str | None:
        return "abcdef123456"

    async def destroy(self) -> None:
        pass


async def test_s9a_bash_hook_denies_non_string_command() -> None:
    hook = route_bash_to_sandbox(_HooksStub())
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": ["rm", "-rf", "/"]}},
        "tid",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert "must be a string" in out["hookSpecificOutput"]["permissionDecisionReason"]


async def test_s9a_bash_hook_denies_none_command() -> None:
    hook = route_bash_to_sandbox(_HooksStub())
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": None}},
        "tid",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_s9b_file_guard_denies_targetless_read() -> None:
    hook = guard_file_tools_to_workspace(_HooksStub())
    out = await hook(
        {"tool_name": "Read", "tool_input": {}},  # no file_path/path/notebook_path
        "tid",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert "recognisable target path" in out["hookSpecificOutput"]["permissionDecisionReason"]


async def test_s9b_file_guard_allows_grep_without_path() -> None:
    """Grep with no `path` falls back to cwd (which the SDK sets to
    workspace), so it's safe to pass through."""
    hook = guard_file_tools_to_workspace(_HooksStub())
    out = await hook(
        {"tool_name": "Grep", "tool_input": {"pattern": "TODO"}},
        "tid",
        None,
    )
    # Pass-through ({} response).
    assert out == {}


# ===========================================================================
#  Workspace guard — Glob/Grep relative-path resolution (round-2 audit)
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


async def test_glob_with_absolute_outside_path_denied(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Glob", "tool_input": {"path": "/etc"}},
        "tool-id",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_grep_with_relative_dot_dot_path_denied(tmp_path: Path) -> None:
    workspace = tmp_path / "wks"
    workspace.mkdir()
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Grep", "tool_input": {"path": "../escape"}},
        "tool-id",
        None,
    )
    # '../escape' relative to workspace resolves to tmp_path/escape — outside
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_grep_with_relative_inside_path_allowed(tmp_path: Path) -> None:
    workspace = tmp_path / "wks"
    (workspace / "src").mkdir(parents=True)
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Grep", "tool_input": {"path": "src"}},
        "tool-id",
        None,
    )
    assert out == {}
