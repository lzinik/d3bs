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
from d3bs.core.hooks import guard_file_tools_to_workspace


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
