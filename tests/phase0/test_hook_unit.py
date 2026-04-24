"""Phase 0 — unit tests for the Bash-redirect PreToolUse hook.

Cheap, deterministic, no Docker, no Claude. Verifies the hook emits
the exact `hookSpecificOutput` shape the SDK expects.
"""

from __future__ import annotations

import pytest

from d3bs.core.hooks import guard_file_tools_to_workspace, route_bash_to_sandbox
from d3bs.core.sandbox import ExecResult, Sandbox


class StubSandbox(Sandbox):
    def __init__(
        self, workspace: str = "/tmp/ws", container_id: str | None = "abc123def456"
    ) -> None:
        self._workspace = workspace
        self._cid = container_id

    def workspace_path(self) -> str:
        return self._workspace

    @property
    def container_id(self) -> str | None:
        return self._cid

    async def start(self) -> str:  # pragma: no cover
        return self._cid or ""

    async def exec(
        self,
        command: str,  # noqa: ARG002
        timeout: float = 60.0,  # noqa: ARG002
        env: dict[str, str] | None = None,  # noqa: ARG002
    ) -> ExecResult:  # pragma: no cover
        return ExecResult(0, "", "")

    async def destroy(self) -> None:  # pragma: no cover
        return None


async def test_bash_command_is_rewritten_as_docker_exec() -> None:
    hook = route_bash_to_sandbox(StubSandbox())
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": "pytest -q"}},
        "tool-use-1",
        None,
    )
    spec = out["hookSpecificOutput"]
    assert spec["permissionDecision"] == "allow"
    assert spec["hookEventName"] == "PreToolUse"
    cmd = spec["updatedInput"]["command"]
    assert cmd.startswith("docker exec -w /tmp/ws abc123def456 sh -c")
    # Original command must be preserved, shell-quoted.
    assert "'pytest -q'" in cmd


async def test_bash_with_unstarted_sandbox_is_denied() -> None:
    hook = route_bash_to_sandbox(StubSandbox(container_id=None))
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": "ls"}},
        "tool-use-1",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_non_bash_tools_pass_through() -> None:
    hook = route_bash_to_sandbox(StubSandbox())
    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": "/tmp/ws/foo.py"}},
        "tool-use-1",
        None,
    )
    # Empty dict means "no decision; pass through".
    assert out == {}


async def test_bash_commands_are_shell_quoted_safely() -> None:
    """Reviewer-quotable commands with special chars must be safely wrapped."""
    hook = route_bash_to_sandbox(StubSandbox())
    dangerous = "echo 'hi'; rm -rf /"
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": dangerous}},
        "tool-use-1",
        None,
    )
    cmd = out["hookSpecificOutput"]["updatedInput"]["command"]
    # The full dangerous string must appear INSIDE single-quotes on the
    # `sh -c` argument; the outer shell must see one atomic argument.
    # shlex.quote of "echo 'hi'; rm -rf /" uses single-quote escaping:
    # 'echo '"'"'hi'"'"'; rm -rf /'
    assert "'echo '\"'\"'hi'\"'\"'; rm -rf /'" in cmd


# ---------- guard_file_tools_to_workspace ----------------------------------


async def test_file_tool_outside_workspace_is_denied() -> None:
    hook = guard_file_tools_to_workspace(StubSandbox(workspace="/tmp/ws"))
    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": "/etc/passwd"}},
        "tool-use-1",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert "/etc/passwd" in out["hookSpecificOutput"]["permissionDecisionReason"]


async def test_file_tool_inside_workspace_is_allowed() -> None:
    hook = guard_file_tools_to_workspace(StubSandbox(workspace="/tmp/ws"))
    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": "/tmp/ws/src/main.py"}},
        "tool-use-1",
        None,
    )
    assert out == {}  # pass-through


async def test_file_tool_parent_escape_is_denied() -> None:
    """Relative `..` escapes must be caught by abspath normalization."""
    hook = guard_file_tools_to_workspace(StubSandbox(workspace="/tmp/ws"))
    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": "/tmp/ws/../etc/passwd"}},
        "tool-use-1",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_file_tool_symlink_escape_is_denied(tmp_path) -> None:  # noqa: ANN001
    """Agent-created symlink inside workspace pointing outside must be denied.

    Attack model: agent runs `Bash: ln -s /etc/passwd workspace/sneaky` in the
    sandbox. The symlink is visible on host via the bind mount. A subsequent
    native `Read workspace/sneaky` would follow the symlink on the host and
    read the host's `/etc/passwd` unless we check realpath, not abspath.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    # Target must exist for readlink to work on macOS in realpath.
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")
    # Create the escape symlink.
    sneaky = workspace / "sneaky"
    sneaky.symlink_to(outside)

    hook = guard_file_tools_to_workspace(StubSandbox(workspace=str(workspace)))
    out = await hook(
        {"tool_name": "Read", "tool_input": {"file_path": str(sneaky)}},
        "tool-use-1",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert "outside" in out["hookSpecificOutput"]["permissionDecisionReason"].lower()


async def test_file_tool_write_through_symlinked_dir_is_denied(tmp_path) -> None:  # noqa: ANN001
    """Write on a new file under a symlinked-out directory must be denied."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    outside = tmp_path / "outside_dir"
    outside.mkdir()
    # workspace/exposed -> /outside_dir
    (workspace / "exposed").symlink_to(outside)

    hook = guard_file_tools_to_workspace(StubSandbox(workspace=str(workspace)))
    out = await hook(
        {
            "tool_name": "Write",
            "tool_input": {"file_path": str(workspace / "exposed" / "leak.txt")},
        },
        "tool-use-1",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


async def test_bash_tool_is_ignored_by_file_guard() -> None:
    hook = guard_file_tools_to_workspace(StubSandbox(workspace="/tmp/ws"))
    out = await hook(
        {"tool_name": "Bash", "tool_input": {"command": "cat /etc/passwd"}},
        "tool-use-1",
        None,
    )
    # Bash guarding is not this hook's job; it passes through.
    assert out == {}


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
