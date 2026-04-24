"""Sandbox abstraction for agent code execution.

The sandbox isolates agent-run commands (tests, lint, git) from the host.
Agents see paths identically on host and inside the sandbox thanks to a 1:1
bind mount (`host:/tmp/d3bs-run-<uuid>/workspace` ↔
`container:/tmp/d3bs-run-<uuid>/workspace`). This means native Read/Write/Edit
tools work without hook rewriting — only Bash commands are redirected via a
PreToolUse hook.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass
class ExecResult:
    """Result of executing a command inside a sandbox."""

    exit_code: int
    stdout: str
    stderr: str

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


class Sandbox(ABC):
    """Abstract sandbox contract.

    Lifecycle: `start()` → (many `exec()`) → `destroy()`.

    The workspace path returned by `workspace_path()` is identical on host and
    inside the sandbox — this property is what lets native file tools work
    without any redirection.
    """

    @abstractmethod
    async def start(self) -> str:
        """Start the sandbox. Returns an opaque identifier (e.g. container id)."""

    @abstractmethod
    async def exec(
        self,
        command: str,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        """Execute a shell command inside the sandbox at the workspace path."""

    @abstractmethod
    def workspace_path(self) -> str:
        """The absolute path to the workspace. Identical on host and in sandbox."""

    @property
    @abstractmethod
    def container_id(self) -> str | None:
        """Opaque identifier of the running sandbox, or None if not started."""

    @abstractmethod
    async def destroy(self) -> None:
        """Stop and remove the sandbox. Idempotent."""
