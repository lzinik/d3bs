"""HostWorkspace — the Sandbox implementation for export mode.

Exported packs run inside the user's own harness, on their machine, in
their working copy. The runtime's git actions therefore execute as plain
host subprocesses in a bound directory — promotion of the soak harness's
`LocalSandbox` pattern with two deliberate divergences:

- **The user's git config is kept** (soak nulls `GIT_CONFIG_GLOBAL`/
  `GIT_CONFIG_SYSTEM` for determinism; export mode *wants* commits
  authored under the user's identity — that is the point of running in
  their seat). Only `GIT_TERMINAL_PROMPT=0` is forced so a missing
  credential fails loudly instead of hanging on a prompt.
- **`destroy()` never deletes files.** This is the user's working copy,
  not a disposable sandbox.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

from ..core.sandbox import ExecResult, Sandbox


class HostWorkspace(Sandbox):
    """Run shell commands in a bound host directory."""

    def __init__(self, path: str | Path) -> None:
        resolved = Path(path).expanduser().resolve()
        if not resolved.is_dir():
            raise ValueError(
                f"workspace {resolved} is not an existing directory"
            )
        self._path = resolved
        self._destroyed = False

    async def start(self) -> str:
        return "host-workspace"

    async def exec(
        self,
        command: str,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        merged_env = {
            **os.environ,
            # Never hang on an interactive git credential prompt — a
            # missing credential must fail loudly inside a harness.
            "GIT_TERMINAL_PROMPT": "0",
            **(env or {}),
        }
        proc = await asyncio.create_subprocess_shell(
            command,
            cwd=str(self._path),
            env=merged_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout
            )
        except TimeoutError:
            proc.kill()
            await proc.wait()
            return ExecResult(124, "", f"timeout after {timeout}s")
        return ExecResult(
            exit_code=proc.returncode if proc.returncode is not None else -1,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )

    def workspace_path(self) -> str:
        return str(self._path)

    @property
    def container_id(self) -> str | None:
        return None if self._destroyed else "host-workspace"

    async def destroy(self) -> None:
        # Flag only — the bound directory is the USER'S working copy.
        self._destroyed = True
