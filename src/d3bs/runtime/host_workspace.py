"""HostWorkspace — the Sandbox implementation for export mode.

Exported packs run inside the user's own harness, on their machine, in
their working copy. The runtime's git actions therefore execute as plain
host subprocesses in a bound directory — promotion of the soak harness's
`LocalSandbox` pattern with deliberate divergences:

- **The user's git config is kept.** ``HOME`` stays in the subprocess
  environment (see the allowlist below) so ``~/.gitconfig`` — and the
  user identity it carries — is still picked up. Export mode *wants*
  commits authored under the user's identity; that is the point of
  running in their seat.
- **The environment is an ALLOWLIST, not ``os.environ`` passthrough.**
  d3bs-runtime is driven by a foreign harness's model over a tool-call
  surface; the parent process's full environment (tokens,
  ``GIT_SSH_COMMAND``, ``LD_PRELOAD``, ...) must never reach a subprocess
  a model's tool call can shape the command line of. Modelled on
  ``core/providers/gitlab.py``'s ``_minimal_git_env`` (C1).
- **The workspace is pinned to a root at sidecar startup.** Every
  ``HostWorkspace`` the sidecar builds is checked against that root
  (realpath containment, symlinks included) — the harness's model names
  a workspace path per tool call and must not be able to point git
  operations somewhere the pack never intended to touch (C1).
- **``destroy()`` never deletes files.** This is the user's working copy,
  not a disposable sandbox.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

from ..core.sandbox import ExecResult, Sandbox

# Env vars a git subprocess may legitimately need. Everything else —
# credentials, GIT_SSH_COMMAND, GIT_PROXY_COMMAND, GIT_EXTERNAL_DIFF,
# LD_PRELOAD/DYLD_* injection vectors, etc — is dropped even if present
# in the sidecar's own environment. Mirrors gitlab.py's _minimal_git_env.
_ENV_ALLOWLIST_EXACT = frozenset({"PATH", "HOME", "LANG", "TERM"})


def _env_allowed(key: str) -> bool:
    return key in _ENV_ALLOWLIST_EXACT or key.startswith("LC_")


def _minimal_host_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if _env_allowed(k)}
    # Never hang on an interactive git credential prompt — a missing
    # credential must fail loudly inside a harness.
    env["GIT_TERMINAL_PROMPT"] = "0"
    # Never read a system-wide gitconfig the sidecar process might be
    # running under (only the user's own ~/.gitconfig, via HOME, applies).
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    return env


class HostWorkspace(Sandbox):
    """Run shell commands in a bound host directory.

    ``root``, when given, pins the allowed subtree: ``path`` must resolve
    (realpath, symlinks included) to ``root`` itself or somewhere inside
    it, or construction is refused. The sidecar passes its pinned launch
    root here for every workspace a tool call names; direct callers (e.g.
    tests) may omit it for an unrestricted instance.
    """

    def __init__(self, path: str | Path, *, root: str | Path | None = None) -> None:
        resolved = Path(path).expanduser().resolve()
        if not resolved.is_dir():
            raise ValueError(
                f"workspace {resolved} is not an existing directory"
            )
        if root is not None:
            root_resolved = Path(root).expanduser().resolve()
            if not resolved.is_relative_to(root_resolved):
                raise ValueError(
                    f"workspace {resolved} is outside the pinned root "
                    f"{root_resolved}; refusing"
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
        merged_env = {**_minimal_host_env(), **(env or {})}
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
