"""Docker-backed Sandbox implementation.

Design notes:
- 1:1 path mapping: host `/tmp/d3bs-run-<uuid>/workspace` is bind-mounted
  to the identical path inside the container. This is what allows native
  Read/Write/Edit tools to work without hook rewriting.
- Implemented with `asyncio.subprocess` calling the `docker` CLI rather than
  the Python `docker` SDK. This keeps the spike transparent (we can copy-paste
  the commands if they fail) and has zero import-time surprises. We can swap
  to the Python SDK in Phase 4 hardening if we need finer-grained control.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shlex
import shutil
import uuid
from pathlib import Path

from . import ExecResult, Sandbox

_log = logging.getLogger(__name__)


# Env vars the `docker` CLI may legitimately need. Anything else from the
# invoking shell is deliberately filtered out.
_DOCKER_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "HOME",
        "DOCKER_HOST",  # lets callers point at a remote daemon if they opt in
        "DOCKER_CONTEXT",
        "DOCKER_CERT_PATH",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CONFIG",
        # Darwin/Docker-Desktop plumbing:
        "DOCKER_BUILDKIT",
        "COMPOSE_DOCKER_CLI_BUILD",
    }
)


def _minimal_docker_env() -> dict[str, str]:
    """Build a stripped env for `docker` subprocess calls."""
    return {
        k: v
        for k, v in os.environ.items()
        if k in _DOCKER_ENV_ALLOWLIST
    }


class DockerSandbox(Sandbox):
    """Container-per-task sandbox.

    Parameters
    ----------
    image:
        Docker image to run. Caller is responsible for ensuring it exists
        locally or is pullable.
    repo_source:
        Optional host path whose contents are copied into the workspace at
        start. If None, the workspace begins empty.
    run_root:
        Host directory in which to create the per-run scratch dir. Defaults
        to `/tmp`. The per-run dir uses a uuid, so collisions are impossible.
    keep_on_destroy:
        If True, don't remove the host scratch dir on destroy. Useful for
        debugging failing runs. Default False.
    """

    def __init__(
        self,
        image: str = "python:3.12-slim",
        repo_source: str | Path | None = None,
        run_root: str | Path = "/tmp",
        keep_on_destroy: bool = False,
        *,
        image_digest: str | None = None,
        memory_limit: str | None = "2g",
        cpu_limit: str | None = "2",
        pids_limit: int | None = 512,
        network_mode: str = "bridge",
        external_workspace: str | Path | None = None,
        external_readonly: bool = True,
    ) -> None:
        # M1: if a content-address digest is supplied, pin the image to it
        # (supply-chain defence). Format is validated by SandboxConfig.
        self._image = f"{image}@{image_digest}" if image_digest else image
        self._repo_source = Path(repo_source) if repo_source else None
        self._run_id = uuid.uuid4().hex[:12]
        # `external_workspace`: bind-mount an existing host directory INTO
        # the sandbox instead of creating a fresh per-run scratch dir. Used
        # by `d3bs run ... --workspace <path>` to skip the git clone and
        # point the agent at a local working copy. When set:
        #   - No per-run `/tmp/d3bs-run-<uuid>` is created.
        #   - The workspace path is the external dir itself (1:1 mount).
        #   - `external_readonly=True` mounts :ro so the agent can grep/read
        #     but cannot modify the user's working copy. For tier-2 "explore"
        #     flows this is the safe default.
        self._external_workspace: Path | None = (
            Path(external_workspace).expanduser().resolve()
            if external_workspace
            else None
        )
        self._external_readonly = external_readonly
        if self._external_workspace is not None:
            self._run_dir = self._external_workspace
            self._workspace = self._external_workspace
        else:
            self._run_dir = Path(run_root) / f"d3bs-run-{self._run_id}"
            self._workspace = self._run_dir / "workspace"
        self._container_id: str | None = None
        self._keep_on_destroy = keep_on_destroy
        # H4: resource ceilings — cap the blast radius of a runaway container.
        # Defaults match a comfortable dev-box footprint: 2 GiB RAM, 2 CPU
        # equivalents, 512 processes. All three are individually opt-out via
        # `None` (useful when testing against constrained or massive tasks).
        self._memory_limit = memory_limit
        self._cpu_limit = cpu_limit
        self._pids_limit = pids_limit
        # H5: container network mode. "bridge" = full outbound (legacy default,
        # required for `npm install` / `pip install` during tests). "none" =
        # NO network (recommended for hardened deployments where the sandbox
        # image already has all deps installed). Validated upstream by
        # SandboxConfig._validate_network_mode (rejects "-…" / whitespace).
        self._network_mode = network_mode

    # ------------------------------------------------------------------ API

    def workspace_path(self) -> str:
        return str(self._workspace)

    @property
    def container_id(self) -> str | None:
        return self._container_id

    async def start(self) -> str:
        if self._container_id is not None:
            return self._container_id

        if self._external_workspace is None:
            # Normal path: create a fresh scratch dir for this run.
            # Private (0o700) — prevents other local users from reading
            # workspace contents (tokens, source, test output).
            self._run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            # mode kwarg is not applied if the dir already exists; enforce it.
            self._run_dir.chmod(0o700)
            self._workspace.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._workspace.chmod(0o700)
            if self._repo_source is not None:
                # Seed the workspace from a template repo (cp -a preserves metadata).
                await self._run_host(
                    ["cp", "-a", f"{self._repo_source}/.", str(self._workspace)]
                )
        else:
            # External-workspace path: use the user's existing directory.
            # We don't chmod or create anything — it's their working copy.
            if not self._external_workspace.is_dir():
                raise RuntimeError(
                    f"external_workspace {self._external_workspace} is not a directory"
                )

        # Start a container that sleeps forever; we will exec commands into it.
        # Bind-mount the run_dir so the same absolute path works on both host
        # and inside the container (this is the 1:1 property).
        #
        # Hardening (cheap defense-in-depth):
        #   --security-opt=no-new-privileges: setuid binaries can't elevate.
        # Leaving cap-drop, --memory, --pids-limit, --read-only for Phase 4
        # where we have real use cases to validate they don't break tests/lint.
        mount_mode = "ro" if (self._external_workspace and self._external_readonly) else "rw"
        mount_arg = f"{self._run_dir}:{self._run_dir}:{mount_mode}"
        argv = [
            "docker",
            "run",
            "-d",
            "--rm",
            "--security-opt",
            "no-new-privileges",
        ]
        # H4: resource limits (skippable individually via None for testing).
        if self._memory_limit is not None:
            argv += ["--memory", self._memory_limit]
        if self._cpu_limit is not None:
            argv += ["--cpus", self._cpu_limit]
        if self._pids_limit is not None:
            argv += ["--pids-limit", str(self._pids_limit)]
        # H5: --network <mode>. Default "bridge" preserves legacy behaviour;
        # "none" eliminates the LLM-directed-curl exfiltration vector entirely.
        argv += ["--network", self._network_mode]
        argv += [
            "-v",
            mount_arg,
            "-w",
            str(self._workspace),
            "--label",
            f"d3bs-run={self._run_id}",
            self._image,
            "sleep",
            "infinity",
        ]
        result = await self._run_host(argv)
        if not result.ok:
            raise RuntimeError(
                f"docker run failed (exit={result.exit_code}): {result.stderr.strip()}"
            )
        self._container_id = result.stdout.strip()

        # Ensure `git` is available inside the sandbox. The default base images
        # (`python:*-slim`, `node:*-slim`) don't include it. Our orchestrator
        # runs `git config`, `git checkout`, `git add`, `git commit` inside
        # the container as part of `solve_ticket` / `handle_comments`, so it's
        # a hard dependency. Detect the package manager and install on demand.
        #
        # Adds ~5-15 s of first-run startup per image on bandwidth-light
        # networks; subsequent runs hit the package cache and are faster.
        await self._ensure_git()

        return self._container_id

    async def _ensure_git(self) -> None:
        """Install git inside the container if not already present."""
        check = await self.exec("which git", timeout=5.0)
        if check.ok:
            return
        _log.info("git not found in sandbox image; installing…")
        # Try apt-get (Debian/Ubuntu), apk (Alpine), microdnf (Fedora minimal).
        install_cmd = (
            "command -v git >/dev/null 2>&1 && exit 0; "
            "if command -v apt-get >/dev/null 2>&1; then "
            "  export DEBIAN_FRONTEND=noninteractive; "
            "  apt-get update -qq && apt-get install -y -qq --no-install-recommends git; "
            "elif command -v apk >/dev/null 2>&1; then "
            "  apk add --no-cache git; "
            "elif command -v microdnf >/dev/null 2>&1; then "
            "  microdnf install -y git; "
            "else "
            "  echo 'no supported package manager found; set D3BS_SANDBOX_IMAGE to an image with git' >&2; exit 127; "
            "fi"
        )
        install = await self.exec(install_cmd, timeout=120.0)
        if not install.ok:
            raise RuntimeError(
                f"failed to install git in sandbox (exit={install.exit_code}): "
                f"{install.stderr.strip() or install.stdout.strip()}"
            )

    async def exec(
        self,
        command: str,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        if self._container_id is None:
            raise RuntimeError("Sandbox not started; call start() first.")
        argv = ["docker", "exec", "-w", str(self._workspace)]
        for k, v in (env or {}).items():
            argv += ["-e", f"{k}={v}"]
        argv += [self._container_id, "sh", "-c", command]
        return await self._run_host(argv, timeout=timeout)

    async def destroy(self) -> None:
        if self._container_id is not None:
            # --rm on `docker run` means stopping is enough — Docker cleans it up.
            # M5: cap the graceful shutdown window. `docker stop` sends
            # SIGTERM and waits 10 s by default; a hung `sleep infinity`
            # would happily sit through that. 5 s is more than enough for
            # anything we care about and keeps destroy() snappy.
            stop_result = await self._run_host(
                ["docker", "stop", "-t", "5", self._container_id], check=False
            )
            if not stop_result.ok:
                _log.warning(
                    "docker stop of %s failed (exit=%s): %s",
                    self._container_id,
                    stop_result.exit_code,
                    stop_result.stderr.strip(),
                )
            self._container_id = None
        # External workspaces belong to the caller — we never delete them.
        # Only clean up if this was a per-run scratch dir we created.
        if (
            self._external_workspace is None
            and not self._keep_on_destroy
            and self._run_dir.exists()
        ):
            # Log rmtree errors rather than swallowing them: a failed cleanup
            # can leak credentials from a prior run or silently fill disk.
            errors: list[tuple[str, Exception]] = []

            def _onexc(_func, path, exc):  # noqa: ANN001 — shutil protocol
                errors.append((path, exc))

            shutil.rmtree(self._run_dir, onexc=_onexc)
            for path, exc in errors:
                _log.warning("failed to remove %s during sandbox cleanup: %s", path, exc)

    # ------------------------------------------------------------ internals

    async def _run_host(
        self,
        argv: list[str],
        timeout: float = 60.0,
        check: bool = False,
    ) -> ExecResult:
        """Run a command on the host (not in the container).

        Uses a minimised env — only `PATH`, `HOME`, and optionally `DOCKER_HOST`
        if explicitly set. This prevents attacker-controlled env vars in the
        invoking shell (e.g. a compromised CI step or malicious `.bashrc`)
        from influencing `docker` itself via its many configuration env vars.
        """
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=_minimal_docker_env(),
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
            return ExecResult(
                exit_code=124,
                stdout="",
                stderr=f"command timed out after {timeout}s: {shlex.join(argv)}",
            )
        result = ExecResult(
            exit_code=proc.returncode or 0,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )
        if check and not result.ok:
            raise RuntimeError(
                f"host command failed (exit={result.exit_code}): {shlex.join(argv)}\n"
                f"stderr: {result.stderr.strip()}"
            )
        return result
