"""Docker-backed Sandbox implementation.

Design notes:
- 1:1 path mapping: host `/tmp/d3bs-run-<uuid>/workspace` is bind-mounted
  to the identical path inside the container. This is what allows native
  Read/Write/Edit tools to work without hook rewriting.
- Implemented with `asyncio.subprocess` calling the `docker` CLI rather than
  the Python `docker` SDK. This keeps the spike transparent (we can copy-paste
  the commands if they fail) and has zero import-time surprises. We can swap
  to the Python SDK in Phase 4 hardening if we need finer-grained control.

Hardening posture (H14 / L11 remediation)
------------------------------------------
- Network defaults to `none` (opt-in `bridge`/other via `SandboxConfig`).
- `--cap-drop ALL`, `--tmpfs /tmp:rw,noexec,nosuid,size=<...>` always applied.
- `--read-only` rootfs and `--user <host uid:gid>` are opt-in (see
  `SandboxConfig.readonly_rootfs` / `run_as_host_user`) — both can break a
  container that installs anything at runtime.
- `exec()` output is bounded (default 1 MiB/stream) and streamed rather than
  buffered whole, so a runaway command can't balloon host memory.
- Every `exec()` command is wrapped in the container as `timeout -s KILL
  <n> ...` so a timed-out process is actually killed, not just detached
  from the host-side `docker exec` client.
- `start()` cleans up after itself: if anything after `docker run` fails
  (e.g. `_ensure_git`), the container is destroyed before the exception
  propagates — no caller needs to remember to do this.
- `gc_orphans()` sweeps containers/run-dirs left behind by a killed host
  process (the `--rm` flag only fires on a clean `docker stop`).
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import shlex
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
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

# Default per-stream (stdout/stderr) capture cap. Kept as a module constant
# so `gc_orphans` and other module-level helpers that don't carry a
# `SandboxConfig` around still get a sane bound. `DockerSandbox` instances
# take their own `max_output_bytes` (wired from `SandboxConfig`).
DEFAULT_MAX_OUTPUT_BYTES = 1_048_576  # 1 MiB

# Default orphan-GC age threshold — see `gc_orphans`.
DEFAULT_ORPHAN_MAX_AGE = timedelta(hours=6)

_RUN_DIR_PREFIX = "d3bs-run-"


def _minimal_docker_env() -> dict[str, str]:
    """Build a stripped env for `docker` subprocess calls."""
    return {
        k: v
        for k, v in os.environ.items()
        if k in _DOCKER_ENV_ALLOWLIST
    }


def _truncation_marker(limit: int, total_read: int) -> str:
    omitted = max(total_read - limit, 0)
    return f"\n...[d3bs: output truncated at {limit} bytes; {omitted} byte(s) omitted]...\n"


async def _read_stream_bounded(
    stream: asyncio.StreamReader | None, limit: int
) -> tuple[bytes, bool]:
    """Read `stream` up to `limit` bytes, draining (and discarding) the rest.

    Bounds host memory to `limit` bytes per stream regardless of how much
    output the child process produces. We keep reading past the cap and
    throwing the extra away rather than stopping outright — a subprocess
    writing to a full, unread pipe blocks forever, which would hang `exec()`
    instead of bounding it.

    Returns `(captured_bytes, truncated)`.
    """
    if stream is None:
        return b"", False
    chunks: list[bytes] = []
    captured = 0
    total_read = 0
    truncated = False
    while True:
        chunk = await stream.read(65536)
        if not chunk:
            break
        total_read += len(chunk)
        if not truncated:
            remaining = limit - captured
            if remaining > 0:
                take = chunk[:remaining]
                chunks.append(take)
                captured += len(take)
            if captured >= limit:
                truncated = True
    return b"".join(chunks), truncated


async def _run_host_cmd(
    argv: list[str],
    timeout: float = 60.0,
    check: bool = False,
    max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES,
) -> ExecResult:
    """Run a command on the host (not in a container), with bounded,
    streamed stdout/stderr capture.

    Uses a minimised env — only `PATH`, `HOME`, and a handful of `docker`-
    specific vars if explicitly set. This prevents attacker-controlled env
    vars in the invoking shell (e.g. a compromised CI step or malicious
    `.bashrc`) from influencing `docker` itself via its many configuration
    env vars.

    Module-level (rather than a method) so both `DockerSandbox` instances
    and free functions like `gc_orphans` share one implementation, and so
    tests can monkeypatch a single, easily-targeted symbol.
    """
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=_minimal_docker_env(),
        )
    except FileNotFoundError as e:
        return ExecResult(exit_code=127, stdout="", stderr=f"{argv[0]}: not found ({e})")

    stdout_task = asyncio.ensure_future(_read_stream_bounded(proc.stdout, max_output_bytes))
    stderr_task = asyncio.ensure_future(_read_stream_bounded(proc.stderr, max_output_bytes))
    try:
        await asyncio.wait_for(
            asyncio.gather(stdout_task, stderr_task, proc.wait()), timeout=timeout
        )
    except TimeoutError:
        for t in (stdout_task, stderr_task):
            t.cancel()
        proc.kill()
        await proc.wait()
        return ExecResult(
            exit_code=124,
            stdout="",
            stderr=f"command timed out after {timeout}s: {shlex.join(argv)}",
        )

    stdout_bytes, stdout_trunc = stdout_task.result()
    stderr_bytes, stderr_trunc = stderr_task.result()
    stdout_text = stdout_bytes.decode("utf-8", errors="replace")
    stderr_text = stderr_bytes.decode("utf-8", errors="replace")
    if stdout_trunc:
        stdout_text += _truncation_marker(max_output_bytes, len(stdout_bytes))
    if stderr_trunc:
        stderr_text += _truncation_marker(max_output_bytes, len(stderr_bytes))

    result = ExecResult(
        exit_code=proc.returncode or 0,
        stdout=stdout_text,
        stderr=stderr_text,
    )
    if check and not result.ok:
        raise RuntimeError(
            f"host command failed (exit={result.exit_code}): {shlex.join(argv)}\n"
            f"stderr: {result.stderr.strip()}"
        )
    return result


def _format_exec_timeout(timeout: float) -> str:
    # GNU coreutils `timeout` accepts a plain floating-point second count.
    return f"{timeout:g}"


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
        network_mode: str = "none",
        tmpfs_size: str = "512m",
        readonly_rootfs: bool = False,
        run_as_host_user: bool = False,
        max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES,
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
            self._run_dir = Path(run_root) / f"{_RUN_DIR_PREFIX}{self._run_id}"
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
        # H5/H14: container network mode. "none" (default) = NO network —
        # closes the LLM-directed-curl exfiltration vector. "bridge" = full
        # outbound, opt-in (required for `npm install` / `pip install`
        # during tests, or apt-installing `git` — see `_ensure_git`).
        # Validated upstream by SandboxConfig._validate_network_mode
        # (rejects "-…" / whitespace).
        self._network_mode = network_mode
        self._tmpfs_size = tmpfs_size
        self._readonly_rootfs = readonly_rootfs
        self._run_as_host_user = run_as_host_user
        self._max_output_bytes = max_output_bytes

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
        mount_mode = "ro" if (self._external_workspace and self._external_readonly) else "rw"
        mount_arg = f"{self._run_dir}:{self._run_dir}:{mount_mode}"
        argv = [
            "docker",
            "run",
            "-d",
            "--rm",
            "--security-opt",
            "no-new-privileges",
            # H14: drop every Linux capability. The sandbox never needs
            # CAP_NET_RAW, CAP_SYS_ADMIN, etc. — deterministic host-side code
            # does anything that needs real privilege.
            "--cap-drop",
            "ALL",
            # H14: dedicated tmpfs for /tmp — noexec/nosuid so a dropped
            # payload can't be exec'd from there, and it never touches the
            # container's writable layer or the host disk.
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={self._tmpfs_size}",
        ]
        # H4: resource limits (skippable individually via None for testing).
        if self._memory_limit is not None:
            argv += ["--memory", self._memory_limit]
        if self._cpu_limit is not None:
            argv += ["--cpus", self._cpu_limit]
        if self._pids_limit is not None:
            argv += ["--pids-limit", str(self._pids_limit)]
        # H14: opt-in read-only rootfs. Off by default — `pip install` /
        # `npm install` / apt-installing `git` write outside the workspace
        # bind mount and would fail. See SandboxConfig.readonly_rootfs.
        if self._readonly_rootfs:
            argv += ["--read-only"]
        # H14: opt-in --user <host uid:gid>. Off by default on platforms
        # without os.getuid() (e.g. Windows); see SandboxConfig.run_as_host_user
        # for the Linux/macOS default split and the macOS follow-up note.
        if self._run_as_host_user:
            if hasattr(os, "getuid") and hasattr(os, "getgid"):
                argv += ["--user", f"{os.getuid()}:{os.getgid()}"]
            else:
                _log.warning(
                    "run_as_host_user=True but os.getuid()/getgid() are unavailable "
                    "on this platform; running as the image's default user."
                )
        # H5: --network <mode>. Default "none" eliminates the LLM-directed-curl
        # exfiltration vector entirely; "bridge" (opt-in) preserves legacy
        # full-outbound behaviour.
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

        # H14: `docker run` succeeded — from here on, ANY failure must clean
        # up the container we just created, or it leaks (the caller may
        # never get a handle to call destroy() on; --rm only fires on a
        # clean `docker stop`, not on the client process dying).
        try:
            # Ensure `git` is available inside the sandbox. The default base
            # images (`python:*-slim`, `node:*-slim`) don't include it. Our
            # orchestrator runs `git config`, `git checkout`, `git add`,
            # `git commit` inside the container as part of `solve_ticket` /
            # `handle_comments`, so it's a hard dependency. Detect the
            # package manager and install on demand — or, if the sandbox has
            # no network, fail fast (see `_ensure_git`).
            await self._ensure_git()
        except Exception:
            await self.destroy()
            raise

        return self._container_id

    async def _ensure_git(self) -> None:
        """Install git inside the container if not already present.

        With `network_mode="none"` (the default) there is no network to
        install from, so a base image without git baked in cannot be made
        to work at runtime — we fail fast with both remedies rather than
        let the install attempt hang/fail with an opaque low-level error,
        or (worse) silently proceed without git and fail later at an
        unrelated `git` call site.

        Even with network access, this fallback is NOT reliable for
        Debian/Ubuntu-derived images (`python:*-slim` — the default —
        included): verified live, `apt-get`'s privilege-separation
        machinery (it setuid()/setgid()/chown()s down to the `_apt` user
        to do the actual download) needs CAP_SETUID/CAP_SETGID/CAP_CHOWN/
        CAP_DAC_OVERRIDE, all of which `--cap-drop ALL` (always applied —
        see `start()`) removes. Restoring enough capabilities to make it
        work would hand back exactly the kind of privilege (arbitrary
        chown, bypassing file-permission checks) `--cap-drop ALL` exists
        to deny, on a container with the host workspace bind-mounted in —
        not a trade worth making for a startup convenience. Alpine's `apk`
        and Fedora's `microdnf` don't do this privilege separation and may
        still work; we still attempt all three since the failure mode is a
        clear error either way, never a silent no-git container.
        """
        check = await self.exec("which git", timeout=5.0)
        if check.ok:
            return

        if self._network_mode == "none":
            raise RuntimeError(
                f"git is not installed in sandbox image {self._image!r}, and "
                "the sandbox network is 'none' so it cannot be installed at "
                "runtime. Fix with one of:\n"
                "  1. D3BS_SANDBOX_IMAGE=d3bs-sandbox:latest — build the "
                "bundled image (`docker build -f Dockerfile.sandbox -t "
                "d3bs-sandbox:latest .`), which ships git preinstalled and "
                "needs no network access. Recommended — see 2.\n"
                "  2. D3BS_SANDBOX_NETWORK=bridge — allow outbound network so "
                "git can be installed at startup. NOTE: for Debian/Ubuntu-"
                "derived images (including this default, python:3.12-slim) "
                "this usually still fails under this sandbox's --cap-drop "
                "ALL hardening (apt-get needs capabilities we deliberately "
                "don't grant) — option 1 is the reliable fix."
            )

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
                f"{install.stderr.strip() or install.stdout.strip()}\n"
                "This sandbox's --cap-drop ALL hardening is a common cause "
                "for apt-based images (see D3BS_SANDBOX_IMAGE=d3bs-sandbox:"
                "latest in the docs for the reliable fix)."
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
        # H14: wrap the command in the container's own `timeout -s KILL`.
        # This is what actually bounds the in-container process — killing
        # the host-side `docker exec` client (the old behaviour, still our
        # fallback below) only detaches from it; the process it started
        # keeps running inside the container until `destroy()`. coreutils
        # `timeout` is present in every image this project ships or
        # documents (`python:*-slim`, `Dockerfile.sandbox`'s
        # debian:bookworm-slim) since coreutils is Debian-essential.
        argv += [
            self._container_id,
            "timeout",
            "-s",
            "KILL",
            _format_exec_timeout(timeout),
            "sh",
            "-c",
            command,
        ]
        # Host-side timeout is a backstop, not the primary mechanism: give
        # the in-container `timeout` a head start to fire and the `docker
        # exec` client to observe the exit before we'd kill it ourselves.
        host_timeout = timeout + 10.0
        result = await self._run_host(argv, timeout=host_timeout)
        if result.exit_code == 124 and result.stderr.startswith("command timed out"):
            # The host-side backstop fired — the in-container `timeout`
            # didn't save us (missing `timeout` binary in a custom image,
            # wedged docker daemon, etc). Best-effort: kill everything in
            # the container so no process lingers past this call.
            await self._run_host(
                [
                    "docker",
                    "exec",
                    self._container_id,
                    "sh",
                    "-c",
                    "kill -KILL -1 2>/dev/null || true",
                ],
                timeout=5.0,
                check=False,
            )
        return result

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
        """Run a command on the host (not in the container). See
        `_run_host_cmd` for the shared implementation."""
        return await _run_host_cmd(
            argv, timeout=timeout, check=check, max_output_bytes=self._max_output_bytes
        )


# ---------------------------------------------------------------------- GC


@dataclass
class GCResult:
    """What `gc_orphans` actually did — returned for logging/tests."""

    removed_containers: list[str] = field(default_factory=list)
    removed_dirs: list[str] = field(default_factory=list)


def _parse_docker_created_at(raw: str) -> datetime | None:
    """Parse `docker ps --format {{.CreatedAt}}`, e.g.
    `'2026-09-01 12:34:56 +0000 UTC'`."""
    raw = raw.strip()
    parts = raw.rsplit(" ", 1)
    # Strip the trailing named-zone token ("UTC") docker always appends —
    # %z can't parse it, and docker's daemon-local zone is always UTC in
    # the offset itself.
    candidate = parts[0] if len(parts) == 2 and parts[1].isalpha() else raw
    try:
        return datetime.strptime(candidate, "%Y-%m-%d %H:%M:%S %z")
    except ValueError:
        _log.debug("gc_orphans: could not parse CreatedAt %r", raw)
        return None


async def gc_orphans(
    max_age: timedelta = DEFAULT_ORPHAN_MAX_AGE,
    *,
    run_root: str | Path = "/tmp",
    now: datetime | None = None,
) -> GCResult:
    """Sweep orphaned d3bs sandbox containers and run directories (L11).

    Containers are labelled `d3bs-run=<run-id>` (see `DockerSandbox.start`).
    A container becomes orphaned when the process that owns it dies (e.g.
    SIGKILL) before calling `destroy()` — `--rm` only fires on a clean
    `docker stop`, so a killed host process leaves a `sleep infinity`
    container running forever, and its per-run scratch dir on disk.

    IMPORTANT: only containers (and run directories) **at least `max_age`
    old** are ever touched. This is deliberately conservative — a container
    younger than `max_age` may belong to a live, healthy process on this
    same host (another worker, a long-running validator stage, a
    concurrently-starting sandbox). Removing it would pull the workspace out
    from under a run that isn't actually orphaned. Call this at process
    startup (once), not mid-run, and don't lower `max_age` below your
    longest expected run duration.

    Never raises: docker/filesystem failures are logged and skipped so a
    caller can treat this as pure best-effort housekeeping.
    """
    result = GCResult()
    now = now or datetime.now(UTC)

    listed = await _run_host_cmd(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            "label=d3bs-run",
            "--format",
            "{{.ID}}\t{{.CreatedAt}}\t{{.Labels}}",
        ],
        timeout=30.0,
    )
    if not listed.ok:
        _log.warning(
            "gc_orphans: `docker ps` failed (exit=%s): %s",
            listed.exit_code,
            listed.stderr.strip(),
        )
        return result

    # run-ids we must NOT touch the directory for: still-live (young)
    # containers, or containers we failed to remove.
    protected_run_ids: set[str] = set()

    for line in listed.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        container_id, created_at_raw, labels = parts[0], parts[1], parts[2]
        m = re.search(r"(?:^|,)d3bs-run=([^,]+)", labels)
        run_id = m.group(1) if m else None

        created_at = _parse_docker_created_at(created_at_raw)
        if created_at is None:
            if run_id:
                protected_run_ids.add(run_id)
            continue
        age = now - created_at
        if age < max_age:
            if run_id:
                protected_run_ids.add(run_id)
            continue

        rm = await _run_host_cmd(["docker", "rm", "-f", container_id], timeout=30.0)
        if rm.ok:
            result.removed_containers.append(container_id)
        else:
            _log.warning(
                "gc_orphans: `docker rm -f %s` failed (exit=%s): %s",
                container_id,
                rm.exit_code,
                rm.stderr.strip(),
            )
            if run_id:
                protected_run_ids.add(run_id)

    run_root_path = Path(run_root)
    if run_root_path.is_dir():
        for entry in run_root_path.iterdir():
            if not entry.is_dir() or not entry.name.startswith(_RUN_DIR_PREFIX):
                continue
            run_id = entry.name[len(_RUN_DIR_PREFIX):]
            if run_id in protected_run_ids:
                continue
            try:
                mtime = datetime.fromtimestamp(entry.stat().st_mtime, tz=UTC)
            except OSError:
                continue
            if now - mtime < max_age:
                continue  # independent age gate — no docker record at all
            try:
                shutil.rmtree(entry)
                result.removed_dirs.append(str(entry))
            except OSError as e:
                _log.warning("gc_orphans: failed to remove run dir %s: %s", entry, e)

    return result
