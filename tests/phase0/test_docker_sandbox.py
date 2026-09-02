"""Phase 0 — DockerSandbox integration tests.

Requires Docker to be running locally. Proves:
  1. Container starts with 1:1 bind mount between host and container.
  2. A file created on the host appears inside the container (and vice-versa).
  3. `exec()` runs inside the container (different hostname than host).
  4. `destroy()` is clean and idempotent.
"""

from __future__ import annotations

import shutil
import socket
import subprocess
from pathlib import Path

import pytest

from d3bs.core.sandbox.docker import DockerSandbox

# Skip entire file if docker isn't reachable.
docker_available = shutil.which("docker") is not None
pytestmark = pytest.mark.skipif(not docker_available, reason="docker CLI not available")

# H14: network defaults to "none" and every container gets `--cap-drop ALL`.
# `python:3.12-slim` (the old fixture image) has no git baked in, and its
# runtime git-bootstrap (`_ensure_git`'s apt-get fallback) is NOT reliable
# under `--cap-drop ALL` even with network access — verified live: apt's
# privilege-separation download step needs CAP_SETUID/CAP_CHOWN/
# CAP_DAC_OVERRIDE, which `--cap-drop ALL` removes unconditionally (see
# `docker.py::DockerSandbox._ensure_git`'s docstring). So these tests need
# an image with git preinstalled — the project's own bundled image.
_SANDBOX_IMAGE = "d3bs-sandbox:latest"


def _sandbox_image_available() -> bool:
    if not docker_available:
        return False
    try:
        result = subprocess.run(
            ["docker", "image", "inspect", _SANDBOX_IMAGE],
            capture_output=True,
            timeout=10,
            check=False,
        )
        return result.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


sandbox_image_available = _sandbox_image_available()
pytestmark = [
    pytestmark,
    pytest.mark.skipif(
        docker_available and not sandbox_image_available,
        reason=(
            f"{_SANDBOX_IMAGE} not built locally — "
            "docker build -f Dockerfile.sandbox -t d3bs-sandbox:latest ."
        ),
    ),
]


@pytest.fixture
async def sandbox() -> DockerSandbox:
    # H14 default posture: network="none", git preinstalled in the image
    # (see module docstring above for why python:3.12-slim no longer works
    # here).
    sb = DockerSandbox(image=_SANDBOX_IMAGE)
    await sb.start()
    try:
        yield sb
    finally:
        await sb.destroy()


async def test_start_returns_container_id(sandbox: DockerSandbox) -> None:
    assert sandbox.container_id is not None
    assert len(sandbox.container_id) >= 12  # docker short-id is 12 hex chars


async def test_workspace_path_is_identical_on_host_and_container(
    sandbox: DockerSandbox,
) -> None:
    # Create file on host
    host_file = Path(sandbox.workspace_path()) / "host_created.txt"
    host_file.write_text("from host\n")

    # Read it from inside the container at the SAME absolute path
    result = await sandbox.exec(f"cat {host_file}")
    assert result.ok, f"exit={result.exit_code} stderr={result.stderr}"
    assert result.stdout.strip() == "from host"


async def test_file_created_in_container_appears_on_host(sandbox: DockerSandbox) -> None:
    result = await sandbox.exec(
        "printf 'from container\\n' > container_created.txt"
    )
    assert result.ok

    host_path = Path(sandbox.workspace_path()) / "container_created.txt"
    assert host_path.exists()
    assert host_path.read_text() == "from container\n"


async def test_exec_runs_inside_container(sandbox: DockerSandbox) -> None:
    result = await sandbox.exec("hostname")
    assert result.ok
    container_hostname = result.stdout.strip()
    host_hostname = socket.gethostname()
    # The whole point of the sandbox: commands run in the container's namespace,
    # not the host's. Hostnames MUST differ.
    assert container_hostname != host_hostname
    # Docker short-id is the default container hostname.
    assert sandbox.container_id is not None
    assert container_hostname in sandbox.container_id


async def test_exec_respects_working_directory(sandbox: DockerSandbox) -> None:
    result = await sandbox.exec("pwd")
    assert result.ok
    assert result.stdout.strip() == sandbox.workspace_path()


async def test_destroy_is_idempotent(sandbox: DockerSandbox) -> None:
    await sandbox.destroy()
    # A second destroy should not raise.
    await sandbox.destroy()
    # After destroy the run dir should be gone.
    assert not Path(sandbox.workspace_path()).exists()


async def test_destroy_cleans_up_container() -> None:
    sb = DockerSandbox(image=_SANDBOX_IMAGE)
    cid = await sb.start()
    await sb.destroy()

    # Cleanup relies on `--rm` auto-removal, which the daemon performs
    # *asynchronously* after `docker stop` returns (visible on Docker >= 28).
    # Poll `docker ps -aq --filter id=<cid>` until it returns nothing, with a
    # bounded window — the contract is "the container does not leak", not
    # "removal is synchronous".
    import asyncio

    async def _still_listed() -> str:
        proc = await asyncio.create_subprocess_exec(
            "docker",
            "ps",
            "-aq",
            "--filter",
            f"id={cid}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await proc.communicate()
        return stdout.decode().strip()

    remaining = await _still_listed()
    deadline = asyncio.get_event_loop().time() + 10.0
    while remaining and asyncio.get_event_loop().time() < deadline:
        await asyncio.sleep(0.5)
        remaining = await _still_listed()
    assert remaining == ""


async def test_workspace_dir_permissions_are_private(sandbox: DockerSandbox) -> None:
    """Workspace must be 0o700 so other local users cannot read run artifacts."""
    ws = Path(sandbox.workspace_path())
    # mode & 0o777 to mask out file-type bits
    mode = ws.stat().st_mode & 0o777
    assert mode == 0o700, f"expected 0o700, got 0o{mode:o}"
    # Parent run_dir too
    parent_mode = ws.parent.stat().st_mode & 0o777
    assert parent_mode == 0o700, f"expected parent 0o700, got 0o{parent_mode:o}"


async def test_container_has_no_new_privileges(sandbox: DockerSandbox) -> None:
    """Confirm --security-opt=no-new-privileges is set on the container."""
    import asyncio

    proc = await asyncio.create_subprocess_exec(
        "docker",
        "inspect",
        "--format",
        "{{.HostConfig.SecurityOpt}}",
        sandbox.container_id,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await proc.communicate()
    assert "no-new-privileges" in stdout.decode()


# ===========================================================================
#  H14 — hardening posture: network default, cap-drop, tmpfs, timeout kill
# ===========================================================================


async def test_default_network_is_none_and_blocks_egress(sandbox: DockerSandbox) -> None:
    """The default sandbox network ("none") must block egress."""
    result = await sandbox.exec(
        "curl -s -m 5 -o /dev/null -w '%{http_code}' https://example.com || echo FAILED",
        timeout=10.0,
    )
    assert "FAILED" in result.stdout or not result.ok


async def test_exec_timeout_kills_in_container_process() -> None:
    """A `sleep 30` with a 1s timeout must leave no process running inside
    the container (H14 item 4) — verified via `docker top`."""
    sb = DockerSandbox(image=_SANDBOX_IMAGE)
    try:
        await sb.start()
        result = await sb.exec("sleep 30", timeout=1.0)
        assert not result.ok  # killed
        import asyncio

        # Give the container a moment to reap the killed process.
        await asyncio.sleep(1.0)
        top = await asyncio.create_subprocess_exec(
            "docker",
            "top",
            sb.container_id,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await top.communicate()
        # The container's own PID 1 (`sleep infinity`, its `docker run`
        # command) legitimately contains "sleep" — check for the timed-out
        # `sleep 30` specifically, not the substring.
        assert "sleep 30" not in stdout.decode()
    finally:
        await sb.destroy()


async def test_exec_output_is_truncated_without_unbounded_growth() -> None:
    """A multi-MB command output must come back capped with a truncation
    marker, not buffered whole (H14 item 3)."""
    sb = DockerSandbox(image=_SANDBOX_IMAGE, max_output_bytes=65536)
    try:
        await sb.start()
        result = await sb.exec("yes x | head -c 5000000", timeout=30.0)
        assert len(result.stdout.encode("utf-8")) < 5_000_000
        assert "truncated" in result.stdout
    finally:
        await sb.destroy()


async def test_start_failure_after_docker_run_destroys_container() -> None:
    """If `_ensure_git` fails after `docker run` succeeded (image has no
    git, network is 'none'), start() must clean up the container itself
    rather than leaking it (H14 item 5)."""
    sb = DockerSandbox(image="python:3.12-slim", network_mode="none")
    with pytest.raises(RuntimeError, match="D3BS_SANDBOX_IMAGE|D3BS_SANDBOX_NETWORK"):
        await sb.start()
    assert sb.container_id is None

    import asyncio

    proc = await asyncio.create_subprocess_exec(
        "docker",
        "ps",
        "-aq",
        "--filter",
        f"label=d3bs-run={sb._run_id}",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await proc.communicate()
    assert stdout.decode().strip() == "", "container leaked after start() failure"


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
