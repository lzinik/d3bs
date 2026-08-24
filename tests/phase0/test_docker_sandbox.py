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
from pathlib import Path

import pytest

from d3bs.core.sandbox.docker import DockerSandbox

# Skip entire file if docker isn't reachable.
docker_available = shutil.which("docker") is not None
pytestmark = pytest.mark.skipif(not docker_available, reason="docker CLI not available")


@pytest.fixture
async def sandbox() -> DockerSandbox:
    sb = DockerSandbox(image="python:3.12-slim")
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
    sb = DockerSandbox(image="python:3.12-slim")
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


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
