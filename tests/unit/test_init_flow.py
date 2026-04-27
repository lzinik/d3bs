"""Tests for the d3bs init bootstrap flow.

Strategy:
  - Mock every subprocess call (docker / git) — no real Docker daemon required.
  - Test each step in isolation: prereqs, sandbox build, smoke test.
  - Verify the bundled Dockerfile resource is reachable and has the
    expected shape (so we catch bundling regressions early).
"""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch

import pytest

from d3bs.init_flow import (
    build_sandbox_image,
    check_docker_running,
    check_git_available,
    check_python_version,
    get_bundled_dockerfile,
    get_image_digest,
    run_prereq_checks,
    smoke_test_sandbox,
    stored_provider_status,
)

# ===========================================================================
#  Bundled Dockerfile resource
# ===========================================================================


class TestBundledDockerfile:
    def test_dockerfile_resource_is_reachable(self) -> None:
        """Catches: pyproject force-include path drift, missing __init__.py, etc."""
        text = get_bundled_dockerfile()
        assert text  # non-empty

    def test_dockerfile_has_expected_base(self) -> None:
        text = get_bundled_dockerfile()
        # The image SHOULD be debian-based (we promised a polyglot toolchain).
        assert "FROM debian" in text or "FROM python" in text

    def test_dockerfile_installs_git(self) -> None:
        # git is a hard dependency — d3bs orchestrator runs `git config`,
        # `git checkout`, etc. inside the sandbox.
        text = get_bundled_dockerfile()
        assert " git " in text or " git\n" in text or "git \\" in text

    def test_dockerfile_has_workspace_workdir(self) -> None:
        text = get_bundled_dockerfile()
        assert "WORKDIR /workspace" in text


# ===========================================================================
#  Prereq checks — Python
# ===========================================================================


class TestPythonVersionCheck:
    def test_current_python_passes(self) -> None:
        # We're already running on >=3.12 (pyproject requires it), so this
        # check should always pass at test time.
        r = check_python_version()
        assert r.ok
        assert "Python" in r.message

    def test_high_minimum_fails(self) -> None:
        # Force-fail by demanding an unrealistically high minor.
        r = check_python_version(min_major=3, min_minor=99)
        assert not r.ok
        assert "too old" in r.message


# ===========================================================================
#  Prereq checks — git
# ===========================================================================


class TestGitCheck:
    def test_git_present_returns_ok(self) -> None:
        # git is on every CI runner and any dev machine.
        r = check_git_available()
        assert r.ok
        assert "git" in r.message.lower() or r.message  # version string

    def test_git_missing_returns_error(self) -> None:
        with patch("d3bs.init_flow.shutil.which", return_value=None):
            r = check_git_available()
        assert not r.ok
        assert "not found" in r.message.lower()

    def test_git_version_subprocess_failure(self) -> None:
        with patch("d3bs.init_flow.shutil.which", return_value="/usr/bin/git"), patch(
            "d3bs.init_flow.subprocess.run",
            side_effect=subprocess.TimeoutExpired("git", 5),
        ):
            r = check_git_available()
        assert not r.ok


# ===========================================================================
#  Prereq checks — Docker
# ===========================================================================


class TestDockerCheck:
    def test_docker_missing_cli(self) -> None:
        with patch("d3bs.init_flow.shutil.which", return_value=None):
            r = check_docker_running()
        assert not r.ok
        assert "docker" in r.message.lower()

    def test_docker_daemon_unreachable(self) -> None:
        # CLI present, daemon down → docker info exits non-zero.
        with (
            patch("d3bs.init_flow.shutil.which", return_value="/usr/bin/docker"),
            patch("d3bs.init_flow.subprocess.run") as mock_run,
        ):
            mock_run.return_value = MagicMock(
                returncode=1,
                stderr="Cannot connect to the Docker daemon at unix:///var/run/docker.sock",
                stdout="",
            )
            r = check_docker_running()
        assert not r.ok
        assert "daemon" in r.message.lower() or "docker" in r.message.lower()

    def test_docker_running(self) -> None:
        with (
            patch("d3bs.init_flow.shutil.which", return_value="/usr/bin/docker"),
            patch("d3bs.init_flow.subprocess.run") as mock_run,
        ):
            mock_run.return_value = MagicMock(
                returncode=0,
                stdout="24.0.7\n",
                stderr="",
            )
            r = check_docker_running()
        assert r.ok
        assert "Docker" in r.message

    def test_docker_info_timeout(self) -> None:
        with patch("d3bs.init_flow.shutil.which", return_value="/usr/bin/docker"), patch(
            "d3bs.init_flow.subprocess.run",
            side_effect=subprocess.TimeoutExpired("docker info", 10),
        ):
            r = check_docker_running()
        assert not r.ok


# ===========================================================================
#  Aggregate prereqs
# ===========================================================================


class TestRunPrereqChecks:
    def test_returns_three_checks(self) -> None:
        results = run_prereq_checks()
        names = [r.name for r in results]
        assert "python-version" in names
        assert "git" in names
        assert "docker" in names


# ===========================================================================
#  Sandbox image build
# ===========================================================================


class TestBuildSandboxImage:
    def test_build_success(self) -> None:
        # Mock Popen so it returns success with a tiny stream.
        mock_proc = MagicMock()
        mock_proc.stdout = iter(["Step 1/5\n", "Step 2/5\n"])
        mock_proc.wait.return_value = 0

        with patch(
            "d3bs.init_flow.subprocess.Popen",
            return_value=mock_proc,
        ) as mock_popen:
            result = build_sandbox_image(tag="d3bs-sandbox:test")

        assert result.ok
        assert "d3bs-sandbox:test" in result.message
        # Verify we passed --tag and --file to docker build
        call_argv = mock_popen.call_args[0][0]
        assert "build" in call_argv
        assert "--tag" in call_argv
        assert "d3bs-sandbox:test" in call_argv

    def test_build_progress_callback(self) -> None:
        captured: list[str] = []

        mock_proc = MagicMock()
        mock_proc.stdout = iter(["one\n", "two\n", "three\n"])
        mock_proc.wait.return_value = 0

        with patch("d3bs.init_flow.subprocess.Popen", return_value=mock_proc):
            build_sandbox_image(on_progress=captured.append)

        assert captured == ["one", "two", "three"]

    def test_build_failure_propagates_exit_code(self) -> None:
        mock_proc = MagicMock()
        mock_proc.stdout = iter(["error: something broke\n"])
        mock_proc.wait.return_value = 1

        with patch("d3bs.init_flow.subprocess.Popen", return_value=mock_proc):
            result = build_sandbox_image()

        assert not result.ok
        assert "exit=1" in result.message

    def test_build_docker_not_installed(self) -> None:
        with patch(
            "d3bs.init_flow.subprocess.Popen",
            side_effect=FileNotFoundError("docker"),
        ):
            result = build_sandbox_image()
        assert not result.ok
        assert "could not start" in result.message


# ===========================================================================
#  Image digest lookup
# ===========================================================================


class TestGetImageDigest:
    def test_digest_extracted(self) -> None:
        with patch("d3bs.init_flow.subprocess.run") as mock_run:
            mock_run.return_value = MagicMock(
                returncode=0,
                stdout="d3bs-sandbox@sha256:abcdef0123456789" + "0" * 48 + "\n",
                stderr="",
            )
            d = get_image_digest("d3bs-sandbox:latest")
        assert d is not None
        assert d.startswith("sha256:")

    def test_digest_image_missing(self) -> None:
        with patch("d3bs.init_flow.subprocess.run") as mock_run:
            mock_run.return_value = MagicMock(
                returncode=1, stdout="", stderr="No such image"
            )
            d = get_image_digest("nope:latest")
        assert d is None

    def test_digest_no_repodigests(self) -> None:
        # Image was built locally and never pushed → empty RepoDigests.
        with patch("d3bs.init_flow.subprocess.run") as mock_run:
            mock_run.return_value = MagicMock(
                returncode=0, stdout="\n", stderr=""
            )
            d = get_image_digest("local:tag")
        assert d is None


# ===========================================================================
#  Smoke test (sandbox lifecycle)
# ===========================================================================


@pytest.mark.asyncio
async def test_smoke_test_sandbox_success() -> None:
    """Full path: start → exec OK → destroy → StepResult(ok=True)."""
    fake_sandbox = MagicMock()
    fake_sandbox.start = MagicMock()
    fake_sandbox.exec = MagicMock()
    fake_sandbox.destroy = MagicMock()

    async def _start() -> str:
        return "abc123"

    async def _exec(cmd: str, timeout: float = 20.0) -> MagicMock:
        return MagicMock(
            ok=True,
            exit_code=0,
            stdout="git version 2.43.0\nPython 3.12.2\nv20.10.0\n",
            stderr="",
        )

    async def _destroy() -> None:
        return None

    fake_sandbox.start = _start
    fake_sandbox.exec = _exec
    fake_sandbox.destroy = _destroy

    with patch("d3bs.core.sandbox.docker.DockerSandbox", return_value=fake_sandbox):
        result = await smoke_test_sandbox(image="d3bs-sandbox:test")

    assert result.ok
    assert "git version 2.43.0" in result.message


@pytest.mark.asyncio
async def test_smoke_test_sandbox_exec_failure() -> None:
    """If `git --version` fails inside the container, smoke test reports failure."""
    fake_sandbox = MagicMock()

    async def _start() -> str:
        return "abc123"

    async def _exec(cmd: str, timeout: float = 20.0) -> MagicMock:
        return MagicMock(
            ok=False,
            exit_code=127,
            stdout="",
            stderr="git: command not found",
        )

    async def _destroy() -> None:
        return None

    fake_sandbox.start = _start
    fake_sandbox.exec = _exec
    fake_sandbox.destroy = _destroy

    with patch("d3bs.core.sandbox.docker.DockerSandbox", return_value=fake_sandbox):
        result = await smoke_test_sandbox(image="d3bs-sandbox:test")

    assert not result.ok
    assert "command not found" in result.message


@pytest.mark.asyncio
async def test_smoke_test_sandbox_start_raises() -> None:
    """A `docker run` failure during start surfaces as StepResult(ok=False)."""
    fake_sandbox = MagicMock()

    async def _start() -> str:
        raise RuntimeError("docker run failed")

    async def _destroy() -> None:
        return None

    fake_sandbox.start = _start
    fake_sandbox.destroy = _destroy

    with patch("d3bs.core.sandbox.docker.DockerSandbox", return_value=fake_sandbox):
        result = await smoke_test_sandbox(image="d3bs-sandbox:test")

    assert not result.ok
    assert "docker run failed" in result.message


# ===========================================================================
#  Stored provider status (used by init to decide whether to re-auth)
# ===========================================================================


class TestStoredProviderStatus:
    def test_returns_dict_with_three_providers(self) -> None:
        with patch("d3bs.core.credentials.get_stored_status") as mock_get:
            mock_get.return_value = {
                "jira": {"has_token": True, "url": "x"},
                "gitlab": {"has_token": True, "url": "y"},
                "llm": {"has_token": False, "url": ""},
            }
            s = stored_provider_status()
        assert s == {"jira": True, "gitlab": True, "llm": False}

    def test_empty_keyring_returns_all_false(self) -> None:
        with patch("d3bs.core.credentials.get_stored_status", return_value={}):
            s = stored_provider_status()
        assert s == {"jira": False, "gitlab": False, "llm": False}
