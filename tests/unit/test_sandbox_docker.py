"""H14 / L11 — sandbox hardening posture, unit-level (no real Docker).

Covers:
  - default `--network none`, opt-in `bridge`
  - `--cap-drop ALL`, `--tmpfs /tmp:...`, opt-in `--read-only` / `--user`
  - `_ensure_git` fail-fast when the image lacks git and network is "none"
  - `exec()` wraps commands in an in-container `timeout -s KILL <n>`
  - bounded, streamed exec output with an end-of-text truncation marker
  - `start()` self-cleans (calls destroy()) if anything fails after
    `docker run` succeeds
  - `gc_orphans` only removes containers/run-dirs at least `max_age` old
"""

from __future__ import annotations

import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.sandbox import ExecResult
from d3bs.core.sandbox.docker import (
    DockerSandbox,
    GCResult,
    _run_host_cmd,
    gc_orphans,
)


def _fake_run_host_factory(
    responses: dict[str, ExecResult] | None = None,
    default: ExecResult = ExecResult(0, "cid-abcdef123456\n", ""),
) -> tuple[list[list[str]], Any]:
    """Build a fake `DockerSandbox._run_host` that records every argv and
    returns a canned response based on substring match against the joined
    argv, falling back to `default` (a successful `docker run`-shaped
    result works for most call sites since only the first call needs the
    container id)."""
    captured: list[list[str]] = []
    responses = responses or {}

    async def fake_run_host(self, argv, timeout=60.0, check=False):
        captured.append(list(argv))
        joined = " ".join(argv)
        for pattern, result in responses.items():
            if pattern in joined:
                return result
        return default

    return captured, fake_run_host


# ===========================================================================
#  Network mode
# ===========================================================================


async def test_default_network_flag_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    await sb.start()

    run_argv = captured[0]
    assert "--network" in run_argv
    assert run_argv[run_argv.index("--network") + 1] == "none"


async def test_network_bridge_is_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(network_mode="bridge")
    await sb.start()

    run_argv = captured[0]
    assert run_argv[run_argv.index("--network") + 1] == "bridge"


# ===========================================================================
#  cap-drop / tmpfs / read-only / user
# ===========================================================================


async def test_cap_drop_all_always_present(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    await sb.start()

    run_argv = captured[0]
    assert "--cap-drop" in run_argv
    assert run_argv[run_argv.index("--cap-drop") + 1] == "ALL"


async def test_tmpfs_default_size(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    await sb.start()

    run_argv = captured[0]
    assert "--tmpfs" in run_argv
    assert run_argv[run_argv.index("--tmpfs") + 1] == "/tmp:rw,noexec,nosuid,size=512m"


async def test_tmpfs_custom_size(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(tmpfs_size="128m")
    await sb.start()

    run_argv = captured[0]
    assert run_argv[run_argv.index("--tmpfs") + 1] == "/tmp:rw,noexec,nosuid,size=128m"


async def test_read_only_absent_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    await sb.start()

    assert "--read-only" not in captured[0]


async def test_read_only_present_when_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(readonly_rootfs=True)
    await sb.start()

    assert "--read-only" in captured[0]


async def test_user_absent_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    await sb.start()

    assert "--user" not in captured[0]


async def test_user_present_when_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(run_as_host_user=True)
    await sb.start()

    run_argv = captured[0]
    assert "--user" in run_argv
    assert run_argv[run_argv.index("--user") + 1] == f"{os.getuid()}:{os.getgid()}"


# ===========================================================================
#  _ensure_git fail-fast (network="none" + image without git)
# ===========================================================================


async def test_ensure_git_fails_fast_when_network_none(monkeypatch: pytest.MonkeyPatch) -> None:
    captured, fake = _fake_run_host_factory(
        responses={"which git": ExecResult(1, "", "git: not found")}
    )
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(network_mode="none")
    with pytest.raises(RuntimeError) as excinfo:
        await sb.start()

    msg = str(excinfo.value)
    assert "D3BS_SANDBOX_IMAGE=d3bs-sandbox:latest" in msg
    assert "D3BS_SANDBOX_NETWORK=bridge" in msg
    # Must NOT have tried apt-get — no network to reach it with.
    assert not any("apt-get" in " ".join(c) for c in captured)


async def test_ensure_git_installs_over_network_when_bridge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured, fake = _fake_run_host_factory(
        responses={
            "which git": ExecResult(1, "", "git: not found"),
        }
    )
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(network_mode="bridge")
    await sb.start()  # must not raise

    assert any("apt-get" in " ".join(c) for c in captured)


# ===========================================================================
#  start() self-cleans on failure after `docker run` succeeds (H14)
# ===========================================================================


async def test_start_failure_after_run_calls_destroy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured, fake = _fake_run_host_factory(
        responses={"which git": ExecResult(1, "", "git: not found")}
    )
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox(network_mode="none", run_root=str(tmp_path))
    with pytest.raises(RuntimeError, match="D3BS_SANDBOX_IMAGE"):
        await sb.start()

    # destroy() must have run: container id cleared, `docker stop` invoked.
    assert sb.container_id is None
    assert any("stop" in c for c in captured)
    # Its run dir must be gone too (destroy() rmtree's it).
    assert not sb._run_dir.exists()


# ===========================================================================
#  exec() timeout wrapping
# ===========================================================================


async def test_exec_wraps_command_with_in_container_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured, fake = _fake_run_host_factory()
    monkeypatch.setattr(DockerSandbox, "_run_host", fake)

    sb = DockerSandbox()
    sb._container_id = "cid-preset"  # bypass start() — exec() only needs this

    await sb.exec("pytest -q", timeout=42.0)

    exec_argv = captured[-1]
    assert exec_argv[:2] == ["docker", "exec"]
    assert "timeout" in exec_argv
    i = exec_argv.index("timeout")
    assert exec_argv[i : i + 3] == ["timeout", "-s", "KILL"]
    assert exec_argv[i + 3] == "42"
    assert exec_argv[-3:] == ["sh", "-c", "pytest -q"]


async def test_exec_host_timeout_fallback_kills_container_processes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the host-side asyncio timeout fires (in-container `timeout`
    didn't save us), exec() must attempt a best-effort in-container kill."""

    async def fake_run_host(self, argv, timeout=60.0, check=False):
        calls.append(list(argv))
        if "timeout" in argv and "KILL" in argv:
            return ExecResult(124, "", "command timed out after 5s: ...")
        return ExecResult(0, "", "")

    calls: list[list[str]] = []
    monkeypatch.setattr(DockerSandbox, "_run_host", fake_run_host)

    sb = DockerSandbox()
    sb._container_id = "cid-preset"
    result = await sb.exec("sleep 999", timeout=5.0)

    assert result.exit_code == 124
    assert any("kill" in " ".join(c) for c in calls[1:])


# ===========================================================================
#  Bounded, streamed output (real subprocess — no docker mock needed)
# ===========================================================================


async def test_run_host_cmd_truncates_oversized_stdout() -> None:
    # A real host subprocess (python, not docker) writing 200 KB of stdout.
    result = await _run_host_cmd(
        [sys.executable, "-c", "import sys; sys.stdout.write('x' * 200_000)"],
        timeout=15.0,
        max_output_bytes=1024,
    )
    assert result.ok
    encoded = result.stdout.encode("utf-8")
    assert len(encoded) < 200_000
    # Marker at the END of the captured text.
    assert result.stdout.rstrip().endswith("...")
    assert "truncated" in result.stdout


async def test_run_host_cmd_no_marker_when_under_cap() -> None:
    result = await _run_host_cmd(
        [sys.executable, "-c", "print('hello')"],
        timeout=15.0,
        max_output_bytes=1024,
    )
    assert result.ok
    assert result.stdout.strip() == "hello"
    assert "truncated" not in result.stdout


# ===========================================================================
#  gc_orphans
# ===========================================================================


def _docker_ps_line(container_id: str, age: timedelta, run_id: str, now: datetime) -> str:
    created = now - age
    created_str = created.strftime("%Y-%m-%d %H:%M:%S %z") + " UTC"
    return f"{container_id}\t{created_str}\td3bs-run={run_id},other=x"


async def test_gc_orphans_removes_only_old_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC)
    ps_output = "\n".join(
        [
            _docker_ps_line("old111111111", timedelta(hours=10), "old-run", now),
            _docker_ps_line("young2222222", timedelta(hours=1), "young-run", now),
        ]
    )

    calls: list[list[str]] = []

    async def fake_run_host_cmd(argv, timeout=60.0, check=False, max_output_bytes=0):
        calls.append(list(argv))
        if argv[:3] == ["docker", "ps", "-a"]:
            return ExecResult(0, ps_output, "")
        if argv[:3] == ["docker", "rm", "-f"]:
            return ExecResult(0, argv[3] + "\n", "")
        raise AssertionError(f"unexpected docker call: {argv}")

    import d3bs.core.sandbox.docker as dsmod

    monkeypatch.setattr(dsmod, "_run_host_cmd", fake_run_host_cmd)

    result = await gc_orphans(timedelta(hours=6), run_root="/nonexistent-run-root", now=now)

    assert result.removed_containers == ["old111111111"]
    rm_calls = [c for c in calls if c[:3] == ["docker", "rm", "-f"]]
    assert len(rm_calls) == 1
    assert rm_calls[0][3] == "old111111111"


async def test_gc_orphans_never_touches_young_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC)
    ps_output = _docker_ps_line("young3333333", timedelta(minutes=5), "young-run", now)

    async def fake_run_host_cmd(argv, timeout=60.0, check=False, max_output_bytes=0):
        if argv[:3] == ["docker", "ps", "-a"]:
            return ExecResult(0, ps_output, "")
        raise AssertionError(f"gc_orphans must not touch a young container: {argv}")

    import d3bs.core.sandbox.docker as dsmod

    monkeypatch.setattr(dsmod, "_run_host_cmd", fake_run_host_cmd)

    result = await gc_orphans(timedelta(hours=6), run_root="/nonexistent-run-root", now=now)
    assert result == GCResult()


async def test_gc_orphans_sweeps_orphan_run_dirs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    now = datetime(2026, 9, 2, 12, 0, 0, tzinfo=UTC)

    old_dir = tmp_path / "d3bs-run-oldnocontainer"
    old_dir.mkdir()
    young_dir = tmp_path / "d3bs-run-youngnocontainer"
    young_dir.mkdir()

    old_ts = (now - timedelta(hours=10)).timestamp()
    young_ts = (now - timedelta(minutes=5)).timestamp()
    os.utime(old_dir, (old_ts, old_ts))
    os.utime(young_dir, (young_ts, young_ts))

    async def fake_run_host_cmd(argv, timeout=60.0, check=False, max_output_bytes=0):
        if argv[:3] == ["docker", "ps", "-a"]:
            return ExecResult(0, "", "")  # no containers at all
        raise AssertionError(f"unexpected docker call: {argv}")

    import d3bs.core.sandbox.docker as dsmod

    monkeypatch.setattr(dsmod, "_run_host_cmd", fake_run_host_cmd)

    result = await gc_orphans(timedelta(hours=6), run_root=str(tmp_path), now=now)

    assert result.removed_dirs == [str(old_dir)]
    assert not old_dir.exists()
    assert young_dir.exists()


async def test_gc_orphans_never_raises_on_docker_ps_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_run_host_cmd(argv, timeout=60.0, check=False, max_output_bytes=0):
        return ExecResult(1, "", "Cannot connect to the Docker daemon")

    import d3bs.core.sandbox.docker as dsmod

    monkeypatch.setattr(dsmod, "_run_host_cmd", fake_run_host_cmd)

    result = await gc_orphans(timedelta(hours=6))
    assert result == GCResult()


# ===========================================================================
#  M1 (round 4) — image_digest pins the image reference Docker invokes
#  M5 (round 4) — `docker stop` uses `-t 5` so destroy() can't block forever
#  (folded from test_round4_medium.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_m1_dockersandbox_pins_image_at_digest_when_set() -> None:
    sb = DockerSandbox(
        image="python:3.12-slim",
        image_digest="sha256:" + "b" * 64,
    )
    # Internally the image reference is `<tag>@<digest>` — Docker refuses to
    # use any image whose manifest digest differs.
    assert sb._image == "python:3.12-slim@sha256:" + "b" * 64


def test_m1_dockersandbox_no_digest_keeps_plain_tag() -> None:
    sb = DockerSandbox(image="python:3.12-slim", image_digest=None)
    assert sb._image == "python:3.12-slim"


async def test_m5_docker_stop_uses_5s_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[list[str]] = []

    async def fake_run_host(self, argv, timeout=60.0, check=False):
        captured.append(list(argv))
        return ExecResult(0, "cid-123\n", "")

    import d3bs.core.sandbox.docker as dsmod

    # monkeypatch.setattr saves and restores the class attribute — a manual
    # `del` after a direct assignment loses the original method for the
    # rest of the test session if it runs before another test needs it.
    monkeypatch.setattr(dsmod.DockerSandbox, "_run_host", fake_run_host)
    sb = DockerSandbox()
    await sb.start()
    await sb.destroy()

    stop_call = next((c for c in captured if "stop" in c), None)
    assert stop_call is not None
    assert "-t" in stop_call and "5" in stop_call


# ===========================================================================
#  S7 (round-2 audit) — docker subprocess env excludes secrets/unrelated
#  ambient vars (JIRA_TOKEN, CLAUDE_API_KEY, ...)
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def test_s7_docker_env_excludes_secrets_and_unrelated_vars() -> None:
    from d3bs.core.sandbox.docker import _minimal_docker_env

    # Poison the ambient env with unrelated and sensitive values.
    saved = {}
    for k in ("JIRA_TOKEN", "CLAUDE_API_KEY", "SOME_RANDOM_VAR"):
        saved[k] = os.environ.get(k)
        os.environ[k] = f"SECRET-{k}"
    try:
        env = _minimal_docker_env()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    for leaked in ("JIRA_TOKEN", "CLAUDE_API_KEY", "SOME_RANDOM_VAR"):
        assert leaked not in env, f"{leaked} must not reach docker subprocess"


# ===========================================================================
#  SandboxConfig.network_mode threaded into DockerSandbox (round-2 audit)
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold.
#  Validation of the field itself is in test_config.py.)
# ===========================================================================


def test_dockersandbox_threads_network_mode() -> None:
    # Just verify the attribute makes it into the instance — we don't
    # actually start a container in unit tests.
    sb = DockerSandbox(network_mode="none")
    assert sb._network_mode == "none"
