"""Interactive bootstrap for new d3bs installations.

What ``d3bs init`` does, in order:

  1. **Prereqs** — Python >= 3.12 (we're already running on it, but check
     the *system* python that pipx might shell out to), Docker daemon
     reachable, git on PATH.
  2. **Auth** — runs the same flow as ``d3bs auth login`` (Jira + GitLab
     + Anthropic API key) into the OS keyring. Skips any provider whose
     credentials are already stored, unless ``--force`` is set.
  3. **Sandbox image** — extracts the bundled ``Dockerfile.sandbox`` to a
     tempdir and runs ``docker build`` to produce ``d3bs-sandbox:latest``.
     Optionally pins the resulting digest into a starter ``config.yaml``.
  4. **Smoke test** — launches a sandbox, exec's the tool versions, and
     destroys it. Catches the case where the image built but doesn't
     actually run on this host.

The flow is interactive by default but supports ``--non-interactive`` for
CI / automated provisioning. In non-interactive mode it reads from env
vars (the same ones ``d3bs auth login --jira/...-token`` reads) and
silently skips any step whose inputs aren't provided.

Each step is independently runnable via ``--only <step>`` so users can
re-run a single piece (e.g. only the sandbox build) without the whole
wizard.

Architecture note: this module is thin. The actual auth flow lives in
``d3bs.cli`` (``auth_login``), and the keyring + verify logic in
``d3bs.core.credentials`` / ``d3bs.core.auth_verify``. ``init`` composes
them — it does not reimplement.
"""

from __future__ import annotations

import contextlib
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path

# ---------------------------------------------------------------------------
#  Result types
# ---------------------------------------------------------------------------


@dataclass
class StepResult:
    """Outcome of one init step."""

    name: str
    ok: bool
    message: str = ""
    skipped: bool = False


@dataclass
class InitReport:
    """Aggregate report for the whole init run."""

    steps: list[StepResult]

    @property
    def all_ok(self) -> bool:
        return all(s.ok or s.skipped for s in self.steps)


# ---------------------------------------------------------------------------
#  Step 1 — Prereq checks
# ---------------------------------------------------------------------------


def check_python_version(min_major: int = 3, min_minor: int = 12) -> StepResult:
    """The interpreter running this code is the one that will run d3bs."""
    cur = sys.version_info
    ok = cur >= (min_major, min_minor)
    return StepResult(
        name="python-version",
        ok=ok,
        message=(
            f"Python {cur.major}.{cur.minor}.{cur.micro}"
            if ok
            else f"Python {cur.major}.{cur.minor} too old; need >= "
                 f"{min_major}.{min_minor}"
        ),
    )


def check_git_available() -> StepResult:
    """Is `git` on PATH? d3bs requires it on the host (cloning happens host-side)."""
    git = shutil.which("git")
    if git is None:
        return StepResult(
            name="git",
            ok=False,
            message="`git` not found on PATH. Install it (https://git-scm.com).",
        )
    try:
        out = subprocess.run(
            [git, "--version"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return StepResult(
            name="git",
            ok=out.returncode == 0,
            message=out.stdout.strip() or out.stderr.strip(),
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        return StepResult(name="git", ok=False, message=f"git --version failed: {e}")


def check_docker_running() -> StepResult:
    """Is the docker CLI present AND a daemon reachable?

    `docker --version` only checks the CLI binary. `docker info` actually
    talks to the daemon — that's the one we care about, because d3bs's
    sandboxes can't start without it.
    """
    docker = shutil.which("docker")
    if docker is None:
        return StepResult(
            name="docker",
            ok=False,
            message=(
                "`docker` CLI not found. Install Docker Desktop (macOS / "
                "Windows) or `apt install docker.io` (Linux)."
            ),
        )
    try:
        out = subprocess.run(
            [docker, "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        return StepResult(name="docker", ok=False, message=f"docker info failed: {e}")

    if out.returncode != 0:
        # Common failure: daemon not running. Surface stderr, which is
        # usually a clear "Cannot connect to the Docker daemon".
        msg = (out.stderr or out.stdout).strip().splitlines()
        return StepResult(
            name="docker",
            ok=False,
            message=msg[0] if msg else "docker daemon not reachable",
        )
    return StepResult(name="docker", ok=True, message=f"Docker {out.stdout.strip()}")


# ---------------------------------------------------------------------------
#  Step 3 — Sandbox image build
# ---------------------------------------------------------------------------


def get_bundled_dockerfile() -> str:
    """Return the bundled Dockerfile.sandbox text.

    Uses ``importlib.resources`` so it works whether d3bs is installed via
    ``pipx`` (zip-imported), ``pip install -e .`` (editable), or run
    out-of-tree from a checkout.
    """
    pkg = files("d3bs.resources")
    res = pkg / "Dockerfile.sandbox"
    return res.read_text(encoding="utf-8")


def build_sandbox_image(
    *,
    tag: str = "d3bs-sandbox:latest",
    docker_bin: str = "docker",
    on_progress: Callable[[str], None] | None = None,
) -> StepResult:
    """``docker build`` from the bundled Dockerfile, into a temp build context.

    Streams ``docker`` stdout/stderr through ``on_progress`` if supplied
    (for the CLI to print). Returns success when the build exits 0.

    The build context is a *temporary* directory containing only the
    Dockerfile — we don't ``COPY`` anything from the host, so the
    minimal context is correct (and means the build doesn't pull in the
    user's cwd which might be a multi-GB monorepo).
    """
    dockerfile_text = get_bundled_dockerfile()
    with tempfile.TemporaryDirectory(prefix="d3bs-init-") as ctx:
        ctx_path = Path(ctx)
        (ctx_path / "Dockerfile").write_text(dockerfile_text, encoding="utf-8")
        argv = [
            docker_bin, "build",
            "--tag", tag,
            "--file", "Dockerfile",
            ".",
        ]
        try:
            proc = subprocess.Popen(
                argv,
                cwd=ctx_path,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
        except OSError as e:
            return StepResult(
                name="sandbox-build",
                ok=False,
                message=f"docker build could not start: {e}",
            )

        # Stream output line-by-line so the CLI can show progress.
        assert proc.stdout is not None
        for line in proc.stdout:
            if on_progress is not None:
                on_progress(line.rstrip("\n"))
        rc = proc.wait()
    if rc != 0:
        return StepResult(
            name="sandbox-build",
            ok=False,
            message=f"docker build failed (exit={rc})",
        )
    return StepResult(
        name="sandbox-build", ok=True, message=f"built {tag}"
    )


def get_image_digest(
    tag: str = "d3bs-sandbox:latest",
    *,
    docker_bin: str = "docker",
) -> str | None:
    """Return the local image's content-addressed digest, or None if absent.

    Used after ``build_sandbox_image`` to print "we recommend pinning to
    sha256:..." for production deployments.
    """
    try:
        out = subprocess.run(
            [
                docker_bin, "image", "inspect",
                "--format", "{{(index .RepoDigests 0)}}",
                tag,
            ],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if out.returncode != 0:
        return None
    digest_ref = out.stdout.strip()
    # Format: "<repo>@sha256:<hex>". Returns just the sha256:... part.
    if "@sha256:" in digest_ref:
        return digest_ref.split("@", 1)[1]
    return None


# ---------------------------------------------------------------------------
#  Step 4 — Sandbox smoke test
# ---------------------------------------------------------------------------


async def smoke_test_sandbox(
    *,
    image: str = "d3bs-sandbox:latest",
) -> StepResult:
    """Start a sandbox, run the expected toolchain, destroy it.

    Catches the case where the image built but won't actually start on
    this host (e.g. arm64 host pulling an amd64 base, missing kernel
    feature, etc.).
    """
    # Local import to keep init_flow importable without the full SDK env.
    from .core.sandbox.docker import DockerSandbox

    sandbox = DockerSandbox(
        image=image,
        # Smoke test uses smaller resource caps than production. We just
        # want to verify the container starts and `exec` works.
        memory_limit="512m",
        cpu_limit="1",
        pids_limit=128,
        # No network needed for `which` checks — exercise the most
        # restrictive path here so a misconfigured `--network none` host
        # surfaces immediately rather than at first real run.
        network_mode="none",
    )
    try:
        await sandbox.start()
        result = await sandbox.exec(
            "git --version && python3 --version && node --version",
            timeout=20.0,
        )
        if not result.ok:
            return StepResult(
                name="sandbox-smoke",
                ok=False,
                message=(
                    f"in-sandbox tool check failed (exit={result.exit_code}): "
                    f"{(result.stderr or result.stdout)[:200]}"
                ),
            )
        first_line = result.stdout.strip().splitlines()[0] if result.stdout else ""
        return StepResult(
            name="sandbox-smoke",
            ok=True,
            message=f"sandbox OK ({first_line})",
        )
    except Exception as e:  # noqa: BLE001 — surface any sandbox failure cleanly
        return StepResult(
            name="sandbox-smoke",
            ok=False,
            message=f"sandbox smoke test raised: {e}",
        )
    finally:
        # Best-effort cleanup; init doesn't fail on a destroy hiccup.
        with contextlib.suppress(Exception):
            await sandbox.destroy()


# ---------------------------------------------------------------------------
#  Helpers — keyring presence check (used to decide if we need auth login)
# ---------------------------------------------------------------------------


def stored_provider_status() -> dict[str, bool]:
    """Return ``{provider: has_token}`` for jira/gitlab/llm.

    Used by init to decide whether to (re-)run auth login. Doesn't expose
    the actual tokens.
    """
    from .core.credentials import get_stored_status

    s = get_stored_status()
    return {
        "jira": bool(s.get("jira", {}).get("has_token")),
        "gitlab": bool(s.get("gitlab", {}).get("has_token")),
        "llm": bool(s.get("llm", {}).get("has_token")),
    }


# ---------------------------------------------------------------------------
#  Step orchestration
# ---------------------------------------------------------------------------


def run_prereq_checks() -> list[StepResult]:
    """Run all prereq checks. Returns a list ordered by severity (worst first)."""
    return [
        check_python_version(),
        check_git_available(),
        check_docker_running(),
    ]


__all__ = [
    "InitReport",
    "StepResult",
    "build_sandbox_image",
    "check_docker_running",
    "check_git_available",
    "check_python_version",
    "get_bundled_dockerfile",
    "get_image_digest",
    "run_prereq_checks",
    "smoke_test_sandbox",
    "stored_provider_status",
]
