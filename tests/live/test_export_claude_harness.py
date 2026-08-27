"""LIVE exit leg A: Claude Code headless runs the exported ci_babysitter pack.

A real foreign harness (a different process, a different agent loop — the
user's own Claude Code install) reads the pack's runbook, launches the
d3bs-runtime sidecar from `.mcp.json`, performs a REAL GitHub API check
through it, and checkpoints state. The target is a MERGED PR, so the run
is deterministic and side-effect-free: the first routing rule terminates
it (`mr_state in ['merged','closed']` → done) and no comment can
legitimately be posted.

Opt-in only (`CLAUDE_LIVE=1`) — it spends the user's Claude subscription
tokens. Assertions are on the STATE FILE the sidecar wrote, never on the
model's prose.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.requires_claude_cli, pytest.mark.slow]

if os.environ.get("CLAUDE_LIVE") != "1":
    pytest.skip("opt-in via CLAUDE_LIVE=1 (spends subscription tokens)",
                allow_module_level=True)
if shutil.which("claude") is None:
    pytest.skip("claude CLI not on PATH", allow_module_level=True)


from ._helpers import assert_babysitter_state, github_token, merged_pr, run_prompt

TOKEN = github_token()
if not TOKEN:
    pytest.skip("no GitHub token available", allow_module_level=True)


def test_claude_code_runs_exported_babysitter_pack(tmp_path: Path) -> None:
    from d3bs.core.workflow.schema import load_workflow
    from d3bs.export import export_pack

    repo, pr = merged_pr()
    pack = tmp_path / "pack"
    export_pack(load_workflow("ci_babysitter"), pack, formats={"claude"})

    venv_bin = str(Path(sys.executable).parent)  # d3bs-runtime lives here
    env = {
        **os.environ,
        "GITHUB_TOKEN": TOKEN,
        "PATH": venv_bin + os.pathsep + os.environ.get("PATH", ""),
    }
    prompt = run_prompt(repo, pr)
    proc = subprocess.run(
        [
            "claude", "-p", prompt,
            "--mcp-config", ".mcp.json", "--strict-mcp-config",
            "--allowedTools", "mcp__d3bs",
            "--output-format", "json",
            "--max-turns", "25",
        ],
        cwd=pack,
        env=env,
        capture_output=True,
        text=True,
        timeout=420,
    )
    assert proc.returncode == 0, f"claude failed:\n{proc.stderr[-3000:]}"

    # The sidecar's state file is the ground truth — and its presence in the
    # pack dir also validates the launch-cwd assumption for stdio servers.
    assert_babysitter_state(pack, harness_tail=proc.stdout)
