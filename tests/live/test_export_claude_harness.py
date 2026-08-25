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

import json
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


def _github_token() -> str | None:
    token = os.environ.get("GITHUB_TOKEN")
    if token:
        return token
    try:
        out = subprocess.run(
            ["gh", "auth", "token"], capture_output=True, text=True, timeout=10
        )
        return out.stdout.strip() or None
    except Exception:
        return None


TOKEN = _github_token()
if not TOKEN:
    pytest.skip("no GitHub token available", allow_module_level=True)


def _merged_pr() -> tuple[str, str]:
    repo = subprocess.run(
        ["gh", "repo", "view", "--json", "nameWithOwner", "-q", ".nameWithOwner"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    number = subprocess.run(
        ["gh", "pr", "list", "--state", "merged", "--limit", "1",
         "--json", "number", "-q", ".[0].number"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    assert repo and number, "need a merged PR to target"
    return repo, number


def test_claude_code_runs_exported_babysitter_pack(tmp_path: Path) -> None:
    from d3bs.core.workflow.schema import load_workflow
    from d3bs.export import export_pack

    repo, pr = _merged_pr()
    pack = tmp_path / "pack"
    export_pack(load_workflow("ci_babysitter"), pack, formats={"claude"})

    venv_bin = str(Path(sys.executable).parent)  # d3bs-runtime lives here
    env = {
        **os.environ,
        "GITHUB_TOKEN": TOKEN,
        "PATH": venv_bin + os.pathsep + os.environ.get("PATH", ""),
    }
    prompt = (
        "You are executing an exported d3bs workflow. Read runbook.md and "
        f"execute it for inputs repo_host=github.com repo_path={repo} "
        f"mr_id={pr}. If the runbook routes you to the timer node, stop "
        "instead and report the current state."
    )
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
    state_file = pack / ".d3bs-run.json"
    assert state_file.is_file(), (
        f"no state file written; claude stdout tail:\n{proc.stdout[-2000:]}"
    )
    state = json.loads(state_file.read_text())
    detail = json.dumps(state, indent=1)[:2000]
    assert state["workflow"] == "ci_babysitter", detail
    check = state["nodes"].get("check")
    assert check is not None and check["status"] == "ok", detail
    # Mechanics-only (model variance tolerated): the run terminating "done"
    # via the first routing rule IS the proof a real merged-state check
    # happened through d3bs-runtime; when the model echoed the tool result
    # into the checkpoint, verify it too.
    mr_state = (check.get("outputs") or {}).get("mr_state")
    assert mr_state in (None, "merged"), detail
    assert state["status"] == "done", detail
    # side-effect-free by construction: no comment was posted
    assert "report" not in state["nodes"], detail
