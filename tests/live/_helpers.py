"""Shared plumbing for the live export-harness legs.

Every leg follows the same recipe: export the ci_babysitter pack, aim
it at a MERGED PR (deterministic, side-effect-free — the first routing
rule terminates the run and no comment can legitimately be posted),
drive a real foreign harness process, then assert on the STATE FILE
the sidecar wrote — never on model prose.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any


def github_token() -> str | None:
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


def merged_pr() -> tuple[str, str]:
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


def harness_env(token: str, **extra: str) -> dict[str, str]:
    """Env for a harness subprocess: venv bin prepended so `d3bs-runtime`
    resolves, GitHub token for the sidecar's check action."""
    venv_bin = str(Path(sys.executable).parent)
    return {
        **os.environ,
        "GITHUB_TOKEN": token,
        "PATH": venv_bin + os.pathsep + os.environ.get("PATH", ""),
        **extra,
    }


def run_prompt(repo: str, pr: str) -> str:
    return (
        "You are executing an exported d3bs workflow. Read runbook.md and "
        f"execute it for inputs repo_host=github.com repo_path={repo} "
        f"mr_id={pr}. If the runbook routes you to the timer node, stop "
        "instead and report the current state."
    )


def assert_babysitter_state(pack: Path, *, harness_tail: str = "") -> None:
    """The ground-truth check shared by every leg: the sidecar's state
    file shows a real merged-state check that terminated `done` with no
    comment posted."""
    state_file = pack / ".d3bs-run.json"
    assert state_file.is_file(), (
        f"no state file written; harness output tail:\n{harness_tail[-2000:]}"
    )
    state: dict[str, Any] = json.loads(state_file.read_text())
    detail = json.dumps(state, indent=1)[:2000]
    assert state["workflow"] == "ci_babysitter", detail
    check = state["nodes"].get("check")
    assert check is not None and check["status"] == "ok", detail
    mr_state = (check.get("outputs") or {}).get("mr_state")
    assert mr_state in (None, "merged"), detail
    assert state["status"] == "done", detail
    assert "report" not in state["nodes"], detail
