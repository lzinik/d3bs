"""LIVE exit leg D: Gemini CLI runs the exported ci_babysitter pack.

The pack's `.gemini/settings.json` registers the `d3bs-runtime` sidecar
(verified live: a `gemini-extension.json` at the pack root registers
NOTHING — that was the pre-verification bug); `GEMINI.md` is auto-loaded
context; `--skip-trust` grants workspace trust for the session and
`--approval-mode yolo` auto-approves the sidecar's tools.

Opt-in only: `GEMINI_LIVE=1` AND a `GEMINI_API_KEY` (Google retired the
individual Code Assist OAuth tier this CLI used — an AI Studio key is
the supported non-interactive auth). Assertions are on the state file,
never prose.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from ._helpers import assert_babysitter_state, github_token, harness_env, merged_pr, run_prompt

pytestmark = [pytest.mark.slow]

if os.environ.get("GEMINI_LIVE") != "1":
    pytest.skip("opt-in via GEMINI_LIVE=1 (spends Gemini API quota)",
                allow_module_level=True)
if not os.environ.get("GEMINI_API_KEY"):
    pytest.skip("GEMINI_API_KEY required (aistudio.google.com)",
                allow_module_level=True)

GEMINI = shutil.which("gemini")
CMD = [GEMINI] if GEMINI else ["npx", "-y", "@google/gemini-cli"]

TOKEN = github_token()
if not TOKEN:
    pytest.skip("no GitHub token available", allow_module_level=True)


def test_gemini_cli_runs_exported_babysitter_pack(tmp_path: Path) -> None:
    from d3bs.core.workflow.schema import load_workflow
    from d3bs.export import export_pack

    repo, pr = merged_pr()
    pack = tmp_path / "pack"
    export_pack(load_workflow("ci_babysitter"), pack, formats={"gemini"})

    proc = subprocess.run(
        [
            *CMD,
            "-p", run_prompt(repo, pr),
            "--skip-trust",
            "--approval-mode", "yolo",
            "--allowed-mcp-server-names", "d3bs",
        ],
        cwd=pack,
        env=harness_env(TOKEN),
        capture_output=True,
        text=True,
        timeout=420,
        stdin=subprocess.DEVNULL,
    )
    assert proc.returncode == 0, f"gemini failed:\n{proc.stderr[-3000:]}"
    assert_babysitter_state(pack, harness_tail=proc.stdout)
