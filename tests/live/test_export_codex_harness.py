"""LIVE exit leg C: Codex CLI runs the exported ci_babysitter pack.

Runs against a THROWAWAY ``CODEX_HOME`` (the user's real ``~/.codex``
is never touched) whose ``config.toml`` carries the pack's
``mcp_servers.d3bs`` entry plus a model provider:

- default: a custom OpenAI-compatible provider on Anthropic's endpoint
  (``ANTHROPIC_API_KEY`` required; model ``CODEX_LIVE_MODEL`` or
  claude-sonnet-5) — verified plumbing; small local models
  (qwen2.5:3b via the built-in ollama provider) loop on malformed tool
  calls under Codex's scaffolding and are not worth gating on.
- override: set ``CODEX_LIVE_PROVIDER=ollama`` +
  ``CODEX_LIVE_MODEL=<model>`` to drive a capable local model instead
  (no key needed).

Two gotchas found during live verification, both encoded here:
``codex exec`` blocks reading stdin when it is not a tty (hence
``stdin=DEVNULL``), and the sidecar needs a sandbox mode that allows
network (hence the bypass flag — this test is itself the sandbox).

Opt-in only (``CODEX_LIVE=1``). Assertions are on the state file.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from ._helpers import assert_babysitter_state, github_token, harness_env, merged_pr, run_prompt

pytestmark = [pytest.mark.slow]

if os.environ.get("CODEX_LIVE") != "1":
    pytest.skip("opt-in via CODEX_LIVE=1 (spends model tokens)",
                allow_module_level=True)

PROVIDER = os.environ.get("CODEX_LIVE_PROVIDER", "anthropic-compat")
MODEL = os.environ.get("CODEX_LIVE_MODEL", "claude-sonnet-5")
if PROVIDER == "anthropic-compat" and not os.environ.get("ANTHROPIC_API_KEY"):
    pytest.skip(
        "ANTHROPIC_API_KEY required for the default anthropic-compat "
        "provider (or set CODEX_LIVE_PROVIDER=ollama + CODEX_LIVE_MODEL)",
        allow_module_level=True,
    )

CODEX = shutil.which("codex")
CMD = [CODEX] if CODEX else ["npx", "-y", "@openai/codex"]

TOKEN = github_token()
if not TOKEN:
    pytest.skip("no GitHub token available", allow_module_level=True)

_CONFIG_ANTHROPIC = """\
model = "{model}"
model_provider = "anthropic-compat"

[model_providers.anthropic-compat]
name = "Anthropic (OpenAI-compatible endpoint)"
base_url = "https://api.anthropic.com/v1"
env_key = "ANTHROPIC_API_KEY"
wire_api = "chat"

{mcp}"""

_CONFIG_OLLAMA = """\
model = "{model}"
model_provider = "ollama"

{mcp}"""


def test_codex_cli_runs_exported_babysitter_pack(tmp_path: Path) -> None:
    from d3bs.core.workflow.schema import load_workflow
    from d3bs.export import export_pack

    repo, pr = merged_pr()
    pack = tmp_path / "pack"
    export_pack(load_workflow("ci_babysitter"), pack, formats={"codex"})

    codex_home = tmp_path / "codex-home"
    codex_home.mkdir()
    template = _CONFIG_OLLAMA if PROVIDER == "ollama" else _CONFIG_ANTHROPIC
    codex_home.joinpath("config.toml").write_text(
        template.format(model=MODEL, mcp=(pack / "mcp.codex.toml").read_text())
    )

    proc = subprocess.run(
        [
            *CMD,
            "exec",
            "--skip-git-repo-check",
            "--dangerously-bypass-approvals-and-sandbox",
            run_prompt(repo, pr),
        ],
        cwd=pack,
        env=harness_env(TOKEN, CODEX_HOME=str(codex_home)),
        capture_output=True,
        text=True,
        timeout=420,
        stdin=subprocess.DEVNULL,
    )
    assert proc.returncode == 0, f"codex failed:\n{proc.stderr[-3000:]}"
    assert_babysitter_state(pack, harness_tail=proc.stdout)
