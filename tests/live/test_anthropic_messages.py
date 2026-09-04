"""LIVE Anthropic Messages driver verification (PR 3.4 / decision #11).

The Messages adapter's real-API leg: an actual agent stage runs through
``AnthropicMessagesDriver`` against the genuine Anthropic API — plain
HTTP, no SDK/OAuth involved (that is the Claude Code harness's job,
covered by `test_export_claude_harness.py`). One recorder-tool turn and
one native-tool turn, mirroring `test_ollama_driver.py`'s
mechanics-only assertions (tool-calling protocol works, the recorder
captured schema-valid output, the StageResult is ok) — output *quality*
is out of scope here, this proves the wire format, not model quality.

Opt-in: ``ANTHROPIC_LIVE=1`` + ``ANTHROPIC_API_KEY`` (or ``D3BS_API_KEY``).
Auto-skips otherwise, so CI and keyless machines stay green — this PR
ships with no Anthropic API key on the development machine, so this leg
is unverified here (see the PR report).
"""

from __future__ import annotations

import os

import pytest

pytestmark = [pytest.mark.slow]

ANTHROPIC_LIVE = os.environ.get("ANTHROPIC_LIVE") == "1"
API_KEY = os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("D3BS_API_KEY")
MODEL = os.environ.get("ANTHROPIC_LIVE_MODEL", "claude-sonnet-5")

if not ANTHROPIC_LIVE or not API_KEY:
    pytest.skip(
        "set ANTHROPIC_LIVE=1 and ANTHROPIC_API_KEY to run the live "
        "Anthropic Messages leg",
        allow_module_level=True,
    )

from d3bs.core.agent_loader import load_agent
from d3bs.core.drivers.anthropic_messages import AnthropicMessagesDriver
from d3bs.core.pipeline import StageSpec
from d3bs.core.tools import CIDiagnosisArgs

CHECK_PAYLOAD = {
    "provider": "github",
    "mr_state": "opened",
    "ci_status": "failed",
    "has_conflicts": True,
    "approved": None,
    "behind_count": 7,
}


async def test_real_ci_failure_analyst_through_anthropic_messages() -> None:
    """One recorder-tool turn: the model calls record_ci_diagnosis and
    the arguments pass Pydantic validation end to end."""
    driver = AnthropicMessagesDriver(
        base_url="https://api.anthropic.com", api_key=API_KEY,
        default_model=MODEL, request_timeout=120.0,
    )
    params = {"repo_path": "lzinik/d3bs", "mr_id": "9", "check": CHECK_PAYLOAD}
    spec = load_agent("ci_failure_analyst", parameters=params)
    stage = StageSpec(id="diagnose", agent="ci_failure_analyst")

    result = await driver(stage, spec, params, None)

    assert result.status == "ok", f"error={result.error}"
    assert result.outputs, "the model never made a valid recorder call"
    diagnosis = CIDiagnosisArgs.model_validate(
        {k: v for k, v in result.outputs.items() if k in CIDiagnosisArgs.model_fields}
    )
    assert len(diagnosis.summary) >= 30
    assert diagnosis.confidence in ("low", "medium", "high")
    assert result.token_usage is not None
    assert result.token_usage["input_tokens"] > 0
    assert result.token_usage["output_tokens"] > 0


async def test_native_read_tool_through_anthropic_messages(tmp_path: object) -> None:
    """One native-tool turn: the model uses Read (an Anthropic
    ``tool_use`` block dispatched through NativeToolbox, not a recorder)
    to answer from a file's real content — proves the native-tool wire
    path (tool_use -> sandbox-free local execution -> tool_result), not
    just the recorder path."""
    from pathlib import Path
    from typing import Any

    from d3bs.core.agent_loader import AgentSpec
    from d3bs.core.sandbox import ExecResult

    class _FakeSandbox:
        def __init__(self, workspace: str) -> None:
            self._ws = workspace

        def workspace_path(self) -> str:
            return self._ws

        async def exec(self, command: str, timeout: float = 60.0, env: Any = None) -> ExecResult:
            return ExecResult(0, "", "")

    workdir = Path(str(tmp_path))
    (workdir / "secret_number.txt").write_text("The secret number is 42.")

    driver = AnthropicMessagesDriver(
        base_url="https://api.anthropic.com", api_key=API_KEY,
        default_model=MODEL, request_timeout=120.0, include_assistant_text=True,
    )
    spec = AgentSpec(
        name="live_reader",
        description="reads a file and reports what it says",
        prompt=(
            "Use the Read tool to read secret_number.txt in the workspace, "
            "then reply in plain text with exactly the number it contains. "
            "Do not call any other tool."
        ),
        prompt_template="",
        tools=["Read"],
        max_iterations=4,
    )
    stage = StageSpec(id="read_secret", agent="live_reader")
    result = await driver(stage, spec, {}, _FakeSandbox(str(workdir)))

    assert result.status == "ok", f"error={result.error}"
    assistant_text = result.outputs.get("assistant_text", "")
    assert "42" in assistant_text, f"model never read the file correctly: {assistant_text!r}"
