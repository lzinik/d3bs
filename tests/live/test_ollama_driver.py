"""LIVE generic-driver verification against a local Ollama model.

The Phase-2 exit criterion's real-model leg: an actual agent stage runs
through OpenAICompatDriver against a genuine non-Anthropic model
(qwen2.5:3b via Ollama's OpenAI-compatible endpoint) on this machine.

Assertions are MECHANICS-ONLY by design: the tool-calling protocol
works, the recorder captured schema-valid output, the StageResult is ok.
Output *quality* is explicitly out of scope — a 3B local model is not
comparable to frontier models; quality-across-models is the roadmap's
later eval-harness concern.

Auto-skips when no Ollama server is reachable at localhost:11434, so CI
and keyless machines stay green.
"""

from __future__ import annotations

import pytest

pytestmark = [pytest.mark.requires_ollama, pytest.mark.slow]

import httpx  # noqa: E402

OLLAMA_BASE = "http://localhost:11434/v1"
MODEL = "qwen2.5:3b"


def _ollama_available() -> bool:
    try:
        resp = httpx.get(f"{OLLAMA_BASE}/models", timeout=2.0)
        return resp.status_code == 200 and MODEL in resp.text
    except Exception:
        return False


if not _ollama_available():
    pytest.skip(
        f"no Ollama server with {MODEL} at {OLLAMA_BASE}",
        allow_module_level=True,
    )

from d3bs.core.agent_loader import load_agent  # noqa: E402
from d3bs.core.drivers.openai_compat import OpenAICompatDriver  # noqa: E402
from d3bs.core.pipeline import StageSpec  # noqa: E402
from d3bs.core.tools import CIDiagnosisArgs  # noqa: E402

CHECK_PAYLOAD = {
    "provider": "github",
    "mr_state": "opened",
    "ci_status": "failed",
    "has_conflicts": True,
    "approved": None,
    "behind_count": 7,
}


async def test_real_ci_failure_analyst_through_ollama() -> None:
    driver = OpenAICompatDriver(
        base_url=OLLAMA_BASE,
        api_key="ollama",  # dummy — Ollama ignores auth
        default_model=MODEL,
        request_timeout=120.0,
    )
    params = {"repo_path": "lzinik/d3bs", "mr_id": "9", "check": CHECK_PAYLOAD}
    spec = load_agent("ci_failure_analyst", parameters=params)
    stage = StageSpec(id="diagnose", agent="ci_failure_analyst")

    result = await driver(stage, spec, params, None)

    # Mechanics: the model made a record_ci_diagnosis call that passed
    # Pydantic validation and landed in the capture.
    assert result.status == "ok", f"error={result.error}"
    assert result.outputs, "the model never made a valid recorder call"
    # Re-validating proves the outputs are schema-faithful end to end.
    diagnosis = CIDiagnosisArgs.model_validate(
        {k: v for k, v in result.outputs.items() if k in CIDiagnosisArgs.model_fields}
    )
    assert len(diagnosis.summary) >= 30
    assert diagnosis.confidence in ("low", "medium", "high")
    # a real model produced real token accounting
    assert result.token_usage is not None
    assert result.token_usage["input_tokens"] > 0
    assert result.token_usage["output_tokens"] > 0


async def test_engine_agent_node_through_ollama() -> None:
    """A minimal workflow doc whose single agent node runs live via Ollama."""
    from unittest.mock import MagicMock

    from d3bs.core.config import DevflowConfig, LLMConfig
    from d3bs.core.workflow.actions import ActionRegistry
    from d3bs.core.workflow.engine import WorkflowEngine
    from d3bs.core.workflow.schema import load_workflow_doc
    from d3bs.core.workflow.store import WorkflowStore
    from d3bs.workflow_runtime import build_stage_runner

    config = DevflowConfig(
        llm=LLMConfig(provider="openai-compatible", model=MODEL, base_url=OLLAMA_BASE,
                      api_key="ollama")
    )
    engine = WorkflowEngine(
        store=WorkflowStore(":memory:"),
        registry=ActionRegistry(),
        stage_runner=build_stage_runner(config),
        agent_resolver=lambda name, params: load_agent(name, parameters=params),
        sandbox_factory=lambda: MagicMock(),
        config=config,
    )
    doc = load_workflow_doc(
        {
            "workflow": "live_diagnose",
            "trigger": {"type": "manual", "inputs": {"check": "!required"}},
            "nodes": [
                {"id": "diagnose", "type": "agent", "agent": "ci_failure_analyst",
                 "inputs": {"repo_path": "lzinik/d3bs", "mr_id": "9",
                            "check": "$trigger.check"}},
            ],
            "edges": [
                {"from": "diagnose", "to": "done", "if": "$nodes.diagnose.status == 'ok'"},
                {"from": "diagnose", "to": "failed"},
            ],
            "limits": {"max_node_executions": 3, "max_duration": "10m", "max_llm_calls": 3},
        }
    )
    run_id = await engine.start_run(doc, {"check": CHECK_PAYLOAD})
    handle = await engine.execute(run_id)
    assert handle.status == "done", f"reason={handle.reason}"
    rows = await engine._store.list_executions(run_id)  # noqa: SLF001
    assert rows[0].status == "ok"
    assert rows[0].outputs.get("summary")
    assert rows[0].node_kind == "agent"
