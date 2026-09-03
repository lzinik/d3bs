"""Driver factory dispatch + generic driver through real agents + the engine."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from d3bs.core.agent_loader import load_agent
from d3bs.core.config import DevflowConfig, LLMConfig
from d3bs.core.drivers import OpenAICompatDriver, build_driver
from d3bs.core.pipeline import StageSpec
from d3bs.core.workflow.actions import ActionContext
from d3bs.core.workflow.schema import load_workflow

from .test_openai_compat_driver import _resp, _tc
from .test_workflow_engine import _engine

# ---------------------------------------------------------------------------
#  build_driver dispatch
# ---------------------------------------------------------------------------


def test_build_driver_openai_compatible_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("D3BS_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "env-key")
    cfg = DevflowConfig(
        llm=LLMConfig(provider="openai-compatible", model="qwen2.5:3b",
                      base_url="http://localhost:11434/v1")
    )
    # H4: a loopback http:// base_url only passes construction-time
    # validation when the caller asserts it is operator-controlled (the
    # Ollama case this literally is) — see core/urlpolicy.py.
    driver = build_driver(cfg, trusted_operator_config=True)
    assert isinstance(driver, OpenAICompatDriver)
    assert driver._base_url == "http://localhost:11434/v1"  # noqa: SLF001
    assert driver._api_key == "env-key"  # noqa: SLF001
    assert driver._default_model == "qwen2.5:3b"  # noqa: SLF001


def test_build_driver_openai_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("D3BS_API_KEY", "OPENAI_API_KEY", "D3BS_LLM_BASE_URL"):
        monkeypatch.delenv(var, raising=False)
    cfg = DevflowConfig(llm=LLMConfig(provider="openai-compatible"))
    driver = build_driver(cfg)
    assert isinstance(driver, OpenAICompatDriver)
    assert driver._base_url == "https://api.openai.com/v1"  # noqa: SLF001
    assert driver._api_key is None  # noqa: SLF001


def test_build_driver_anthropic_returns_claude_driver() -> None:
    pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")
    from d3bs.core.stage_runner import ClaudeSdkDriver

    driver = build_driver(DevflowConfig())
    assert isinstance(driver, ClaudeSdkDriver)


def test_workflow_runtime_build_stage_runner_dispatches_generic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from d3bs.workflow_runtime import build_stage_runner

    # H4: build_stage_runner has no trust context of its own to pass
    # build_driver — allowlist the fake test host (deployment-level env
    # var) rather than have this dispatch test depend on a real DNS
    # lookup for "x.example" resolving (or not).
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "x.example")
    cfg = DevflowConfig(
        llm=LLMConfig(provider="openai-compatible", base_url="http://x.example/v1")
    )
    runner = build_stage_runner(cfg)
    assert callable(runner)  # the dispatcher wrapping the generic driver


async def test_dispatcher_still_routes_builtin_runners(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from d3bs.workflow_runtime import build_stage_runner

    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "x.example")
    cfg = DevflowConfig(
        llm=LLMConfig(provider="openai-compatible", base_url="http://x.example/v1")
    )
    runner = build_stage_runner(cfg)
    stage = StageSpec(id="diff_capture", runner="builtin:diff_capture")
    result = await runner(stage, None, {}, None)  # no sandbox -> runner errors
    assert result.status == "failed"
    assert result.error is not None and "sandbox" in result.error.lower()


# ---------------------------------------------------------------------------
#  Real builtin agent spec through the generic driver
# ---------------------------------------------------------------------------


async def test_real_ticket_reader_spec_through_generic_driver() -> None:
    """Loads the REAL ticket_reader (prompt template + whitelist) and runs it
    through the generic driver against a scripted endpoint."""
    requests: list[dict[str, Any]] = []
    script = [
        _resp(tool_calls=[_tc("record_ticket_analysis", {
            "summary": "Fix the README typo in the installation heading.",
            "acceptance_criteria": ["README.md fixed"],
            "entities": ["README.md"],
            "requires_human": False,
            "requires_human_reason": "",
        })], usage={"prompt_tokens": 50, "completion_tokens": 9}),
        _resp(text="done"),
    ]

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(json.loads(request.content))
        return httpx.Response(200, json=script.pop(0))

    driver = OpenAICompatDriver(
        base_url="http://llm.example/v1",
        default_model="test-model",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    ticket = {"id": "T-1", "title": "Fix typo", "body": "Instalation -> Installation",
              "labels": [], "status": "open"}
    spec = load_agent("ticket_reader", parameters={"ticket": ticket})
    stage = StageSpec(id="ticket_reader", agent="ticket_reader")
    result = await driver(stage, spec, {"ticket": ticket}, None)

    assert result.status == "ok"
    assert result.outputs["summary"].startswith("Fix the README typo")
    assert result.token_usage == {
        "input_tokens": 50, "output_tokens": 9, "cache_read_input_tokens": 0,
        "requests_made": 2,  # M3/17: always reported alongside token counts
    }
    # the real prompt rendered with the real ticket, and only the real
    # whitelist was offered. H6: the ticket title/body are untrusted Jira
    # content — they're fenced into the user turn, not the system prompt.
    assert "Fix typo" not in requests[0]["messages"][0]["content"]
    assert "Fix typo" in requests[0]["messages"][1]["content"]
    assert requests[0]["messages"][1]["role"] == "user"
    assert [t["function"]["name"] for t in requests[0]["tools"]] == ["record_ticket_analysis"]


# ---------------------------------------------------------------------------
#  Engine integration: babysitter diagnose node via the generic driver
# ---------------------------------------------------------------------------


async def test_babysitter_diagnose_via_generic_driver() -> None:
    """Full engine run of ci_babysitter where the diagnose agent node executes
    through OpenAICompatDriver (real agent_resolver, scripted endpoint)."""
    summary = "CI is red on this PR: merge conflicts with the target branch."

    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        # first turn: diagnose; second: stop
        if not any(m["role"] == "tool" for m in body["messages"]):
            return httpx.Response(200, json=_resp(tool_calls=[_tc(
                "record_ci_diagnosis",
                {"summary": summary, "likely_cause": "conflicts",
                 "suggested_commands": [], "confidence": "high"},
            )]))
        return httpx.Response(200, json=_resp(text="done"))

    generic = OpenAICompatDriver(
        base_url="http://llm.example/v1",
        default_model="test-model",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    engine, store, registry, _, clock = _engine()
    # swap the engine's stage runner + agent resolver for the real thing
    engine._stage_runner = generic  # noqa: SLF001
    engine._agent_resolver = lambda name, params: load_agent(name, parameters=params)  # noqa: SLF001

    checks = iter([
        {"provider": "github", "mr_state": "opened", "ci_status": "failed",
         "has_conflicts": True, "approved": None, "behind_count": 3},
        {"provider": "github", "mr_state": "merged", "ci_status": "success",
         "has_conflicts": False, "approved": None, "behind_count": 0},
    ])
    comments: list[str] = []

    async def check_mr(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return next(checks)

    async def post(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        comments.append(args["body"])
        return {"posted": True}

    registry.register("repo.check_mr", check_mr, idempotent=True)
    registry.register("repo.post_mr_comment", post, idempotent=False)

    doc = load_workflow("ci_babysitter")
    run_id = await engine.start_run(
        doc, {"repo_host": "github.com", "repo_path": "lzinik/d3bs", "mr_id": "9"}
    )
    handle = await engine.execute(run_id)
    while handle.status == "parked":
        clock.advance(301)
        handle = await engine.resume(run_id)

    assert handle.status == "done"
    assert comments == [summary]  # the generic-driver diagnosis got posted
    counts = await store.counts(run_id)
    assert counts["llm_calls"] == 1
