"""/api/builder endpoints via the app.state.builder_stage_runner seam."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from d3bs.api import create_app
from d3bs.core.pipeline import StageResult

from .test_api_auth import TOKEN, make_client, make_runtime_builder  # noqa: F401
from .test_api_runs import AUTH, _registry
from .test_builder import ScriptedBuilderRunner, _ir_dump

PLAN_OUT = {
    "summary": "Watch the PR",
    "trigger_type": "manual",
    "trigger_provider": "",
    "steps": [
        {"description": "check CI", "kind": "action", "agent": "", "action": "repo.check_mr"}
    ],
    "assumptions": [],
    "clarifying_questions": ["which repo host?"],
}


def _app(tmp_path: Path, runner: Any) -> Any:
    app = create_app(
        runtime_builder=make_runtime_builder(tmp_path, registry=_registry()),
        token=TOKEN,
    )
    app.state.builder_stage_runner = runner
    return app


async def test_plan_endpoint(tmp_path: Path) -> None:
    runner = ScriptedBuilderRunner([PLAN_OUT])
    app = _app(tmp_path, runner)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/plan", headers=AUTH, json={"description": "watch my PR"}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["plan"]["summary"] == "Watch the PR"
        assert body["plan"]["clarifying_questions"] == ["which repo host?"]
        assert body["token_usage"]["input_tokens"] == 100
        # grounding: the prompt carried the real merged agents catalog
        assert "ci_failure_analyst" in runner.prompts[0]
        assert "repo.check_mr" not in ("",)  # sanity


def _endpoint_ir() -> dict[str, Any]:
    """IR valid against the ENDPOINT's real context: the test registry
    registers only `x.a`, and agents come from the real builtin
    catalog."""
    ir = _ir_dump()
    for node in ir["nodes"]:
        if node["kind"] == "action":
            node["action"] = "x.a"
            node["params"] = {}
    return ir


async def test_generate_endpoint_ok_and_shape(tmp_path: Path) -> None:
    runner = ScriptedBuilderRunner([_endpoint_ir()])
    app = _app(tmp_path, runner)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/generate",
            headers=AUTH,
            json={"description": "watch my PR", "plan": PLAN_OUT},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["name_suggestion"] == "pr_watch"
        assert body["yaml"].startswith("workflow: pr_watch")
        assert body["doc"]["limits"]["max_llm_calls"] == 3
        assert {e["kind"] for e in body["needs_setup"]} >= {"connector", "trigger_input"}
        assert body["repair_rounds"] == 0
        # the approved plan was carried into the prompt
        assert "Watch the PR" in runner.prompts[0]
        # few-shots grounded (templates ship with the package)
        assert "Example workflow" in runner.prompts[0]

        # the generated YAML round-trips through the real validate endpoint
        val = (
            await client.post(
                "/api/workflows/validate", headers=AUTH, json={"yaml": body["yaml"]}
            )
        ).json()
        assert val["ok"] is True, val


async def test_generate_endpoint_degrades_with_errors(tmp_path: Path) -> None:
    bad = _ir_dump(
        nodes=[{"id": "a", "kind": "agent", "agent": "ghost_agent"}],
        edges=[{"from": "a", "to": "done"}],
    )
    runner = ScriptedBuilderRunner([bad, bad, bad])
    app = _app(tmp_path, runner)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/generate", headers=AUTH, json={"description": "x"}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is False and body["repair_rounds"] == 3
        assert any("ghost_agent" in e for e in body["errors"])


async def test_instructions_endpoint(tmp_path: Path) -> None:
    out = {
        "instructions": "Summarize {{ report }}.",
        "suggested_tools": ["Read"],
        "suggested_description": "summarizes reports",
    }
    runner = ScriptedBuilderRunner([out])
    app = _app(tmp_path, runner)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/instructions",
            headers=AUTH,
            json={
                "description": "summarize reports",
                "agent": {"name": "summarizer", "tools": ["Read"], "parameters": ["report"]},
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["parameters_detected"] == ["report"]
        assert "report" in runner.prompts[0]  # parameters carried into the prompt


async def test_builder_error_maps_to_502(tmp_path: Path) -> None:
    class FailingRunner:
        async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
            return StageResult(status="failed", error="driver exploded")

    app = _app(tmp_path, FailingRunner())
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post(
            "/api/builder/plan", headers=AUTH, json={"description": "x"}
        )
        assert resp.status_code == 502
        # H4: the underlying error (which can carry an attacker-controlled
        # upstream LLM response body when base_url is tenant-supplied) no
        # longer reaches the response body — only a generic message plus
        # a correlation id the operator can grep for in the server log.
        detail = resp.json()["detail"]
        assert "driver exploded" not in detail
        assert re.fullmatch(r"builder failed: upstream LLM error \[ref [0-9a-f]{12}\]", detail)


async def test_builder_requires_auth(tmp_path: Path) -> None:
    app = _app(tmp_path, ScriptedBuilderRunner([]))
    async with app.router.lifespan_context(app), make_client(app) as client:
        for path in ("/api/builder/plan", "/api/builder/generate", "/api/builder/instructions"):
            resp = await client.post(path, json={"description": "x"})
            assert resp.status_code == 401, path
