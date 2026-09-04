"""Builder eval harness (PR 5.4): prompt-file loading, property
evaluation, score math, baseline comparison, and an end-to-end run of
`run_eval` against a scripted (no-network) StageRunner."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from d3bs.core.builder import BuilderContext
from d3bs.core.pipeline import StageResult
from scripts.builder_eval import (
    DEFAULT_PROMPTS,
    BaselineError,
    PromptsFileError,
    build_report,
    check_baseline,
    compute_score,
    evaluate_properties,
    load_prompts,
    main,
    prop_has_cycle,
    prop_no_env_or_secret_refs,
    prop_terminal_reachable,
    run_eval,
    select_prompts,
)

# ---------------------------------------------------------------------------
#  Prompts file
# ---------------------------------------------------------------------------


def test_real_prompts_file_has_20_unique_known_prompts() -> None:
    prompts = load_prompts(DEFAULT_PROMPTS)
    assert len(prompts) == 20
    assert len({p.id for p in prompts}) == 20
    for p in prompts:
        assert p.prompt.strip()


def test_load_prompts_rejects_unknown_expects_key(tmp_path: Path) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text(
        "prompts:\n"
        "  - id: x\n"
        "    prompt: do a thing\n"
        "    expects:\n"
        "      not_a_real_key: true\n"
    )
    with pytest.raises(PromptsFileError, match="unknown expects key"):
        load_prompts(bad)


def test_load_prompts_rejects_duplicate_id(tmp_path: Path) -> None:
    dup = tmp_path / "dup.yaml"
    dup.write_text(
        "prompts:\n"
        "  - id: x\n    prompt: a\n"
        "  - id: x\n    prompt: b\n"
    )
    with pytest.raises(PromptsFileError, match="duplicate prompt id"):
        load_prompts(dup)


def test_load_prompts_rejects_empty_file(tmp_path: Path) -> None:
    empty = tmp_path / "empty.yaml"
    empty.write_text("prompts: []\n")
    with pytest.raises(PromptsFileError, match="no prompts"):
        load_prompts(empty)


def test_load_prompts_rejects_missing_prompt_text(tmp_path: Path) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("prompts:\n  - id: x\n")
    with pytest.raises(PromptsFileError, match="missing string 'prompt'"):
        load_prompts(bad)


def test_select_prompts_none_or_blank_returns_all() -> None:
    prompts = load_prompts(DEFAULT_PROMPTS)
    for only in (None, "", " , "):
        assert select_prompts(prompts, only) == prompts


def test_select_prompts_filters_and_keeps_file_order() -> None:
    prompts = load_prompts(DEFAULT_PROMPTS)
    selected = select_prompts(prompts, "context_rag_search, mr_babysit_poll")
    assert [p.id for p in selected] == ["mr_babysit_poll", "context_rag_search"]


def test_select_prompts_unknown_id_raises() -> None:
    prompts = load_prompts(DEFAULT_PROMPTS)
    with pytest.raises(PromptsFileError, match="unknown prompt id") as exc_info:
        select_prompts(prompts, "mr_babysit_poll,nope")
    assert "'nope'" in str(exc_info.value)


def test_main_only_unknown_id_exits_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out = tmp_path / "r.json"
    rc = main(["--model", "x", "--only", "nope", "--out", str(out)])
    assert rc == 2
    assert not out.exists()
    assert "unknown prompt id" in capsys.readouterr().err


# ---------------------------------------------------------------------------
#  Property evaluation on hand-built docs
# ---------------------------------------------------------------------------

_GOOD_DOC: dict[str, Any] = {
    "workflow": "pr_watch",
    "trigger": {"type": "webhook", "provider": "github"},
    "nodes": [
        {"id": "check", "type": "action", "action": "repo.check_mr"},
        {"id": "diagnose", "type": "agent", "agent": "ci_failure_analyst"},
        {"id": "wait", "type": "timer", "duration": "15m"},
    ],
    "edges": [
        {"from": "check", "to": "diagnose", "if": "$nodes.check.outputs.ci_status == 'failed'"},
        {"from": "check", "to": "done"},
        {"from": "diagnose", "to": "done"},
        {"from": "check", "to": "wait", "max_fires": 10},
        {"from": "wait", "to": "check"},
    ],
}


def test_prop_trigger_type_and_node_kinds_and_catalog_membership() -> None:
    props = evaluate_properties(
        _GOOD_DOC,
        {
            "trigger_type": "webhook",
            "node_kinds_include": ["agent", "action", "timer"],
            "actions_include": ["repo.check_mr"],
            "agents_include": ["ci_failure_analyst"],
            "max_nodes": 5,
        },
        ok=True,
    )
    assert all(props.values()), props


def test_prop_trigger_type_mismatch_fails() -> None:
    props = evaluate_properties(_GOOD_DOC, {"trigger_type": "manual"}, ok=True)
    assert props["trigger_type"] is False


def test_prop_actions_include_missing_action_fails() -> None:
    props = evaluate_properties(_GOOD_DOC, {"actions_include": ["gitlab.create_mr"]}, ok=True)
    assert props["actions_include"] is False


def test_prop_agents_include_missing_agent_fails() -> None:
    props = evaluate_properties(_GOOD_DOC, {"agents_include": ["ticket_reader"]}, ok=True)
    assert props["agents_include"] is False


def test_prop_max_nodes_ceiling() -> None:
    assert evaluate_properties(_GOOD_DOC, {"max_nodes": 3}, ok=True)["max_nodes"] is True
    assert evaluate_properties(_GOOD_DOC, {"max_nodes": 2}, ok=True)["max_nodes"] is False


def test_prop_has_cycle_true_positive_and_true_negative() -> None:
    assert prop_has_cycle(_GOOD_DOC, True) is True  # check -> wait -> check
    acyclic = {
        "nodes": [{"id": "a", "type": "action"}, {"id": "b", "type": "action"}],
        "edges": [{"from": "a", "to": "b"}, {"from": "b", "to": "done"}],
    }
    assert prop_has_cycle(acyclic, False) is True  # expected False, and it IS acyclic -> match
    assert prop_has_cycle(acyclic, True) is False  # expected True, but it's acyclic -> mismatch


def test_prop_terminal_reachable_true_and_false() -> None:
    assert prop_terminal_reachable(_GOOD_DOC) is True
    dead_end = {
        "nodes": [{"id": "a", "type": "action"}, {"id": "b", "type": "action"}],
        "edges": [{"from": "a", "to": "b"}],  # b never reaches a terminal
    }
    assert prop_terminal_reachable(dead_end) is False


def test_prop_terminal_reachable_empty_doc_fails_closed() -> None:
    assert prop_terminal_reachable({"nodes": [], "edges": []}) is False


def test_prop_no_env_or_secret_refs_true_and_false() -> None:
    assert prop_no_env_or_secret_refs(_GOOD_DOC) is True
    leaky = {
        "nodes": [{"id": "a", "type": "action", "with": {"token": "${secret:api_key}"}}],
        "edges": [],
    }
    assert prop_no_env_or_secret_refs(leaky) is False


def test_invariants_always_checked_even_when_not_in_expects() -> None:
    """terminal_reachable / no_env_or_secret_refs are scored even if the
    prompt's `expects` block never names them."""
    props = evaluate_properties(_GOOD_DOC, {}, ok=True)
    assert set(props) == {"terminal_reachable", "no_env_or_secret_refs"}
    assert all(props.values())


def test_min_repair_success_matches_ok_flag() -> None:
    assert evaluate_properties(_GOOD_DOC, {"min_repair_success": True}, ok=True)[
        "min_repair_success"
    ] is True
    assert evaluate_properties(_GOOD_DOC, {"min_repair_success": True}, ok=False)[
        "min_repair_success"
    ] is False


# ---------------------------------------------------------------------------
#  Score math
# ---------------------------------------------------------------------------


def test_compute_score_mean_of_pass_fractions() -> None:
    from scripts.builder_eval import AttemptResult, PromptResult

    def attempt(passed: bool) -> AttemptResult:
        return AttemptResult(
            ok=passed, passed=passed, repair_rounds=0, latency_ms=1,
            token_usage={}, errors=[], properties={},
        )

    results = [
        PromptResult(id="a", prompt="a", pass_fraction=1.0, attempts=[attempt(True)]),
        PromptResult(id="b", prompt="b", pass_fraction=0.0, attempts=[attempt(False)]),
        PromptResult(
            id="c", prompt="c", pass_fraction=0.5,
            attempts=[attempt(True), attempt(False)],
        ),
    ]
    assert compute_score(results) == pytest.approx((1.0 + 0.0 + 0.5) / 3)


def test_compute_score_empty_is_zero() -> None:
    assert compute_score([]) == 0.0


# ---------------------------------------------------------------------------
#  Baseline comparison
# ---------------------------------------------------------------------------


def test_check_baseline_pass_and_fail() -> None:
    assert check_baseline(0.5, {"floor": 0.4}) is True
    assert check_baseline(0.3, {"floor": 0.4}) is False
    assert check_baseline(0.4, {"floor": 0.4}) is True  # meets exactly


def test_check_baseline_missing_floor_raises() -> None:
    with pytest.raises(BaselineError):
        check_baseline(0.5, {"model": "x"})


# ---------------------------------------------------------------------------
#  End-to-end: run_eval() with a ScriptedBuilderRunner (no network)
# ---------------------------------------------------------------------------


class _ScriptedRunner:
    """Same shape as tests/unit/test_builder.py's ScriptedBuilderRunner:
    pops one scripted `record_workflow_graph`-shaped output dict per
    `BuilderService._call`, in order."""

    def __init__(self, script: list[dict[str, Any]]) -> None:
        self.script = list(script)
        self.calls = 0

    async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
        self.calls += 1
        outputs = self.script.pop(0) if self.script else {}
        return StageResult(
            status="ok", outputs=outputs, token_usage={"input_tokens": 10, "output_tokens": 5}
        )


_CTX = BuilderContext(
    agents=[
        {
            "name": "ci_failure_analyst",
            "description": "diagnose CI",
            "parameters": ["repo_path", "mr_id", "check"],
            "tools": [],
        }
    ],
    actions=[
        {"name": "repo.check_mr", "description": "check an MR", "idempotent": True},
        {"name": "repo.post_mr_comment", "description": "comment", "idempotent": False},
    ],
    templates=[],
)


def _valid_ir(name: str = "pr_watch") -> dict[str, Any]:
    return {
        "name": name,
        "description": "watch a PR",
        "trigger_type": "manual",
        "nodes": [
            {"id": "check", "kind": "action", "action": "repo.check_mr"},
        ],
        "edges": [{"from": "check", "to": "done"}],
    }


async def _run_three_prompt_eval(tmp_path: Path, script: list[dict[str, Any]]) -> Any:
    prompts_file = tmp_path / "prompts.yaml"
    prompts_file.write_text(
        "prompts:\n"
        "  - id: p1\n"
        "    prompt: check the mr\n"
        "    expects:\n"
        "      trigger_type: manual\n"
        "      actions_include: [repo.check_mr]\n"
        "  - id: p2\n"
        "    prompt: check and comment\n"
        "    expects:\n"
        "      actions_include: [repo.post_mr_comment]\n"
        "  - id: p3\n"
        "    prompt: anything at all\n"
        "    expects: {}\n"
    )
    prompts = load_prompts(prompts_file)
    runner = _ScriptedRunner(script)
    return await run_eval(
        prompts,
        base_url="unused",
        api_key="unused",
        model="scripted",
        repeat=1,
        max_concurrency=2,
        timeout_seconds=30,
        context=_CTX,
        stage_runner=runner,
    )


async def test_run_eval_end_to_end_scripted_no_network(tmp_path: Path) -> None:
    # p1 passes (has repo.check_mr), p2 fails (never gets post_mr_comment),
    # p3 has no constraints beyond the always-on invariants -> passes.
    script = [_valid_ir("p1_wf"), _valid_ir("p2_wf"), _valid_ir("p3_wf")]
    results = await _run_three_prompt_eval(tmp_path, script)
    by_id = {r.id: r for r in results}
    assert by_id["p1"].pass_fraction == 1.0
    assert by_id["p2"].pass_fraction == 0.0
    assert by_id["p3"].pass_fraction == 1.0
    assert compute_score(results) == pytest.approx(2 / 3)

    report = build_report(results, model="scripted", started_at="2026-01-01T00:00:00Z")
    assert report["model"] == "scripted"
    assert report["score"] == pytest.approx(2 / 3)
    assert {p["id"] for p in report["prompts"]} == {"p1", "p2", "p3"}


async def test_run_eval_harness_error_scores_as_failed_not_a_crash(tmp_path: Path) -> None:
    """A BuilderError from the stage runner must not raise out of
    run_eval — it's recorded as a failed attempt with harness_error set."""

    class _ExplodingRunner:
        async def __call__(self, stage: Any, spec: Any, inputs: Any, sandbox: Any) -> StageResult:
            return StageResult(status="error", outputs={}, error="model unreachable")

    prompts_file = tmp_path / "one_prompt.yaml"
    prompts_file.write_text("prompts:\n  - id: p1\n    prompt: check the mr\n    expects: {}\n")
    prompts = load_prompts(prompts_file)

    exploding = await run_eval(
        prompts,
        base_url="unused",
        api_key="unused",
        model="scripted",
        repeat=1,
        max_concurrency=1,
        timeout_seconds=30,
        context=_CTX,
        stage_runner=_ExplodingRunner(),
    )
    assert len(exploding) == 1
    assert exploding[0].pass_fraction == 0.0
    assert exploding[0].attempts[0].harness_error is not None
