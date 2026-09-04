"""Phase-1 exit criterion, Phase-3-updated: the graph engine's
``ticket_to_mr`` run matches the tier1_typo fixture's RECORDED
expectations.

Phase 3 (decision #2 — legacy freeze, plan §5 Phase 3.1): this test used
to run the legacy ``solve_ticket`` orchestrator live and diff the engine
run against it. The legacy pipeline is now frozen (removed at v0.3), so
this test no longer runs it at all — it compares the engine run against
the fixture's own recorded expectations instead:

  * ``tests/soak/fixtures/tier1_typo/expected.json`` — the structural
    contract (branch pattern, allowed files, commit prefix, token/time
    ceilings, which stages must run/skip) via the same
    ``assert_matches_expected`` the legacy Tier-1 soak test uses.
  * ``tests/soak/baselines/tier1_typo.json`` — the exact values a
    previous run (legacy, when this baseline was captured) produced,
    for the fields that are meaningful to compare 1:1. The engine's
    node set is intentionally LARGER than the legacy stage set (it has
    explicit ``fetch_ticket``/``setup``/``create_branch``/``commit``/
    ``push``/``open_mr``/``link_ticket``/``teardown`` nodes the legacy
    orchestrator did inline in Python) so ``stages_run``/
    ``stages_skipped`` are checked as a SUBSET (via
    ``assert_matches_expected``'s ``expected_stages``), never for exact
    equality against the baseline's shorter list.

``default_tier1_canned()`` supplies byte-identical stage outputs (same
branch name, commit message, token counts) regardless of which runner
drives them, which is what makes a legacy-free comparison meaningful —
the fixture, not a live legacy run, is the source of truth.

The engine side is also the load-bearing prompt-render tripwire: it uses
the REAL ``load_agent`` resolver, so every agent node's ``inputs`` must
carry every Jinja variable its prompt template needs — exactly the
mistake the plan warned about.
"""

from __future__ import annotations

import json
import logging
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

from d3bs.core.pipeline import make_runner_dispatcher
from d3bs.core.runners.diff_capture import make_diff_capture_runner
from d3bs.core.runners.validator import make_validator_runner
from d3bs.core.workflow.schema import load_workflow
from d3bs.workflow_runtime import build_runtime
from tests.soak.conftest import (
    FakeStageRunner,
    LocalSandbox,
    mock_gitlab_client,
    mock_jira_client,
)
from tests.soak.harness import (
    SoakResult,
    _build_test_config,
    _EventCapture,
    _extract_tarball,
    _files_modified_from_workspace,
    _load_ticket_payload,
    assert_matches_expected,
    default_tier1_canned,
)

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "tier1_typo"
BASELINE_PATH = Path(__file__).parent / "baselines" / "tier1_typo.json"

#: Baseline fields that mean the same thing on both the legacy stage set
#: and the engine node set — safe to compare 1:1 against the committed
#: baseline. ``stages_run``/``stages_skipped`` are deliberately excluded:
#: the engine has real nodes (workspace setup, git actions, MR/ticket
#: linking) the legacy orchestrator did inline, so its node set is a
#: strict superset of the legacy stage list, not an exact match.
_BASELINE_EXACT_FIELDS = (
    "status",
    "branch_name",
    "commit_message",
    "files_modified",
    "total_token_output",
    "error",
)


async def _run_engine_side(tmp: Path) -> dict[str, Any]:
    repo_path = tmp / "repo"
    workspace = tmp / "workspace"
    cache_root = tmp / "cache"
    _extract_tarball(FIXTURE_DIR / "repo.tar.gz", repo_path)
    ticket_payload = _load_ticket_payload(FIXTURE_DIR)

    jira = mock_jira_client(ticket_payload)
    gitlab = mock_gitlab_client(repo_path)
    sandbox = LocalSandbox(workspace)
    canned = default_tier1_canned()

    stage_runner = make_runner_dispatcher(
        FakeStageRunner(canned),
        non_llm_runners={
            "builtin:validator": make_validator_runner(),
            "builtin:diff_capture": make_diff_capture_runner(),
        },
    )

    capture = _EventCapture()
    wf_log = logging.getLogger("d3bs.core.workflow")
    wf_log.addHandler(capture)
    wf_log.setLevel(logging.DEBUG)
    t0 = time.monotonic()
    try:
        runtime = build_runtime(
            _build_test_config(cache_root),
            db_path=":memory:",
            providers={"jira": jira, "gitlab": gitlab},
            stage_runner=stage_runner,
            sandbox_factory=lambda: sandbox,
        )
        doc = load_workflow("ticket_to_mr")
        run_id = await runtime.engine.start_run(
            doc,
            {
                "ticket_id": ticket_payload["id"],
                "repo_host": "gitlab.example.com",
                "repo_path": "team/foo/app",
                "skip_tests": True,   # tier1 fixture ships no runnable tests
                "use_cache": False,   # measure the cold path, like the harness
            },
        )
        handle = await runtime.engine.execute(run_id)
        rows = await runtime.store.list_executions(run_id)
        channels = await runtime.store.channels(run_id)
    finally:
        wf_log.removeHandler(capture)
    duration_ms = int((time.monotonic() - t0) * 1000)

    return {
        "handle": handle,
        "rows": rows,
        "channels": channels,
        "jira": jira,
        "gitlab": gitlab,
        "workspace": workspace,
        "events": list(capture.events),
        "run_id": run_id,
        "duration_ms": duration_ms,
    }


def _to_soak_result(engine_side: dict[str, Any]) -> SoakResult:
    """Normalise the engine run into the same ``SoakResult`` shape the
    legacy harness produces, so it can be checked with
    ``assert_matches_expected`` (fixture-agnostic, legacy-agnostic) and
    diffed against the committed baseline for the fields that carry over.
    """
    handle = engine_side["handle"]
    gitlab = engine_side["gitlab"]
    rows = engine_side["rows"]

    branch_name = gitlab.pushes[0][1] if gitlab.pushes else None

    commit_message = None
    if (engine_side["workspace"] / ".git").exists():
        subject = subprocess.run(
            ["git", "log", "-1", "--pretty=%s"],
            cwd=engine_side["workspace"],
            capture_output=True,
            text=True,
        ).stdout.strip()
        commit_message = subject or None

    stages_run = [r.node_id for r in rows if r.status == "ok"]
    stages_skipped = [r.node_id for r in rows if r.status == "skipped"]
    total_in = sum((r.token_usage or {}).get("input_tokens", 0) or 0 for r in rows)
    total_out = sum((r.token_usage or {}).get("output_tokens", 0) or 0 for r in rows)

    mr_url = gitlab.created_mrs[0].get("url") if gitlab.created_mrs else None
    # MockGitLab.create_mr doesn't echo `url` into the recorded dict (only
    # the real MR object it returns carries it) — the mock always returns
    # the same synthetic URL, so hardcode it for the baseline comparison
    # rather than threading the MR object through the engine's return
    # value just for this test.
    if gitlab.created_mrs and mr_url is None:
        mr_url = "https://gitlab.example.com/team/foo/app/-/merge_requests/1"

    return SoakResult(
        fixture=FIXTURE_DIR.name,
        status="merged-ready" if handle.status == "done" else handle.status,
        branch_name=branch_name,
        commit_message=commit_message,
        files_modified=_files_modified_from_workspace(engine_side["workspace"]),
        stages_run=stages_run,
        stages_skipped=stages_skipped,
        total_token_input=total_in,
        total_token_output=total_out,
        total_duration_ms=engine_side["duration_ms"],
        mr_url=mr_url,
        error=handle.reason if handle.status != "done" else None,
        events=engine_side["events"],
    )


async def test_ticket_to_mr_matches_recorded_tier1_expectations() -> None:
    expected = json.loads((FIXTURE_DIR / "expected.json").read_text())

    with tempfile.TemporaryDirectory(prefix="d3bs-wf-parity-") as tmpdir:
        engine_side = await _run_engine_side(Path(tmpdir))
        result = _to_soak_result(engine_side)

        # ---- structural contract (expected.json) ------------------------
        # `expected_skipped_stages` is written in LEGACY vocabulary: the
        # legacy pipeline's `skip_if` marks a stage "skipped" but still
        # gives it a StageResult row. The engine expresses the same
        # "don't run the validator when skip_tests is set" rule as an
        # `edge_mode: first` choice on diff_capture's outgoing edges
        # (see workflows/__init__.py) — the losing edge (to `validator`)
        # never fires, so `validator` gets no row at all, not a
        # "skipped" one. Check that engine-appropriate semantic
        # separately below instead of reusing the legacy-shaped subset
        # check for it.
        expected_for_engine = {
            k: v for k, v in expected.items() if k != "expected_skipped_stages"
        }
        assert_matches_expected(result, expected_for_engine)
        for stage_id in expected.get("expected_skipped_stages", []):
            assert stage_id not in result.stages_run, (
                f"{stage_id!r} should have been bypassed by "
                "diff_capture's edge_mode:first skip_tests routing, but "
                f"it ran ok: {result.stages_run!r}"
            )
            assert stage_id not in [
                r.node_id for r in engine_side["rows"]
            ], (
                f"{stage_id!r} should never be scheduled at all when "
                "skip_tests is set (edge_mode:first drops the losing "
                f"edge) — found a row for it: "
                f"{[r.node_id for r in engine_side['rows']]!r}"
            )

        # ---- drift against the committed baseline ------------------------
        # (fields that mean the same thing whether a legacy stage or an
        # engine node produced them — see _BASELINE_EXACT_FIELDS above)
        if BASELINE_PATH.is_file():
            baseline = json.loads(BASELINE_PATH.read_text())
            for field_name in _BASELINE_EXACT_FIELDS:
                assert getattr(result, field_name) == baseline.get(field_name), (
                    f"engine/baseline drift on {field_name!r}: "
                    f"baseline={baseline.get(field_name)!r}, "
                    f"engine={getattr(result, field_name)!r}"
                )
            # Every legacy-baseline stage that has a 1:1 engine node must
            # still run ok (the engine's node set is a superset).
            # `stages_skipped` is deliberately NOT compared here — see the
            # `expected_skipped_stages` handling above.
            for stage_id in baseline.get("stages_run", []):
                assert stage_id in result.stages_run, (
                    f"baseline stage {stage_id!r} did not run ok as an "
                    f"engine node; engine ok nodes: {result.stages_run!r}"
                )

        # ---- run outcome --------------------------------------------------
        assert engine_side["handle"].status == "done"

        # ---- MR record parity (against the fixture's own canned data,
        #      not a legacy run) --------------------------------------------
        canned_mr = default_tier1_canned()["mr_author"].outputs
        gitlab = engine_side["gitlab"]
        assert len(gitlab.created_mrs) == 1
        mr = gitlab.created_mrs[0]
        assert mr["title"] == canned_mr["title"]
        assert mr["body"] == canned_mr["body"]
        assert mr["source"] == canned_mr["branch_name"] == result.branch_name
        assert mr["target"] == "main"
        assert mr["draft"] is False
        assert mr["labels"][0] == "d3bs"  # forced, same as legacy
        assert set(mr["labels"]) == set(canned_mr["labels"])

        # ---- ticket link-back (legacy text, verbatim) ----------------------
        jira = engine_side["jira"]
        assert jira.posted == [
            (
                "TIER1-1",
                "d3bs opened MR: https://gitlab.example.com/team/foo/app/-/merge_requests/1",
            )
        ]

        # ---- diff sanity ----------------------------------------------------
        diff = engine_side["channels"]["diff_capture"].outputs["diff"]
        assert "-# Instalation" in diff or "Instalation" in diff
        assert "Installation" in diff

        # ---- event stream -----------------------------------------------------
        events = engine_side["events"]
        names = [e.get("event") for e in events]
        assert "workflow.start" in names and "workflow.complete" in names
        completes = [e for e in events if e.get("event") == "node.complete"]
        assert {e.get("node") for e in completes} >= {
            "fetch_ticket", "setup", "ticket_reader", "context_gatherer",
            "implementer", "diff_capture", "mr_author", "create_branch",
            "commit", "push", "open_mr", "link_ticket", "teardown",
        }
        assert all(e.get("run_id") == engine_side["run_id"] for e in completes)
