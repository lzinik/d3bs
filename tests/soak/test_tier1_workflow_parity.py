"""Phase-1 exit criterion: ticket_to_mr (graph engine) ≡ solve_ticket (legacy).

Both paths run the tier1_typo fixture with the same canned stages, a
LocalSandbox instead of Docker, and mock providers — no LLM, no network,
no credentials. Parity is asserted on the outcomes that matter: run
status, branch name, commit subject, files modified, and the MR record
(title/body/labels/draft/source branch).

The engine side is also the load-bearing prompt-render tripwire: it uses
the REAL ``load_agent`` resolver, so every agent node's ``inputs`` must
carry every Jinja variable its prompt template needs — exactly the
mistake the plan warned about.
"""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from typing import Any

import pytest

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
    _build_test_config,
    _EventCapture,
    _extract_tarball,
    _files_modified_from_workspace,
    _load_ticket_payload,
    default_tier1_canned,
    run_soak_fixture,
)

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "tier1_typo"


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

    return {
        "handle": handle,
        "rows": rows,
        "channels": channels,
        "jira": jira,
        "gitlab": gitlab,
        "workspace": workspace,
        "events": list(capture.events),
        "run_id": run_id,
    }


async def test_ticket_to_mr_parity_with_legacy_solve_ticket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy = await run_soak_fixture(FIXTURE_DIR, monkeypatch=monkeypatch)
    assert legacy.status == "merged-ready"

    with tempfile.TemporaryDirectory(prefix="d3bs-wf-parity-") as tmpdir:
        engine_side = await _run_engine_side(Path(tmpdir))

        # ---- run outcome ------------------------------------------------
        assert engine_side["handle"].status == "done"

        # ---- branch + commit parity ------------------------------------
        gitlab = engine_side["gitlab"]
        assert len(gitlab.pushes) == 1
        _, pushed_branch = gitlab.pushes[0]
        assert pushed_branch == legacy.branch_name

        files = _files_modified_from_workspace(engine_side["workspace"])
        assert files == legacy.files_modified == ["README.md"]

        ws = engine_side["workspace"]
        import subprocess

        subject = subprocess.run(
            ["git", "log", "-1", "--pretty=%s"], cwd=ws, capture_output=True, text=True
        ).stdout.strip()
        assert subject == legacy.commit_message
        trailer = subprocess.run(
            ["git", "log", "-1", "--pretty=%B"], cwd=ws, capture_output=True, text=True
        ).stdout
        # trailer differs BY DESIGN: workflow run id instead of container id
        assert f"D3bs-Run-Id: {engine_side['run_id']}" in trailer

        # ---- MR record parity ------------------------------------------
        canned_mr = default_tier1_canned()["mr_author"].outputs
        assert len(gitlab.created_mrs) == 1
        mr = gitlab.created_mrs[0]
        assert mr["title"] == canned_mr["title"]
        assert mr["body"] == canned_mr["body"]
        assert mr["source"] == canned_mr["branch_name"] == legacy.branch_name
        assert mr["target"] == "main"
        assert mr["draft"] is False
        assert mr["labels"][0] == "d3bs"  # forced, same as legacy
        assert set(mr["labels"]) == set(canned_mr["labels"])

        # ---- ticket link-back (legacy text, verbatim) -------------------
        jira = engine_side["jira"]
        assert jira.posted == [
            (
                "TIER1-1",
                "d3bs opened MR: https://gitlab.example.com/team/foo/app/-/merge_requests/1",
            )
        ]

        # ---- node-level parity with the legacy stage set ----------------
        ok_nodes = [r.node_id for r in engine_side["rows"] if r.status == "ok"]
        for stage in legacy.stages_run:  # ticket_reader, context_gatherer, ...
            assert stage in ok_nodes, f"legacy stage {stage} did not run ok as a node"
        # validator skipped in legacy == never executed as a node here
        assert "validator" in legacy.stages_skipped
        assert "validator" not in [r.node_id for r in engine_side["rows"]]

        # ---- diff sanity ------------------------------------------------
        diff = engine_side["channels"]["diff_capture"].outputs["diff"]
        assert "-# Instalation" in diff or "Instalation" in diff
        assert "Installation" in diff

        # ---- token accounting parity ------------------------------------
        total_out = sum(
            (r.token_usage or {}).get("output_tokens", 0) or 0
            for r in engine_side["rows"]
        )
        assert total_out == legacy.total_token_output

        # ---- event stream -----------------------------------------------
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
