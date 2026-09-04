"""Tier-1 soak: fix-typo-in-README round trip (LEGACY pipeline).

See ``docs/soak-methodology.md`` and ``tests/soak/fixtures/tier1_typo``
for the full fixture spec. This test runs the real ``solve_ticket``
orchestrator end-to-end with mock providers and a stage runner that
short-circuits the LLM SDK — the cheapest, most repeatable signal we
can get on "did the pipeline plumbing break".

Phase 3 (decision #2 — legacy freeze): this module is marked
``@pytest.mark.legacy`` — it drives the frozen ``core.pipeline`` /
``orchestrator.solve_ticket`` path, removed at v0.3. The engine-side
equivalent, ``test_tier1_workflow_parity.py``, compares the graph
engine's ``ticket_to_mr`` run against the same fixture's recorded
expectations WITHOUT depending on this module or a live legacy run.
Both run in nightly's soak job until v0.3; this one is then deleted.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.soak.harness import (
    assert_matches_expected,
    run_soak_fixture,
    write_baseline,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"
BASELINES_DIR = Path(__file__).parent / "baselines"

pytestmark = pytest.mark.legacy


async def test_tier1_typo_smoke(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the ``tier1_typo`` fixture and assert the baseline contract.

    The harness asserts:

    * ``solve_ticket`` returns ``status == "merged-ready"``
    * mr_author's ``branch_name`` and ``commit_message`` thread through
    * Only ``README.md`` shows up in the post-run commit
    * Every stage in ``expected_stages`` ran (validator skipped)
    * Token totals stay below the fixture's ceiling
    """
    fixture_dir = FIXTURES_DIR / "tier1_typo"
    expected = json.loads((fixture_dir / "expected.json").read_text())

    result = await run_soak_fixture(fixture_dir, monkeypatch=monkeypatch)

    assert_matches_expected(result, expected)

    # Sanity: mr_author actually proposed a branch + commit.
    assert result.branch_name == "d3bs/tier1-1-fix-typo-readme"
    assert result.commit_message and result.commit_message.startswith("docs:")
    assert result.mr_url and result.mr_url.endswith("/1")

    # Persist the baseline. This file is committed so a future run can
    # diff against it; treat changes here as intentional baseline
    # updates that need a code-review eye.
    out = write_baseline(result, BASELINES_DIR)
    assert out.exists()


async def test_tier1_baseline_committed_and_consistent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The committed baseline must agree with a freshly-produced run.

    This catches accidental baseline drift: someone edits the harness
    in a way that bumps the token estimate but forgets to refresh the
    JSON. The check is intentionally tight — soak is meant to flag
    regressions, not absorb them silently.

    Whitelisted-to-vary fields: ``total_duration_ms`` (wall clock
    fluctuates) and ``mr_url`` (synthetic, but stable in practice).
    """
    baseline_path = BASELINES_DIR / "tier1_typo.json"
    if not baseline_path.is_file():
        pytest.skip(
            "tier1 baseline not yet committed; first run will create it."
        )

    baseline = json.loads(baseline_path.read_text())
    fixture_dir = FIXTURES_DIR / "tier1_typo"
    result = await run_soak_fixture(fixture_dir, monkeypatch=monkeypatch)

    # Compare every field except wall-clock (dynamic).
    for field_name in (
        "fixture",
        "status",
        "branch_name",
        "commit_message",
        "files_modified",
        "stages_run",
        "stages_skipped",
        "total_token_input",
        "total_token_output",
        "mr_url",
        "error",
    ):
        assert getattr(result, field_name) == baseline.get(field_name), (
            f"baseline drift on {field_name!r}: "
            f"baseline={baseline.get(field_name)!r}, "
            f"actual={getattr(result, field_name)!r}"
        )
