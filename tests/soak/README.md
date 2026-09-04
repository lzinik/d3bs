# tests/soak — tier-based soak harness

Implements the methodology in [`docs/soak-methodology.md`](../../docs/soak-methodology.md).

The harness drives fixture-based inputs through mock providers (Jira /
GitLab — no network calls) and a `FakeStageRunner`/canned-agent-node
setup (no Anthropic tokens spent). What's left is the plumbing — and
that's exactly what these tests are designed to catch regressions in.

Two Tier-1 tests exercise the SAME `tier1_typo` fixture through two
different runtimes, until the legacy one is deleted at v0.3 (2026-09-04
review, decision #2 — legacy freeze):

* `test_tier1_typo.py` (`@pytest.mark.legacy`) drives the frozen
  `orchestrator.solve_ticket` / `core.pipeline` orchestrator.
* `test_tier1_workflow_parity.py` drives the graph engine's
  `ticket_to_mr` workflow — the supported path. It does NOT run the
  legacy orchestrator at all; it compares the engine run against the
  fixture's own recorded expectations (`expected.json` structurally,
  `baselines/tier1_typo.json` for exact-value drift on the fields that
  mean the same thing on both runtimes).

## Layout

```
tests/soak/
  __init__.py
  conftest.py                     # LocalSandbox, mock providers, FakeStageRunner
  harness.py                      # run_soak_fixture, assert_matches_expected, write_baseline
  test_tier1_typo.py              # legacy Tier-1 test (@pytest.mark.legacy, removed at v0.3)
  test_tier1_workflow_parity.py   # engine Tier-1 test (the supported path)
  fixtures/
    tier1_typo/
      README.md
      repo.tar.gz
      ticket.json
      expected.json
  baselines/
    tier1_typo.json     # committed; refreshed on intentional baseline updates
```

## Running

```
pytest tests/soak/ -q
```

Both Tier-1 tests are wired into the nightly job
(`.github/workflows/nightly.yml`, `soak-tier1`) until v0.3, when the
legacy one is deleted along with the rest of `core.pipeline`. PR CI does
not gate on either — soak runs nightly only.

## Adding a new tier fixture

1. Create `tests/soak/fixtures/<tier>_<slug>/` with:
   * `README.md` — what this fixture exercises and what it does NOT.
   * `repo.tar.gz` — a tarred-up working tree. Build it from a fresh
     `git init`, `git commit -m "initial commit"`, then `tar -czf
     repo.tar.gz .` from the repo root. Disable GPG signing
     (`git -c commit.gpgsign=false ...`) so the commit is reproducible.
   * `ticket.json` — JSON dict matching `Ticket` (id / title / body /
     labels / status).
   * `expected.json` — the structural contract for a successful run.
     Supported keys:
       * `branch_name_pattern` (regex string)
       * `allowed_files` (list of paths the run may modify)
       * `commit_message_prefix` (list of acceptable subject prefixes)
       * `max_files_modified` (int)
       * `max_total_tokens` (int)
       * `max_duration_ms` (int)
       * `expected_stages` (list of stage ids that must run ok)
       * `expected_skipped_stages` (list of stage ids that must be skipped)
2. Pick canned stage responses. For Tier 1 we hand-author them in
   `harness.default_tier1_canned()`. For higher tiers, capture real LLM
   output once (with `ANTHROPIC_API_KEY`) and freeze it as JSON under
   `tests/soak/fixtures/<tier>_<slug>/canned/<stage>.json` — then write
   a small loader that builds the `dict[str, CannedStage]`.
3. Add a test file `test_<tier>_<slug>.py` calling
   `run_soak_fixture(...)` + `assert_matches_expected(...)` +
   `write_baseline(...)`.
4. Run `pytest tests/soak/test_<tier>_<slug>.py -q` once to seed the
   baseline. Commit `tests/soak/baselines/<tier>_<slug>.json` alongside
   the fixture.
5. Verify under `pytest tests/soak/ -q` that nothing else regressed.

## What this is and isn't

* **Is**: a regression signal for the orchestrator + pipeline + provider
  glue. If a refactor breaks how mr_author's `branch_name` flows into
  `_finalize_mr`, this catches it.
* **Is not**: a benchmark for LLM quality. The canned responses fix the
  agent behaviour; they're just enough plumbing for the orchestrator
  to do its terminal work.
* **Is not**: a substitute for `tests/unit/`. Unit tests cover module
  internals; soak covers cross-module choreography.

## Cost & time

Tier 1 with canned responses is ~free — no LLM calls. Wall clock is
dominated by `tar` extraction + `git` invocations and runs in well
under a second on a developer laptop. The methodology doc reserves
$0.10 / 90s as the budget for a *real* Tier-1 run with a live model;
those numbers are aspirational baselines for when this harness is
extended to drive `claude_agent_sdk.query` against canned message
streams instead of bypassing it entirely.
