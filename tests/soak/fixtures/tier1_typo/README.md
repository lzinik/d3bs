# tier1_typo

The simplest soak fixture: a fresh git repo of 5 files, with a typo in
`README.md` (`Instalation` → `Installation`). The canned ticket asks the
agent to fix the typo.

## What this exercises

- The full `solve_ticket` pipeline plumbing end-to-end (every stage runs,
  outputs flow stage-to-stage, the final mr_author metadata threads back
  to the orchestrator's `_finalize_mr`).
- mr_author produces a `d3bs/...` branch name + Conventional-Commits
  subject that the orchestrator can hand to git.
- The orchestrator's git-config / git-checkout / git-commit / push path
  works against a real local git repo (the harness uses a local-shell
  sandbox, not Docker — Tier 1 is meant to be cheap).
- The mock GitLab + Jira providers receive the expected calls.

## What this does NOT exercise

- Quality of LLM reasoning (the agents' responses are canned: the
  harness short-circuits the LLM call by patching the stage runner).
- The validator stage (`tests/`-based test execution, lint). Tier 1's
  `expected.json` declares `validator` as a skipped stage; Tier 2 fixes
  this.
- Real network I/O (Jira / GitLab / Anthropic).
- The Docker sandbox (a host-local sandbox stand-in is used so the test
  runs anywhere `git` is on PATH).

## How to add a new tier fixture

See the parent directory's `README.md` for the canonical recipe.
