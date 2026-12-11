# Contributing to d3bs

Thanks for your interest. d3bs is a solo-maintainer project; issues and pull requests are
welcome, and the workflow below applies to any contribution.

## Dev environment

`uv.lock` is the supply-chain anchor (Phase 4.1 / H13, M20): install with
[uv](https://docs.astral.sh/uv/), not bare `pip install -e`, so you get the
exact locked, hash-verified dependency closure CI runs against.

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
uv sync --extra dev             # creates .venv, installs the dev extra
source .venv/bin/activate       # optional — `uv run <cmd>` works without it
```

Need the `claude` and/or `postgres` extras too (SDK driver work, hosted/
Postgres backend work)? `uv sync --extra dev --extra claude --extra postgres`.
CI installs with `--frozen` (refuses to touch `uv.lock`); drop `--frozen`
locally when you're deliberately bumping a dependency floor in
`pyproject.toml`, then commit the resulting `uv.lock` diff alongside it.

Verify the install:

```bash
d3bs --help
d3bs config-check
```

Prefer shortcuts? `make install` runs the `--extra dev` sync above; `make
help` lists every other target (`lint`, `typecheck`, `test`, `test-pg`,
`test-all`, `harness`, `web`, `clean`) — each is a thin wrapper around a
command documented below, so read the relevant section if a target's exact
behavior matters. `make` needs nothing beyond what's already on a normal
dev machine.

## Tests

CI runs each of these as a separate leg (see `.github/workflows/ci.yml`);
run whichever one touches what you changed before opening a PR.

```bash
# Unit — fast, no network, no Docker, no d3bs.hosted import (see below).
pytest tests/unit -q

# Postgres integration — the hosted store/worker/queue backend, plus the
# model-based store contract's Postgres twin. Needs an ADMIN dsn; each
# test creates+drops its own scratch database, so this is safe to point
# at a local Postgres.
D3BS_TEST_POSTGRES_DSN=postgresql://localhost:5432/postgres pytest tests/integration -q

# No-SDK leg — same unit suite, but installed WITHOUT the `claude` extra
# (`uv sync --frozen --extra dev` only): the vendor-neutrality gate.
pytest tests/unit -q

# CLI smoke — `d3bs --help` and friends still wire up (see ci.yml's
# cli-smoke job for the exact command list).
d3bs --help

# Full suite — needs Docker daemon and may hit real Jira/GitLab if creds set.
pytest tests/ -q

# A single file or test:
pytest tests/unit/test_config.py -q
pytest tests/unit/test_config.py::test_config_from_env -q

# Nightly-only legs (slow / expensive; not run on every PR — see
# nightly.yml): tests/phase0/ (real Docker), tests/soak/ (Tier-1 fixture
# soak), scripts/phase5_exit.py (the hosted multi-tenant exit harness),
# scripts/builder_eval.py (the 20-prompt builder eval, `make eval-builder`
# locally — see docs/soak-methodology.md §8), and the coverage job below.
```

`make test` / `make test-pg` (needs `D3BS_TEST_POSTGRES_DSN`) / `make
test-all` (unit + the Docker-free half of phase0 + Postgres integration if
a DSN is set) / `make harness` (the Phase 5 exit harness, same DSN) wrap
the equivalent commands above. `-m "not slow"` on any `pytest` invocation
skips tests tagged `@pytest.mark.slow` (>10s / hits a real external
service) — every `tests/live/`, `tests/e2e/`, and the Docker-heavy
`tests/phase0/`/`tests/integration` file already carries it.

### `tests/live/` — opt-in, real foreign-harness verification

Exported packs actually running under a real Claude Code / Codex / Gemini
CLI, plus a local-Ollama generic-driver leg. Manual by design: never run on
a PR, only via `.github/workflows/live.yml`'s `workflow_dispatch`, or
locally with the right opt-in env var set (`CLAUDE_LIVE=1`, etc.). See
[`tests/live/README.md`](tests/live/README.md) for what each leg needs and
costs.

`pytest-asyncio` is configured in `auto` mode — async tests don't need
the `@pytest.mark.asyncio` decorator.

### `tests/unit` may not import `d3bs.hosted`

The hosted (multi-tenant Postgres) stack pulls in `asyncpg`/
`cryptography` — dependencies the `dev` extra alone doesn't install.
CI's `test`/`test-no-sdk` legs install `uv sync --frozen --extra dev --extra claude` /
`uv sync --frozen --extra dev` (no `postgres` extra) and run `tests/unit/`; a module-level
`import d3bs.hosted` anywhere under `tests/unit/` would fail those legs
at COLLECTION time with an `ImportError`, before a single test runs. A
test that genuinely needs `d3bs.hosted` — even a DB-free one, faking its
Postgres pool in-memory (see
`tests/integration/test_hosted_worker_unit.py`) — belongs in
`tests/integration/` instead, which always installs the `postgres`
extra. `tests/unit/test_workflow_import_clean.py` separately AST-scans
`src/d3bs` itself for the analogous rule about `api/`'s module-level
imports and the Claude SDK's single-import-site invariant — worth
reading if you're touching either.

### Property-based and model-based tests (hypothesis)

`tests/unit/test_props_*.py` fuzz the workflow document's parsing/
evaluation layer — `refs.py` ($-reference resolution), `conditions.py`
(the native edge-condition sandbox), `trigger_map.py` (webhook `$payload`
mapping), and `schema.py` (document validation, including every Phase-1
numeric ceiling) — against generated inputs instead of hand-picked
examples. `tests/unit/test_store_model_based.py` (SQLite) and
`tests/integration/test_pg_store_model_based.py` (Postgres) drive the
SAME `hypothesis.stateful.RuleBasedStateMachine`
(`tests/store_model_machine.py`) — a random SEQUENCE of store calls
checked against an in-memory model on each backend, catching
divergence a single example never would.

CI runs a fixed, derandomized seed (`tests/unit/conftest.py`'s
`d3bs-ci` hypothesis profile) so a red build reproduces exactly, every
time, with no flake-and-rerun. To explore MORE of the input space
locally (randomized, not just the CI seed):

```bash
HYPOTHESIS_PROFILE=default pytest tests/unit/test_props_refs.py -q
```

A failure hypothesis finds is automatically shrunk to a minimal
reproducing example in the failure output — paste that literal input
into a regular example-based test once you've fixed the bug, so the
specific case stays pinned even if the property itself is later
loosened.

## Lint and typecheck

```bash
ruff check src tests scripts   # required to pass on every PR
ruff format src tests scripts  # auto-fix style
mypy src                       # smoke-level typecheck outside the ratchet below
```

(`make lint` / `make typecheck` wrap these.) CI runs all three. A clean
local run is the bar for opening a PR.

`[tool.mypy]`'s top-level `check_untyped_defs = false` keeps mypy lenient
repo-wide — most of the codebase isn't fully typed yet — but a
`[[tool.mypy.overrides]]` block turns it back on for packages that HAVE
earned it: `d3bs.core.workflow.*`, `d3bs.core.tools.*`,
`d3bs.core.toolcore`, `d3bs.export.*`, `d3bs.runtime.*` (Phase 4.4). Every
error those packages surface needs a real fix, not a blanket
`# type: ignore` — an ignore there needs an error code and a one-line
reason (`warn_unused_ignores` catches a stale one later). Widen the
override list (never narrow it) as more packages get their own type-fix
pass.

`ruff`'s `select` list also carries `ARG`/`BLE`/`SLF`/`RUF100` (Phase 4.4)
on top of the long-standing `E`/`F`/`W`/`I`/`B`/`UP`/`SIM`. `RUF100`
(unused `# noqa`) is why every suppression needs to name a real, currently
firing code — a stale one fails CI, not just looks untidy.
`[tool.ruff.lint.per-file-ignores]` carries two kinds of entries: a
`tests/**/*.py` block for ARG/SLF/BLE (fixture-not-read, white-box
private-attr access, and broad-except cleanup are all idiomatic in test
code, not smells), and a short, explicitly-commented list of individual
`src/` files this ratchet's own PR didn't own and so scoped out rather
than fixed inline — each line names the file and rule, meant to shrink as
that file's owner does their own pass; add a new entry the same way if a
file you don't own trips one of these rules and fixing it isn't your
call to make in that PR.

## Pre-commit

```bash
uv sync --extra dev && uv run pre-commit install
```

`.pre-commit-config.yaml` runs `ruff check --fix`, `ruff format`, `mypy
src` (whole-tree, same as CI — not just staged files, since mypy's
cross-module inference can miss or spuriously report on a file checked in
isolation), and a small local `no-token-shaped-fixtures` hook
(`scripts/check_no_token_fixtures.py`) that refuses a NEW token-shaped
string literal (looks like a GitLab/GitHub/Anthropic/... token) in any
test file unless it's already in `.gitleaks.toml`'s value-scoped
allowlist — see that script's docstring and `.gitleaks.toml`'s own
comments for the reasoning (M19: a whole-file path allowlist both misses
fixtures elsewhere and is a hole if a real secret ever lands in the
allowlisted file).

## Commit message convention

We use [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<optional scope>): <short summary>

<optional body explaining the why, not the what>
```

Common types: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`,
`perf`, `ci`. The `mr_author` agent in d3bs itself emits these — keep
the convention consistent so the bot's output blends in.

## Pull requests

- Open against `main`.
- One logical change per PR. If two ideas drift in, split them.
- Update `ARCHITECTURE.md` and `CHANGELOG.md` (under `## [Unreleased]`)
  for any user-visible behaviour change.
- Tests required for every non-trivial fix or feature.
- Keep PR descriptions tight: what changed, why, how it was tested.

CI (lint + unit tests + security scan) must pass before merge.

## Releases

Versions come from git tags (`v0.1.0`, `v0.2.0`, ...) via `hatch-vcs` —
there is no version number to bump by hand in `pyproject.toml`, and
nothing in this repo tags a release automatically. Cutting one (updating
`CHANGELOG.md`, tagging, and what `.github/workflows/release.yml` builds
and attaches) is documented in [`docs/releasing.md`](docs/releasing.md);
only the maintainer tags releases.

## Code layout

- **CLI**: `src/d3bs/cli/` (a package, not a single file — split in PR
  3.2 from a ~3,000-line `cli.py`). `_common.py` holds the root Typer
  `app` plus tiny shared helpers; `platform.py` is the supported
  surface (`web`, `serve`, `worker`, `workflow *`, `db *`, `token *`,
  `agents`, `auth *`, `cache *`, `config-check`, `init`); `tenant.py`
  is `tenant *`; `legacy.py` is `d3bs legacy ...` (the frozen pipeline,
  removed at v0.3) plus its hidden pre-Phase-3 top-level aliases.
  `__init__.py` is the only place that registers commands/sub-apps
  onto the root `app` — it does so in the exact order the original
  file did, since Typer/Click renders `--help` in registration order,
  not alphabetically. Add a new top-level command/group in
  `platform.py` or `tenant.py` as appropriate; never re-introduce a
  monolithic `cli.py`.

## Project conventions

- **Every non-trivial edit gets a rationale comment.** The codebase is
  read more than written; `# why X` saves the next contributor (or
  d3bs itself) from rediscovering the constraint.
- **Prompts must render under `StrictUndefined`.** Use
  `{{ optional_var | default(false) }}`.
- **No untrimmed secrets in logs.** The `scrub_secrets` PostToolUse
  hook handles known token shapes; if you add a new provider, add
  detectors in `src/d3bs/core/secret_scrubber.py`.

## Where to ask

- Bug reports / feature requests: GitHub Issues.
- Open-ended design discussion: GitHub Discussions.
- Security: see [`SECURITY.md`](SECURITY.md) — do not open a public
  issue.
