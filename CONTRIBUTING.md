# Contributing to d3bs

Thanks for your interest. d3bs is a private project, but the workflow
below applies to anyone with repo access.

## Dev environment

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Verify the install:

```bash
d3bs --help
d3bs config-check
```

## Tests

```bash
# Fast unit suite — runs in seconds, no network, no Docker.
pytest tests/unit -q

# Full suite — needs Docker daemon and may hit real Jira/GitLab if creds set.
pytest tests/ -q

# A single file or test:
pytest tests/unit/test_config.py -q
pytest tests/unit/test_config.py::test_config_from_env -q
```

`pytest-asyncio` is configured in `auto` mode — async tests don't need
the `@pytest.mark.asyncio` decorator.

## Lint and typecheck

```bash
ruff check src tests        # required to pass on every PR
ruff format src tests       # auto-fix style
mypy src                    # smoke-level typecheck (not strict)
```

CI runs all three. A clean local run is the bar for opening a PR.

## Pre-commit (recommended)

Install the standard Python pre-commit hooks so formatting and lint
errors never reach a PR. From the repo root:

```bash
pip install pre-commit
pre-commit install
```

A minimal `.pre-commit-config.yaml` running `ruff format` + `ruff
check` + `mypy` works well; commit it if you create one.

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

## Project conventions

- **Every non-trivial edit gets a rationale comment.** The codebase is
  read more than written; `# why X` saves the next contributor (or
  d3bs itself) from rediscovering the constraint.
- **Prompts must render under `StrictUndefined`.** Use
  `{{ optional_var | default(false) }}` — see `tasks/lessons.md` L8.
- **No untrimmed secrets in logs.** The `scrub_secrets` PostToolUse
  hook handles known token shapes; if you add a new provider, add
  detectors in `src/d3bs/core/secret_scrubber.py`.

## Where to ask

- Bug reports / feature requests: GitHub Issues.
- Open-ended design discussion: GitHub Discussions.
- Security: please email the maintainer privately, do not open a
  public issue.
