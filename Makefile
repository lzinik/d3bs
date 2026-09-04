# Convenience targets for local dev. Nothing here is required — every
# target is a thin wrapper around a command documented in CONTRIBUTING.md;
# read that file if a target's exact behavior matters. `uv` is the
# supply-chain anchor (uv.lock; Phase 4.1 / H13, M20) — every target below
# goes through `uv run` rather than assuming an activated venv.
#
# `make` is universal (no extra tool to install); a `justfile` would be
# nicer syntax but adds a dependency this repo doesn't otherwise need.

.DEFAULT_GOAL := help
.PHONY: help install lint format typecheck test test-pg test-all harness eval-builder web clean

help:
	@echo "d3bs dev targets:"
	@echo "  make install     - uv sync the dev extra (creates .venv)"
	@echo "  make lint        - ruff check src tests scripts"
	@echo "  make format      - ruff format src tests scripts"
	@echo "  make typecheck   - mypy src"
	@echo "  make test        - pytest tests/unit"
	@echo "  make test-pg     - pytest tests/integration (needs D3BS_TEST_POSTGRES_DSN)"
	@echo "  make test-all    - unit + integration + the no-Docker part of tests/phase0"
	@echo "  make harness     - the Phase 5 hosted multi-tenant exit harness"
	@echo "  make eval-builder - the builder eval harness against local Ollama qwen2.5:3b"
	@echo "  make web         - prints how to run d3bs web (does not start it)"
	@echo "  make clean       - remove __pycache__/.pytest_cache/coverage artifacts"

# ---------------------------------------------------------------------------
#  install
# ---------------------------------------------------------------------------
# `--extra dev` is the floor every other target below needs (pytest, ruff,
# mypy, hypothesis). Add `--extra claude` and/or `--extra postgres` by hand
# (`uv sync --extra dev --extra claude --extra postgres`) if you're touching
# the SDK driver or the hosted/Postgres backend — this target stays minimal
# on purpose so a first-time clone doesn't pull deps a docs/lint-only change
# never needed. CI always installs the full set its own leg requires
# (`.github/workflows/ci.yml`); this target is for a human's first `uv sync`.
#
# `--python 3.12` is explicit: uv.lock's `[tool.uv].environments` (pyproject
# .toml) only supports 3.12/3.13, but `uv sync` with no interpreter pin will
# happily pick up whatever `python3` resolves to first on $PATH — including
# a newer interpreter uv.lock doesn't cover — and fail with a confusing
# "not compatible with the lockfile's supported environments" error instead
# of just using one of the two versions that work. Once `.venv` exists,
# every other target's `uv run` reuses it without needing the flag again.
install:
	uv sync --python 3.12 --extra dev

lint:
	uv run ruff check src tests scripts

format:
	uv run ruff format src tests scripts

# Smoke-level, not strict (see pyproject.toml's [tool.mypy] comment) —
# `check_untyped_defs` is on for the packages that have earned it
# (core.workflow, core.tools, core.toolcore, export, runtime; Phase 4.4)
# and off elsewhere until they get the same pass.
typecheck:
	uv run mypy src

# Fast, no network, no Docker, no d3bs.hosted import — see CONTRIBUTING.md
# "tests/unit may not import d3bs.hosted" for why that boundary matters.
test:
	uv run pytest tests/unit -q

# The hosted store/worker/queue backend against a real Postgres. Needs an
# ADMIN dsn — each test creates+drops its own scratch database, so this is
# safe to point at a local Postgres. Requires `--extra postgres` installed
# (`uv sync --extra dev --extra postgres`).
test-pg:
	@if [ -z "$$D3BS_TEST_POSTGRES_DSN" ]; then \
		echo "D3BS_TEST_POSTGRES_DSN is not set — e.g."; \
		echo '  D3BS_TEST_POSTGRES_DSN=postgresql://localhost:5432/postgres make test-pg'; \
		exit 1; \
	fi
	uv run pytest tests/integration -q

# Everything a full local pass reasonably covers WITHOUT real Docker or
# live external services: unit + Postgres integration (if a DSN is set) +
# the Docker-free half of tests/phase0. tests/live (opt-in, real services;
# see tests/live/README.md), tests/soak and tests/e2e (nightly-only; see
# nightly.yml) are deliberately not part of this target.
test-all: test
	uv run pytest tests/phase0/test_hook_unit.py -q
	@if [ -n "$$D3BS_TEST_POSTGRES_DSN" ]; then \
		$(MAKE) test-pg; \
	else \
		echo "skipping tests/integration — D3BS_TEST_POSTGRES_DSN not set"; \
	fi

# The Phase 5 exit criterion: hosted multi-tenant durability (leases,
# reaper, notify, queue) exercised end-to-end against a real Postgres.
# Needs D3BS_TEST_POSTGRES_DSN the same as test-pg; scripts/phase5_exit.py
# sets its own egress env.
harness:
	@if [ -z "$$D3BS_TEST_POSTGRES_DSN" ]; then \
		echo "D3BS_TEST_POSTGRES_DSN is not set — e.g."; \
		echo '  D3BS_TEST_POSTGRES_DSN=postgresql://localhost:5432/postgres make harness'; \
		exit 1; \
	fi
	uv run python scripts/phase5_exit.py

# PR 5.4 / plan §3 item 8: the 20-prompt builder eval harness against a
# local Ollama server (must already be running with `ollama pull
# qwen2.5:3b` done — see docs/soak-methodology.md's builder-eval tier).
# `D3BS_EGRESS_ALLOW_HTTP`/`D3BS_EGRESS_ALLOW_HOSTS` open the loopback
# HTTP egress the generic driver's url policy otherwise blocks
# (core/urlpolicy.py) — the same opt-in tests/live's Ollama leg needs.
# Override `EVAL_MODEL`/`EVAL_BASE_URL` for a different local model/port;
# for a hosted OpenAI-compatible endpoint, call scripts/builder_eval.py
# directly with `--base-url`/`--api-key`/`--model` instead.
EVAL_MODEL ?= qwen2.5:3b
EVAL_BASE_URL ?= http://127.0.0.1:11434/v1
eval-builder:
	D3BS_EGRESS_ALLOW_HTTP=1 D3BS_EGRESS_ALLOW_HOSTS=127.0.0.1 \
	uv run python scripts/builder_eval.py \
		--base-url $(EVAL_BASE_URL) --api-key ollama --model $(EVAL_MODEL) \
		--baseline tests/eval/baselines/qwen2.5-3b.json --fail-under-baseline \
		--out report.json

# Deliberately does not start anything — `d3bs web` is a single-writer
# process (docs/web.md); starting a second one against the same state dir
# races the first. Print the command instead of running it.
web:
	@echo "d3bs web is a single-writer process — this target won't start one for you."
	@echo "If nothing is already running:"
	@echo "  uv run d3bs web"
	@echo "Then open http://localhost:3000/app and paste the API token d3bs web prints."
	@echo "See docs/web.md."

clean:
	find . -type d -name __pycache__ -not -path './.venv/*' -exec rm -rf {} +
	rm -rf .pytest_cache .mypy_cache .ruff_cache htmlcov .coverage .coverage.*
