# d3bs

> Multi-agent CLI that turns a Jira ticket into a reviewed merge request — automatically.

[![ci](https://github.com/lzinik/d3bs/actions/workflows/ci.yml/badge.svg)](https://github.com/lzinik/d3bs/actions/workflows/ci.yml)
[![security](https://github.com/lzinik/d3bs/actions/workflows/security.yml/badge.svg)](https://github.com/lzinik/d3bs/actions/workflows/security.yml)
![python](https://img.shields.io/badge/python-3.12%2B-blue)
![license](https://img.shields.io/badge/license-proprietary-lightgrey)

---

## Quick install

```bash
# 1. Install (private repo — needs SSH access to lzinik/d3bs)
pipx install "d3bs[claude] @ git+ssh://git@github.com/lzinik/d3bs"

# 2. One-shot bootstrap: prereq checks + auth + sandbox image build + smoke test
d3bs init

# 3. Solve a ticket
cd ~/work/my-project
d3bs solve PROJ-123
```

`d3bs init` is re-runnable and idempotent — finished steps (existing
keyring entries, existing image tag) are detected and skipped.

---

## What it does

`d3bs` reads a Jira ticket, runs a **6-stage agent pipeline** inside a
throwaway Docker sandbox, and opens a merge request on GitLab. The
stages are: **ticket_reader → context_gatherer → implementer →
validator → diff_capture → mr_author**. A run on a 60k-file monorepo
takes ~5–10 min fresh, ~3–5 min warm (clone + profile cache hit).

The core design principle is **LLM decides, orchestrator acts**. Agents
return Pydantic-validated structured data via recorder tools
(`record_ticket_analysis`, `record_context`, `record_mr_metadata`, …).
Deterministic Python performs every action that leaves the process —
`git push`, MR creation, Jira comments, secret scrubbing. Each ticket
gets its own sandbox container; the LLM never has direct network
access to the outside world.

---

## Example invocation

```bash
$ d3bs solve PROJ-123 --repo team/app
  using repo: gitlab.example.com:team/app (auto-detected from origin)
  ✓ MR opened: https://gitlab.example.com/team/app/-/merge_requests/142
```

With `D3BS_LOG_FORMAT=json` (recommended for daemon mode), each stage
emits a structured log line:

```
event=stage.complete   stage=implementer  duration_ms=18420  token_input=12100  token_output=380   status=ok
event=solve.cache      tier=context       status=hit         ticket_id=PROJ-42  repo=team/app
event=solve.complete   ticket_id=PROJ-42  repo=team/app      status=ok          duration_ms=24180
```

Ship those to your log aggregator for cost + latency dashboards. See
[`docs/soak-methodology.md`](docs/soak-methodology.md) for the
fixture-based regression suite that turns these into trend lines.

---

## CLI commands at a glance

| Command | Purpose |
|---|---|
| `d3bs init` | One-shot bootstrap: prereq checks, auth login, sandbox build, smoke test. |
| `d3bs solve <ticket>` | Run the full 6-stage pipeline; open an MR. |
| `d3bs comments <mr>` | Process unresolved review comments on an MR. |
| `d3bs run <preset> <target>` | Named mini-pipeline: `analyze`, `explore`, or `enrich-mr`. |
| `d3bs agent run <agent>` | Invoke one built-in agent in isolation. |
| `d3bs agents` | List built-in agents. |
| `d3bs pipelines` | List built-in pipelines + their stages. |
| `d3bs auth login` | Store Jira / GitLab / Anthropic credentials in OS keyring. |
| `d3bs auth status` | Show which providers are configured. |
| `d3bs auth logout` | Remove stored credentials. |
| `d3bs cache status` | Show cache size + entry counts per tier (clones/profiles/contexts). |
| `d3bs cache clean` | Reclaim disk; supports `--older-than 30d`, `--dry-run`, `--tiers`. |
| `d3bs daemon start` | Run as a webhook server (FastAPI + asyncio queue + worker pool). |
| `d3bs daemon status` | Query a running daemon's `/status` endpoint. |
| `d3bs config-check` | Validate configuration without running anything. |

All commands accept `--repo <ns/name>` to override auto-detection from
`git remote get-url origin`, `--config <path>` to point at a YAML, and
`-v/--verbose` for DEBUG logs. Use `d3bs <cmd> --help` for the full
flag set.

---

## Configuration

Three config tiers, evaluated in this order:

1. **`--config <path>`** — explicit YAML file. Highest priority.
2. **Environment variables** — zero-YAML startup, suitable for CI / Docker.
3. **OS keyring** — populated by `d3bs auth login`, the developer-laptop default.

### Minimum required

For `d3bs solve` to work, exactly one of these must be true:

- You ran `d3bs auth login` (Jira + GitLab + Anthropic credentials in keyring), **or**
- These env vars are set: `JIRA_URL`, `JIRA_TOKEN`, `JIRA_EMAIL` (Cloud), `GITLAB_URL`, `GITLAB_TOKEN`, plus `ANTHROPIC_API_KEY`.

### Environment variables

**Required (env-vars path):**

| Var | Purpose |
|---|---|
| `ANTHROPIC_API_KEY` | LLM API key. `D3BS_API_KEY` accepted as alias. |
| `JIRA_URL` | Jira base URL, e.g. `https://you.atlassian.net`. |
| `JIRA_EMAIL` | Jira email (Cloud, basic auth). Omit for Server/DC bearer auth. |
| `JIRA_TOKEN` | Jira API token. |
| `GITLAB_URL` | GitLab base URL. |
| `GITLAB_TOKEN` | GitLab PAT with `api`, `read_repository`, `write_repository`. |

**Optional:**

| Var | Default | Purpose |
|---|---|---|
| `D3BS_DEFAULT_REPO` | — | Default `--repo` argument when not auto-detected. |
| `D3BS_LLM_MODEL` | `claude-sonnet-5` | Model for agents without their own override. |
| `D3BS_LLM_PROVIDER` | `anthropic` | LLM backend. |
| `D3BS_LLM_BASE_URL` | — | Base-URL override (Azure, proxies). |
| `D3BS_LOG_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARNING`/`ERROR`. |
| `D3BS_LOG_FORMAT` | `text` | `text` or `json`. JSON recommended for daemon. |
| `D3BS_SANDBOX_IMAGE` | `python:3.12-slim` | Sandbox Docker image. Set to `d3bs-sandbox:latest` after `d3bs init`. |
| `D3BS_SANDBOX_IMAGE_DIGEST` | — | Pin sandbox image to a `sha256:…` digest (supply-chain). |
| `D3BS_SANDBOX_NETWORK` | `bridge` | `none` to block container network access (hardened). |
| `D3BS_CACHE_ROOT` | `~/.cache/d3bs` | Override cache directory. |
| `D3BS_DAEMON_PORT` | `8080` | Daemon TCP port. |
| `D3BS_DAEMON_WORKERS` | `3` | Daemon worker count. |
| `D3BS_DAEMON_API_TOKEN` | — | Bearer token gating the daemon's `/status` endpoint. |

Webhook secrets (used in daemon mode) are configured per-provider in
the YAML config under `providers.<jira|gitlab>.webhook_secret`. They
support `${VAR}` env expansion — see
[`docs/deployment.md`](docs/deployment.md) for the full daemon
configuration.

---

## Sandbox image

Each pipeline run executes inside a Docker sandbox. The bundled
`Dockerfile.sandbox` produces a polyglot image with Python, Node, and
git pre-installed.

```bash
# Build manually:
docker build -f Dockerfile.sandbox -t d3bs-sandbox:latest .

# Or let `d3bs init` do it for you (extracts the bundled Dockerfile,
# runs the build, smoke-tests the result):
d3bs init
```

In production, pin the image digest:

```bash
export D3BS_SANDBOX_IMAGE="d3bs-sandbox:latest"
export D3BS_SANDBOX_IMAGE_DIGEST="sha256:<digest from `docker image inspect`>"
export D3BS_SANDBOX_NETWORK="none"   # if your repos don't fetch deps at test time
```

---

## Architecture

```
            ┌────────────────────────────────────────────────────┐
            │                   d3bs orchestrator                │
            │           (deterministic Python; no LLM calls)     │
            └────────────────────────────────────────────────────┘
                              │                    │
                              ▼                    ▼
   Jira ticket ─►  ┌───────────────┐    ┌───────────────────┐  ─► GitLab MR
                   │  6-stage      │    │  Docker sandbox    │
                   │  agent        │    │  (per-run, --rm,   │
                   │  pipeline     │    │   no host network) │
                   └───────────────┘    └───────────────────┘
                          │
       ┌──────────────────┼──────────────────┬──────────────┐
       ▼                  ▼                  ▼              ▼
 ticket_reader   context_gatherer    implementer        validator
       │                  │                  │              │
       └──► diff_capture ──► mr_author ──► push + open MR ──┘
```

The full design (security boundary, three-tier cache, recorder-tool
contracts, scope-split escalation) is in
[`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Export packs

Any workflow can be exported to run inside **your own AI harness** —
Claude Code or any MCP-capable client — with the `d3bs-runtime` sidecar
performing the deterministic side effects on your machine:

```bash
d3bs workflow export ci_babysitter --out ./pack
```

See [`docs/export.md`](docs/export.md) for the pack anatomy, the
fidelity ladder, and the verified harness matrix.

## Documentation

- [`ARCHITECTURE.md`](ARCHITECTURE.md) — full system design, threat model, cache invariants.
- [`docs/deployment.md`](docs/deployment.md) — running `d3bs daemon` in production: TLS, systemd, nginx, security checklist.
- [`docs/export.md`](docs/export.md) — export packs: run workflows in your own AI harness.
- [`docs/soak-methodology.md`](docs/soak-methodology.md) — five-tier methodology for measuring quality, cost, and latency on real work.
- [`CHANGELOG.md`](CHANGELOG.md) — release notes.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — dev setup, tests, conventions.

---

## Development

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev,claude]"

# Lint + tests
ruff check src tests
pytest tests/unit -q

# Full suite (needs Docker + real Jira/GitLab creds for E2E)
pytest tests/ -q
```

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the full guide (commit
conventions, pre-commit, PR checklist).

---

## License

Proprietary. All rights reserved. See [`LICENSE`](LICENSE).
