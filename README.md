# d3bs

> Stateful graph workflows for AI dev automation — build cyclical multi-agent
> graphs in a visual editor, run them durably, bring any model (or none).

[![ci](https://github.com/lzinik/d3bs/actions/workflows/ci.yml/badge.svg)](https://github.com/lzinik/d3bs/actions/workflows/ci.yml)
[![security](https://github.com/lzinik/d3bs/actions/workflows/security.yml/badge.svg)](https://github.com/lzinik/d3bs/actions/workflows/security.yml)
![python](https://img.shields.io/badge/python-3.12%2B-blue)
![license](https://img.shields.io/badge/license-proprietary-lightgrey)
![hosted](https://img.shields.io/badge/hosted%20mode-private%20beta-orange)

---

## What it is

d3bs is a **vendor-neutral platform for stateful developer-automation
workflows**. You describe a workflow as a graph — LLM **agent** nodes,
deterministic **action** nodes, **timer** nodes, conditional edges, cycles —
and the engine runs it **durably**: every node execution is checkpointed,
timers park the run and survive restarts, budgets cap runaway loops, and a
crashed process resumes exactly where it stopped.

- **Model-agnostic.** Agents run on any OpenAI-compatible endpoint (OpenAI,
  Gemini, DeepSeek, local Ollama, …) or the Claude driver. No core feature
  depends on one vendor; the engine imports no AI SDK.
- **Or no model at all.** Export any workflow as a pack that runs inside
  **your own AI harness** — Claude Code, Codex, Gemini CLI, or any
  MCP-capable client — with the `d3bs-runtime` sidecar doing the
  deterministic side effects. No d3bs API key involved.
- **Visual editor.** `d3bs web` serves a control plane with a React Flow
  graph editor — typed per-node inspectors, budget/trigger editors, and
  validation errors anchored on the canvas — plus an **Agents** section
  (customize any builtin with one-click revert, or create your own; the
  instruction editor detects template parameters live), a run monitor
  with live event streams, a template gallery, and connector management.
- **AI-assisted authoring.** Describe a workflow in English and the
  builder plans it (you approve the plan), generates the graph, and
  repairs it against validation; a **canvas copilot** chat edits the live
  graph ("route failures to escalated") and answers questions about it;
  agent instructions draft with AI. All of it runs on whatever model you
  configured — including local ones.
- **Connects to your tools.** Jira, GitHub, and GitLab providers; webhook
  triggers map provider payloads into workflow inputs.
- **Self-hosted, with hosted in private beta.** Single-user on SQLite
  (`d3bs web`) is the primary, recommended path. Multi-tenant on
  Postgres (`d3bs serve` + `d3bs worker`) — per-tenant API keys,
  encrypted credentials, webhook ingress, usage metering, a context
  store — exists and is CI-tested, but is offered as a private beta to
  trusted tenants until task-per-run compute isolation lands; see
  "Delivery modes" below.

The design spine is **LLM decides, orchestrator acts**: agents return
Pydantic-validated structured data via recorder tools; deterministic Python
performs every side effect that leaves the process (git ops, MR/PR calls,
comments, secret scrubbing).

The original d3bs — a one-shot pipeline that turns a Jira ticket into a
reviewed GitLab MR inside a Docker sandbox — is still here, as **one example
workflow** (and the `d3bs solve` CLI). Its babysitter successor watches CI
on an open PR for days, across restarts, and that is the shape the platform
generalizes.

---

## Delivery modes

d3bs ships four ways to run a workflow. See
[`docs/adr/0001-delivery-mode.md`](docs/adr/0001-delivery-mode.md) for
the decision behind this list and [`docs/deployment.md`](docs/deployment.md)
for the deployment-shaped detail on the two server modes.

| Mode | What runs it | AI credentials | Status |
| --- | --- | --- | --- |
| **Self-host web** (`d3bs web`) | Your machine/infra, one process, SQLite | Your key, or any OpenAI-compatible endpoint | **Primary, recommended.** |
| **Export packs** | Your own AI harness (Claude Code, Codex, Gemini CLI, any MCP client) + the `d3bs-runtime` sidecar | None — your existing AI seat | Shipped; see [`docs/export.md`](docs/export.md). |
| **Hosted** (`d3bs serve` + `d3bs worker`) | d3bs-operated or self-run Postgres multi-tenant cluster | BYO key per tenant | **Private beta** — trusted tenants only, until task-per-run isolation exists; see [`docs/hosted.md`](docs/hosted.md). |
| **CLI, headless** | Either server mode, or a bare `d3bs workflow run` against local SQLite | Same as the mode it talks to | Shipped; no browser required for any of the above. |

Self-host and export packs need no d3bs-side credentials at all beyond
whatever LLM/provider keys the workflow itself uses. Hosted is real,
CI-tested code — the private-beta label is about who it's offered to
(trusted tenants, not self-serve sign-up) while per-run compute
isolation is still process-level rather than task-per-run; see the ADR
for the exact constraints.

---

## Quick start

```bash
# 1. Install (private repo — needs SSH access to lzinik/d3bs), pinned to
#    the latest tagged release rather than a moving HEAD:
pipx install "d3bs[claude] @ git+ssh://git@github.com/lzinik/d3bs@v0.1.0"

# 2. One-shot bootstrap: prereq checks + auth + optional sandbox build
d3bs init

# 3. Start the control plane and open the editor
d3bs web
# → http://127.0.0.1:8787  (prints the API token on first run only;
#   after that, use --show-token or read ~/.local/state/d3bs/web_token.
#   To hand a second caller its own revocable token instead of sharing
#   that one: `d3bs token create <label>` — see docs/web.md.)
```

> `v0.1.0` predates the platform pivot (see `CHANGELOG.md`'s
> `[0.1.0-pre]` section) — pin to the latest tag once one exists.
> Once a `v0.2.0`-or-later release is cut, its GitHub Release page
> carries a prebuilt wheel + SBOM + provenance attestation, and
> `pipx install` can point at that instead — no SSH key needed, just
> `gh` and repo read access:
> ```bash
> gh release download v0.2.0 -R lzinik/d3bs -p '*.whl'
> pipx install "./d3bs-0.2.0-py3-none-any.whl[claude]"
> ```
> See [`docs/releasing.md`](docs/releasing.md) for how releases are cut
> and verified.

From the web app: create a workflow from the template gallery, **describe
it and let the builder generate it**, or start from scratch; edit the
graph visually (or via the copilot chat), trigger a run, and watch the
live event stream. The same workflows run headless:

```bash
d3bs workflow list
d3bs workflow run ci_babysitter --input repo_path=team/app --input mr_id=142
d3bs workflow status <run-id>
d3bs workflow export ci_babysitter --out ./pack   # run it in your own AI harness
```

`d3bs init` is re-runnable and idempotent — finished steps (existing keyring
entries, existing image tag) are detected and skipped.

---

## CLI commands at a glance

### Platform

| Command | Purpose |
|---|---|
| `d3bs init` | One-shot bootstrap: prereq checks, auth login, optional sandbox build. |
| `d3bs web` | Serve the web API + editor (engine + scheduler in-process, SQLite, single writer). |
| `d3bs serve` | Hosted-mode API server (Postgres, multi-tenant; pair with workers). |
| `d3bs worker` | Hosted-mode execution worker (leases, heartbeats, crash reaping). |
| `d3bs workflow list` | List built-in + stored workflows. |
| `d3bs workflow run <name>` | Trigger a run with `--input k=v` pairs. |
| `d3bs workflow status <run>` | Show run state, node executions, counters. |
| `d3bs workflow resume <run>` | Resume a parked/interrupted run. |
| `d3bs workflow watch` | Run the wake scheduler loop (headless mode only — `d3bs web` embeds it). |
| `d3bs workflow export <name>` | Export a pack (`--format claude,generic,codex,gemini`). |
| `d3bs tenant create/list` | Hosted-mode tenant administration. |
| `d3bs tenant key-issue/key-revoke` | Issue/revoke per-tenant API keys. |
| `d3bs tenant cred-set/cred-list/cred-delete` | Manage per-tenant encrypted credentials. |
| `d3bs tenant webhook-url <tenant>` | Print a tenant's webhook ingress URL. |
| `d3bs auth login/status/logout` | Manage provider credentials in the OS keyring. |
| `d3bs config-check` | Validate configuration without running anything. |

### Legacy pipeline (the ticket → MR example, still supported)

| Command | Purpose |
|---|---|
| `d3bs solve <ticket>` | Run the 6-stage ticket→MR pipeline; open an MR. |
| `d3bs comments <mr>` | Process unresolved review comments on an MR. |
| `d3bs run <preset> <target>` | Named mini-pipeline: `analyze`, `explore`, or `enrich-mr`. |
| `d3bs agent run <agent>` | Invoke one built-in agent in isolation. |
| `d3bs agents` / `d3bs pipelines` | List built-in agents / pipelines (the web app's Agents section lists AND edits them). |
| `d3bs cache status/clean` | Inspect and reclaim the clone/profile/context caches. |
| `d3bs daemon start/status` | Legacy webhook server (superseded by `d3bs serve`). |

All commands accept `--config <path>` to point at a YAML and `-v/--verbose`
for DEBUG logs. Use `d3bs <cmd> --help` for the full flag set. The agent
editor and the AI builder/copilot are web-app surfaces (no CLI) — see
[`docs/web.md`](docs/web.md).

---

## Configuration

Three config tiers, evaluated in this order:

1. **`--config <path>`** — explicit YAML file. Highest priority.
2. **Environment variables** — zero-YAML startup, suitable for CI / Docker.
3. **OS keyring** — populated by `d3bs auth login`, the developer-laptop default.

### What you actually need

- **To edit and export workflows:** nothing. No credentials at all.
  (AI authoring — Describe-it, the copilot, Generate-with-AI — needs a
  model like any agent run.)
- **To run agent nodes:** one LLM credential — `ANTHROPIC_API_KEY` (the
  Claude Code SDK harness, `D3BS_LLM_PROVIDER` default `anthropic`/
  `claude-code`), or `D3BS_LLM_PROVIDER=openai-compatible` +
  `D3BS_LLM_BASE_URL` (+ key) for any OpenAI-compatible endpoint (local
  models included), or `D3BS_LLM_PROVIDER=anthropic-messages` + an
  `ANTHROPIC_API_KEY` to call Anthropic's own API over plain HTTP with no
  SDK/OAuth involved.
- **To touch Jira / GitHub / GitLab:** that provider's credential — a
  *connector*, configurable in the web app or via `d3bs auth login`.
- **Hosted mode:** a Postgres DSN (`--db-url` or `D3BS_DATABASE_URL`);
  tenants bring their own per-tenant credentials via the API.

### Environment variables

| Var | Default | Purpose |
|---|---|---|
| `ANTHROPIC_API_KEY` | — | LLM key for the Claude Code harness or the `anthropic-messages` driver. `D3BS_API_KEY` accepted as alias. |
| `D3BS_LLM_PROVIDER` | `anthropic` | LLM backend: `claude-code` (the Claude Agent SDK harness; `anthropic` is a permanent alias — same behaviour, same key), `anthropic-messages` (plain HTTP against the Anthropic Messages API, no SDK/OAuth), or `openai-compatible`. See `docs/adr/0003-driver-convergence.md`. |
| `D3BS_LLM_BASE_URL` | — | Base URL for `openai-compatible` (Ollama, Azure, proxies, …) or `anthropic-messages` (default `https://api.anthropic.com`). |
| `D3BS_LLM_MODEL` | `claude-sonnet-5` | Model for agents without their own override. |
| `D3BS_WEB_PORT` | `8787` | `d3bs web` port. |
| `D3BS_DATABASE_URL` | — | Postgres DSN for `serve` / `worker` / `tenant` commands. |
| `D3BS_PLATFORM_LLM_BASE_URL` | — | Hosted mode: platform-managed inference fallback endpoint. |
| `JIRA_URL` / `JIRA_EMAIL` / `JIRA_TOKEN` | — | Jira connector (optional). |
| `GITLAB_URL` / `GITLAB_TOKEN` | — | GitLab connector (optional). |
| `D3BS_LOG_LEVEL` / `D3BS_LOG_FORMAT` | `INFO` / `text` | Logging; `json` recommended for servers. |
| `D3BS_SANDBOX_IMAGE` | `python:3.12-slim` | Docker image for workspace-using workflows. |
| `D3BS_SANDBOX_IMAGE_DIGEST` | — | Pin sandbox image to a `sha256:…` digest (supply-chain). |
| `D3BS_SANDBOX_NETWORK` | `none` | No container network by default; `bridge` opts into full outbound. Does NOT by itself fix `python:*-slim`'s missing `git` — see "Sandbox image" below. |
| `D3BS_SANDBOX_READONLY_ROOTFS` | `false` | `1`/`true` for `--read-only` rootfs. Opt-in: breaks images that `pip install`/`npm install`/apt-install at runtime. |
| `D3BS_SANDBOX_RUN_AS_HOST_USER` | `linux`: on, `macOS`: off | `--user <host uid:gid>` so sandbox-written files are host-owned, not root-owned. Off by default on macOS pending Docker Desktop bind-mount verification. |
| `D3BS_SANDBOX_MAX_OUTPUT_BYTES` | `1048576` | Per-stream (stdout/stderr) cap on captured `exec()` output; excess is streamed and discarded, not buffered. |
| `D3BS_SANDBOX_ORPHAN_MAX_AGE` | `6` | Hours a labelled sandbox container must age before the orphan-GC sweep removes it (containers younger than this are never touched). |
| `D3BS_CACHE_ROOT` | `~/.cache/d3bs` | Override cache directory. |
| `D3BS_OTEL_ENABLED` | `0` | `1` turns on OpenTelemetry span/metric export (needs the `d3bs[otel]` extra); a true no-op otherwise. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | Standard OTel var: where spans/metrics export to. |
| `D3BS_OTEL_SERVICE_MODE` | `unknown` | Resource `service.name=d3bs-<mode>` — set per process (`web`/`serve`/`worker`). |
| `D3BS_METRICS_PUBLIC` | `0` | `1` exposes `GET /metrics` unauthenticated (for a scraper with no credential). |
| `D3BS_RATE_LIMIT_ENABLED` | `1` | `0` disables the `/api/*` rate limiter outright. |
| `D3BS_RATE_LIMIT_RPM` / `D3BS_RATE_LIMIT_BURST` | `600` / `120` | Default `/api/*` token-bucket sustained rate / burst. |
| `D3BS_RATE_LIMIT_BUILDER_RPM` / `D3BS_RATE_LIMIT_BUILDER_BURST` | `60` / `20` | Tighter bucket for `/api/builder/*` and `/api/workflows/*/trigger`. |
| `D3BS_TENANT_MAX_CONCURRENT_RUNS` | `4` | Hosted: default per-tenant worker concurrency cap (`tenants.max_concurrent_runs` overrides per tenant). |

Stored workflow documents support `${VAR}` env expansion, and — in hosted
mode — `${secret:KEY}` references resolved from the tenant credential store
at trigger time. Webhook secrets live per-provider under
`providers.<name>.webhook_secret`.

---

## Architecture

```
                 ┌──────────────────────────────────────────────────┐
                 │              d3bs orchestrator                   │
                 │  (deterministic Python; engine imports no AI SDK)│
                 └──────────────────────────────────────────────────┘
                        │                │                 │
   webhook / manual ────┤                │                 │
                        ▼                ▼                 ▼
                ┌──────────────┐  ┌──────────────┐  ┌─────────────────┐
   trigger ──►  │ durable graph│  │ LLM drivers  │  │ providers        │
                │ engine       │  │ (Claude SDK  │  │ (Jira / GitHub / │
                │ agent/action/│  │  or any      │  │  GitLab) +       │
                │ timer nodes, │  │  OpenAI-     │  │  Docker workspace│
                │ cycles,      │  │  compatible) │  │                  │
                │ checkpoints, │  └──────────────┘  └─────────────────┘
                │ timer parks, │
                │ budgets      │──► SQLite (web) / Postgres (hosted)
                └──────────────┘
                        │
                        └──► export packs (claude / generic / codex / gemini)
```

The full design — durable-execution model, security boundary, vendor-
neutrality invariants, hosted topology — is in
[`ARCHITECTURE.md`](ARCHITECTURE.md). The legacy 6-stage pipeline engine is
documented in [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md).

---

## Export packs

Any workflow can be exported to run inside **your own AI harness** — Claude
Code, Codex, Gemini CLI, or any MCP-capable client — with the `d3bs-runtime`
sidecar performing the deterministic side effects on your machine:

```bash
d3bs workflow export ci_babysitter --out ./pack
```

See [`docs/export.md`](docs/export.md) for the pack anatomy, the fidelity
ladder, and the verified harness matrix.

---

## Sandbox image

Workflows that use a git workspace execute repo work inside a Docker
sandbox. The bundled `Dockerfile.sandbox` produces a polyglot image with
Python, Node, and git pre-installed.

```bash
docker build -f Dockerfile.sandbox -t d3bs-sandbox:latest .
# or let `d3bs init` build + smoke-test it for you
```

The sandbox network defaults to `none`, so a base image that lacks `git`
(the stock `D3BS_SANDBOX_IMAGE=python:3.12-slim` default) cannot
apt-install it at startup — `start()` fails fast rather than hang or
silently run without git. The reliable fix is
`D3BS_SANDBOX_IMAGE=d3bs-sandbox:latest` (build it above; ships git
preinstalled, needs no network). `D3BS_SANDBOX_NETWORK=bridge` is also
offered in the error message, but for Debian/Ubuntu-derived images
(`python:*-slim` included) it usually still fails: `apt-get`'s
privilege-separated download step needs `CAP_SETUID`/`CAP_CHOWN`/
`CAP_DAC_OVERRIDE`, which the sandbox's unconditional `--cap-drop ALL`
removes (verified live) — reopening the network alone doesn't restore
those capabilities, and we don't reopen them, since doing so would undo
most of what `--cap-drop ALL` buys on a container with the host
workspace bind-mounted in. Alpine/Fedora-derived custom images (`apk`/
`microdnf`, no privilege-separated install step) may still work with
`bridge`. In production, pin the image digest (`D3BS_SANDBOX_IMAGE_DIGEST`)
and use the pre-built image rather than relying on runtime install (see
the Configuration table above).

---

## Documentation

- [`ARCHITECTURE.md`](ARCHITECTURE.md) — platform system design, durable-execution model, security boundary.
- [`docs/adr/README.md`](docs/adr/README.md) — architecture decision records: the log of significant, hard-to-reverse decisions and why.
- [`docs/platform-roadmap.md`](docs/platform-roadmap.md) — the platform definition + phased roadmap, with a current status table.
- [`docs/web.md`](docs/web.md) — the `d3bs web` control plane.
- [`docs/hosted.md`](docs/hosted.md) — hosted multi-tenant mode: tenancy, credentials, workers, metering.
- [`docs/export.md`](docs/export.md) — export packs: run workflows in your own AI harness.
- [`docs/sandbox-decision.md`](docs/sandbox-decision.md) — hosted sandbox architecture decision.
- [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md) — the original 6-stage ticket→MR engine.
- [`docs/deployment.md`](docs/deployment.md) — deployment notes (web / serve / worker; legacy daemon).
- [`docs/soak-methodology.md`](docs/soak-methodology.md) — five-tier methodology for measuring quality, cost, and latency.
- [`docs/threat-model.md`](docs/threat-model.md) — assets, trust boundaries, attacker set, and what each delivery mode does and does not defend against.
- [`SECURITY.md`](SECURITY.md) — supported versions and how to report a vulnerability.
- [`CHANGELOG.md`](CHANGELOG.md) — release notes.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) — dev setup, tests, conventions.

---

## Development

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
uv sync --extra dev --extra claude   # uv.lock is the supply-chain anchor;
                                      # CI installs the same way with --frozen
source .venv/bin/activate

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
