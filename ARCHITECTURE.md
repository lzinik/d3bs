# d3bs — Architecture

> **Audience:** engineers joining the project who have never read the code.
> **Goal:** after 15 minutes of reading this, you can open any file in
> `src/d3bs/` and know why it exists.
>
> This documents the **platform**: the durable graph-workflow engine,
> vendor-neutral drivers, the web control plane, hosted multi-tenant mode,
> and export packs. The original fixed 6-stage `d3bs solve` pipeline engine
> — still supported, and the origin of several invariants described here —
> has its own deep dive in
> [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md).

---

## Table of contents

1. [What d3bs is](#1-what-d3bs-is)
2. [System map](#2-system-map)
3. [The workflow document](#3-the-workflow-document)
4. [The durable engine](#4-the-durable-engine)
5. [Stores: SQLite and Postgres](#5-stores-sqlite-and-postgres)
6. [Model-agnostic drivers](#6-model-agnostic-drivers)
7. [Security boundary](#7-security-boundary)
8. [Delivery modes](#8-delivery-modes)
9. [The web control plane](#9-the-web-control-plane)
10. [Hosted multi-tenant mode](#10-hosted-multi-tenant-mode)
11. [Export packs](#11-export-packs)
12. [Vendor-neutrality invariants](#12-vendor-neutrality-invariants)
13. [Where to extend](#13-where-to-extend)

---

## 1. What d3bs is

**One sentence:** d3bs runs developer-automation workflows expressed as
graphs — LLM agent nodes, deterministic action nodes, and timer nodes,
joined by conditional edges that may form cycles — durably (every step
checkpointed, timers park the run, crashes resume exactly where they
stopped), on any model or on none, with a strict separation between what
LLM agents *decide* and what the orchestrator deterministically *does*.

Four pillars:

1. **Durable graph engine.** Workflows are documents (YAML / dicts / the
   visual editor) executed by an engine that checkpoints every node
   execution, parks on timers instead of sleeping, enforces hard budgets,
   and resumes across restarts and crashes. A workflow can watch a PR for
   days through arbitrary process death.
2. **Model-agnostic.** Agent nodes run through an injected `StageRunner`.
   A generic, provider-agnostic agent loop is the reference runtime, driven
   through pluggable wire adapters — OpenAI-compatible (OpenAI, Gemini,
   DeepSeek, Ollama, proxies) and Anthropic Messages; the Claude Agent SDK
   harness stays available as an explicit opt-in provider (Sec.6). The
   engine and every `api/` module import **no vendor AI SDK** (CI-enforced).
3. **Runs anywhere.** Headless CLI, a single-user web control plane
   (`d3bs web`, SQLite), a hosted multi-tenant service (`d3bs serve` +
   `d3bs worker`, Postgres) — or **exported**: any workflow compiles to a
   pack that runs inside your own AI harness (Claude Code, Codex, Gemini
   CLI, any MCP client) with no d3bs credentials at all.
4. **LLM decides, orchestrator acts.** Agents return Pydantic-validated
   structured data via recorder tools; deterministic Python performs every
   side effect that leaves the process (git ops, MR/PR calls, comments,
   secret scrubbing).

---

## 2. System map

| Path | Responsibility |
|---|---|
| `src/d3bs/core/workflow/` | The platform core: `schema.py` (document models), `engine.py` (execution), `stage.py` (`StageSpec` / `StageResult` / the `StageRunner` callable type + `$`-ref resolution — moved out of `core/pipeline.py` in Phase 3 so the engine core never depends on the frozen legacy pipeline; also used by it, via re-export), `store.py` / `store_protocol.py` (SQLite backend + the store contract), `conditions.py` (edge-condition language), `refs.py` (`$trigger` / `$nodes` resolution), `trigger_map.py` (`$payload` webhook mapping), `actions.py` + `builtin_actions.py` (action registry), `scheduler.py` (wake scheduler), `work_queue.py` (queue seam). |
| `src/d3bs/core/drivers/` | LLM drivers: `loop.py` (the generic, provider-agnostic agent loop — the reference runtime), `openai_wire.py`/`openai_compat.py` (OpenAI-style endpoints), `anthropic_messages.py` (Anthropic Messages API), `_sdk.py` (Claude SDK harness — the only place the SDK is imported), `native_tools.py` (driver-side tool schemas). |
| `src/d3bs/core/toolcore.py`, `core/tools/` | Recorder-tool tables shared by every driver: shallow advertised schemas, deep Pydantic validation. Also `SessionTool` — caller-injected per-drive tools (the copilot's canvas-editing seam; never agent-selectable). |
| `src/d3bs/core/pipeline.py` | The frozen legacy pipeline orchestrator (removed at v0.3) — re-exports `StageSpec`/`StageResult`/`StageRunner` from `core/workflow/stage.py` for its own callers. Drivers additionally accept constructor-injected `extra_tools` (SessionTools) for the builder path. |
| `src/d3bs/agents/` | Built-in agent registry (`BUILTIN_AGENTS`) + Jinja2 prompt templates in `prompts/*.md`. Users edit agents in the web app: stored rows (per-tenant in hosted) shadow builtins by name; the resolver chain is stored → file overlay → builtin. |
| `src/d3bs/core/builder.py` | AI builder v1: the flat LLM-facing IR + compiler, generate/repair loop (≤3 rounds, errors name valid alternatives), needs-setup derivation, prompt grounding. SDK-free; drives any provider through the recorder doctrine. |
| `src/d3bs/core/builder_chat.py` | The canvas copilot: `GraphSession` + the 10-tool mutation vocabulary (SessionTools closing over the session), one-turn `chat_turn` with driver-divergence normalization (edits survive timeout/exhaustion) and an `on_mutation` observer — the streaming hook behind `/api/builder/chat/stream`. |
| `src/d3bs/workflows/` | Built-in workflow documents (`ticket_to_mr`, `ci_babysitter`, …) + `templates/*.yaml` (the gallery). |
| `src/d3bs/workflow_runtime.py` | Wires ONE process-global runtime: config → providers, stage runner, agent resolver, engine over the local store. |
| `src/d3bs/tenant_runtime.py` | Hosted mode: per-run, per-tenant runtime assembly — resolves tenant credentials (audited), builds providers/stage-runner/engine over a tenant-scoped store. |
| `src/d3bs/api/` | FastAPI control plane (`create_app(mode="web"|"serve")`): workflows, runs (+SSE), **agents (CRUD + catalogs)**, **builder (plan/generate/instructions/chat)**, connectors, context, tenant webhooks, auth, event bus. Imports no vendor SDK and no `d3bs.hosted` at module level. |
| `src/d3bs/hosted/` | Multi-tenant substrate on Postgres: `schema.py` (DDL), `store.py` (PostgresWorkflowStore), `tenants.py` (tenants + hashed API keys), `secrets.py` (Fernet credential store + access audit), `queue.py` (SKIP LOCKED work queue), `lease.py` (worker leases/heartbeats/reaper), `worker.py` (execution worker), `notify.py` (LISTEN/NOTIFY event relay), `dispatch.py`, `retrieval.py` (context store: lexical + optional pgvector semantic), `embeddings.py` (per-tenant embedding client), `fakes.py` (recording fakes). |
| `src/d3bs/export/` | Export packs: `pack.py` (assembly), `inline_doc.py`, `mcp_config.py`, `agent_cards.py`, `runbook.py`, `readme.py`, `conditions_text.py`. |
| `src/d3bs/core/providers/` | Jira / GitHub / GitLab clients + `RepoRef`; `core/sandbox/` Docker workspace. |
| `src/d3bs/cli/` | Typer CLI, split (PR 3.2) into `_common.py` (root `app` + shared helpers), `platform.py` (`web`, `serve`, `worker`, `workflow *`, `db *`, `token *`, `agents`, `auth *`, `cache *`, `config-check`, `init`), `tenant.py` (`tenant *`), and `legacy.py` (the frozen legacy pipeline under `d3bs legacy ...` — `solve`, `comments`, `run`, `agent run`, `pipelines`, `daemon *`; pre-Phase-3 top-level names still work as hidden, deprecation-printing aliases). `__init__.py` registers every sub-app/command onto `app`, in the order that fixes `--help` output. |
| `src/d3bs/orchestrator.py`, `core/pipeline.py`, `pipelines/`, `core/cache/`, `daemon.py` | The legacy 6-stage pipeline engine, frozen and removed at v0.3 — see [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md). |

---

## 3. The workflow document

Schema v0 (`core/workflow/schema.py`; all models `extra="forbid"`). A
document is a graph: **nodes**, **edges**, a **trigger**, and a mandatory
**limits** block. Because `with` / `from` / `if` are Python keywords, the
models use field aliases — YAML documents use the natural keys.

```yaml
workflow: ci_babysitter
description: Watch CI on an open MR; diagnose and comment on failures.
trigger:
  type: manual            # or: webhook (provider + events + map)
  inputs: { repo_path: "!required", mr_id: "!required" }
limits:                   # mandatory, no defaults — budgets are explicit
  max_node_executions: 50
  max_duration: 7d
  max_llm_calls: 20
nodes:
  - id: check
    type: action
    action: repo.ci_status
    with: { repo_path: $trigger.repo_path, mr_id: $trigger.mr_id }
  - id: diagnose
    type: agent
    agent: ci_failure_analyst          # a named, reusable agent
    inputs: { repo_path: $trigger.repo_path, mr_id: $trigger.mr_id,
              check: $nodes.check.outputs.status }
  - id: wait
    type: timer
    duration: 15m
edges:
  - { from: check, to: diagnose, if: "$nodes.check.outputs.status == 'failed'" }
  - { from: check, to: done,     if: "$nodes.check.outputs.status == 'passed'" }
  - { from: check, to: wait }          # else keep watching
  - { from: wait,  to: check, max_fires: 300 }
```

- **Node kinds:** `agent` (a named agent or a non-LLM `runner:`), `action`
  (registry call with `with:` args), `timer` (`duration: ^\d+(s|m|h|d)$`),
  `human` (PR 5.1: an approval gate — `prompt:` shown to a person,
  `choices:` the decisions offered (1-8, default `[approve, reject]`,
  `timeout` reserved for the engine's own unattended decision), optional
  `timeout:` after which the run auto-decides `"timeout"` — same cap as
  a timer's `duration:`). Shared knobs: `retry {max, backoff_seconds}`,
  `timeout_seconds`, `needs_workspace`, `edge_mode: all|first`, declared
  `outputs`.
- **The action registry** (`core/workflow/builtin_actions.py`) mixes
  curated, provider-specific verbs (`git.*`, `jira.*`, `gitlab.*`,
  `repo.*`, `escalate.*`, `context.*`) with four **generic** actions —
  `http.fetch`/`http.request` (any HTTP endpoint, per-hop egress policy),
  `shell.run` (any command, sandbox-only — never the host), and
  `mcp.call` (any tool on an operator-configured MCP server,
  `DevflowConfig.mcp_servers` — a workflow document names a server but
  can never define one). Every action declares an `Idempotency` class
  (`RETRY_SAFE`/`REPLAY_SAFE`/`NEVER_RERUN` — see `core/workflow/
  actions.py`) the engine's retry/crash-resume logic and `schema.py`'s
  load-time `retry.max` check both consume identically regardless of
  which of the two groups an action belongs to. See §7 invariant 8 and
  `docs/threat-model.md` §3.7 for the trust boundaries the generic four
  add.
- **Edges** may target the terminal sentinels `done` / `failed` /
  `escalated`. `if:` conditions compile at validation time; `max_fires`
  gives a durable per-run cap (an exhausted edge evaluates false) — the
  bounded-cycle primitive.
- **Conditions** (decision #4, PR 3.3, `core/workflow/expr.py`): a small
  in-house, dependency-free, restricted grammar is the PRIMARY
  evaluator — a tokenizer + recursive-descent parser + a pure, total
  evaluator with no arithmetic, no method calls, and a fixed filter set
  (`default lower upper trim length int string startswith endswith
  contains matches`). The `$` sigil is mandatory on a ref
  (`$trigger.<path>` / `$nodes.<id>.status|outputs.<path>|error` /
  `$run.<field>`); a missing ref reads as `null` rather than raising,
  and an incompatible-type ordering comparison is `false` rather than a
  `TypeError` — evaluation is bounded (AST depth/length caps) and needs
  no wall-clock timeout. A bare (un-sugared) condition, or one using
  arithmetic/method calls/anything else outside the grammar, falls back
  — for one release, deprecated, `D3BS_CONDITIONS_STRICT=1` rejects it
  instead — to the hardened Jinja sandbox this replaced (still immutable
  + binop-guarded + a 2s wall-clock backstop in `engine._eval_condition`,
  for exactly the reason a general template language needs one and this
  grammar does not). See `docs/adr/0002-condition-language.md` for the
  full rationale, the EBNF, and the deliberate Jinja-divergences.
- **Data flow:** `$trigger.x` and `$nodes.<id>.outputs.<key>` references
  resolve through `refs.py` — as whole values (any type) or embedded
  inside longer strings (`d3bs/$trigger.ticket_id`; `$$` escapes a
  literal `$`). A dotted `$` token with any other root (`$triger.x`,
  `$stages.x`) is a typo: rejected at validation and at resolution,
  never passed through as a literal. Dotless forms (`$HOME`, `$5`,
  `$(cmd)`, `${VAR}`) are not references. Agent `inputs` keys are the
  Jinja2 variables of the agent's prompt template. A webhook run's raw
  delivery payload is also always reachable as `$trigger.payload` (not
  just via values explicitly listed in `trigger.map`). Sigil collapse
  (decision #4) folds bind-time credential references the same way: a
  document-level `secrets:` block (`NAME -> {secret: KEY} | {env: VAR}`)
  is referenced as `$secrets.NAME` inside a node's `with:` only —
  resolved at action-bind time through the identical path
  `${secret:KEY}`/`${VAR}` (still accepted, deprecated) use; see
  "Environment references in stored documents" in `docs/hosted.md`.
- **Triggers:** `manual` (caller supplies `inputs`; `"!required"` marks
  mandatory ones), `webhook` (provider + events + a `map` of
  `$trigger.payload.<path>` extractions — `$payload.<path>` is the
  deprecated spelling; every required input must be mapped — statically
  checked), or `schedule` (PR 5.2: a standard 5-field
  `cron` expression + `timezone`, in-house-parsed —
  `core/workflow/cron.py`, no `croniter` dependency. A schedule has no
  delivery payload, so every input must carry a default — `"!required"`
  is rejected at load time, unlike the other two trigger types. The
  binding is a store row (`workflow_schedules`, one per workflow;
  `sync_schedule`/`claim_due_schedules`/`mark_schedule_run` on the
  `WorkflowStore` Protocol — the SAME surface both backends implement,
  unlike webhook bindings, which are hosted-only). Firing: `d3bs
  workflow watch` / `d3bs web`'s in-process `WakeScheduler` claims due
  schedules after its resume pass; hosted's `HostedWorker.tick` claims
  them after its run-claim pass, respecting remaining capacity. Both
  paths share the misfire policy: claiming a due schedule atomically
  advances its `next_fire_at` from the CURRENT time (not from the
  missed occurrence), so an outage never produces a catch-up storm —
  a schedule fires at most once per claim, however late that claim is).
  Every trigger type remains manually triggerable.
- **Validation** (`load_workflow_doc`): duplicate/reserved ids, endpoint
  resolution, condition compilation, at-least-one-terminal-edge, and full
  reachability from `start`.

Agents themselves are **named, reusable entities**: description, Jinja2
instruction template, optional model override, tool whitelist,
iteration/timeout caps, hooks. Builtins ship in `BUILTIN_AGENTS`; users
edit agents in the app — a stored row (per-tenant in hosted mode)
**shadows** the builtin of the same name (delete = revert), and custom
agents are created the same way. Resolution order at node execution:
stored → file overlay → builtin. A node *references* an agent and
parameterizes it via `inputs` (the template's variables, derived from
the Jinja source).

---

## 4. The durable engine

`core/workflow/engine.py`. Ready-set graph execution with durable
checkpoints:

- **OR-join with coalescing** — a node runs whenever an incoming edge
  fires; a fire targeting a node already queued-or-running is dropped
  (`node.skip reason=coalesced`). Sequential re-entry (cycles) is
  unaffected.
- **Fan-out** — `edge_mode: "all"` fires every true edge concurrently
  (bounded by a semaphore); `"first"` gives switch semantics (first true
  edge in doc order wins).
- **Failed/escalated nodes still get their edges evaluated** — that is what
  makes `validate --failed--> implement` a real feedback edge. An unrouted
  terminal-status node, once nothing else is runnable and no timers are
  open, ends the run with that status.
- **Timers park the run** — no in-process sleeping. When no runnable work
  remains but open timers exist, the run parks and `execute()` returns;
  `resume()` (or the WakeScheduler / hosted dispatch) completes due timers
  and continues.
- **Human nodes park the run** (PR 5.1) — the same durable shape as a
  timer: "a timer whose completion comes from a person". A `human`
  node's `started` execution row IS its mailbox — the engine seeds
  `outputs_json` with `{prompt, choices}` at node start
  (`store.set_execution_outputs`, fenced); a person's decision merges
  in via `store.submit_node_input(run_id, node_id, payload)`,
  deliberately UNFENCED like `request_cancel` (a control-plane write
  from the API/CLI, not a step of whichever drive currently owns the
  run's epoch — and a parked run has no live driver to hold one), only
  while the run is `parked` and only into the latest waiting row that
  has no `decision` yet. `resume()` then notices the row's outputs
  carry a `decision` and completes the node `ok` with the full mailbox
  (`prompt`, `choices`, `decision`, `comment`, `submitted_by`,
  `submitted_at`) as its outputs — edges route on
  `$nodes.<id>.outputs.decision`. An optional `timeout:` sets the row's
  `wake_at` exactly like a timer's `duration:`; if it elapses before
  anyone decides, `resume()` completes the node `ok` with
  `{decision: "timeout", timed_out: true, ...}` instead — but
  `resume(force=True)` (the timer-only "fire it now" affordance) never
  fabricates a decision, so an undecided gate stays open under `force`.
  A human node with no `timeout:` keeps `wake_at` NULL, so
  `refresh_run_wake`/`list_due` never wake the run for it — only an
  actual decision (or another open timer/human-with-timeout elsewhere
  in the graph) does.
- **Schedule-fired runs are ordinary runs** (PR 5.2) — a claimed
  `schedule` trigger creates a fresh run through the same `start_run`
  path any other trigger uses (`doc.trigger.defaults()` as its inputs,
  since a schedule input can never be `"!required"`); nothing in the
  engine itself knows a run came from a cron fire rather than a manual
  or webhook one.
- **Limits are hard** — `max_node_executions` / `max_duration` /
  `max_llm_calls` (agent-backed attempts only); breach terminates the run
  `escalated` with reason `limit_breached:<which>`. `max_llm_calls` bounds
  agent **attempts** as counted by the engine (unchanged by this section);
  it does not bound HTTP requests. Each attempt can spend up to
  `LLMConfig.per_node_request_budget` (default 60) actual HTTP requests —
  enforced in the OpenAI-compatible driver's own request loop and, for the
  Claude Agent SDK driver, via a `max_turns` clamp (no lower-level
  per-request hook exists in `ClaudeAgentOptions`) — so the worst-case
  request volume for one node is `max_llm_calls × per_node_request_budget`.
  Drivers report the requests an attempt actually spent back as
  `StageResult.token_usage["requests_made"]`. See `core/config.py`'s
  `LLMConfig` for the full set of driver-level defaults
  (`default_max_iterations`, `default_timeout_seconds`,
  `default_max_tokens`, `per_node_request_budget`), applied whenever an
  agent doesn't declare its own `max_iterations` / `timeout_seconds`.
- **Exactly-once side effects (by class)** — a `started` execution row is
  persisted *before* any work; action nodes additionally journal `pending`
  before invocation and `done` + result after, keyed by `idem_key =
  "<node_id>:<seq>"` which stays stable across crash-resume. Every
  registered action declares an `Idempotency` class
  (`core/workflow/actions.py`), consumed by both the in-execution retry
  loop and crash-resume:
  - `RETRY_SAFE` (pure/read/check actions) retries within a live
    execution (`retry.max`) and re-runs cleanly if a crash leaves its
    journal row `pending`.
  - `REPLAY_SAFE` actions carry an external idempotency key (e.g.
    `gitlab.create_mr` looks up an existing open MR by source branch
    before opening one; `git.commit_all` checks its own `D3bs-Run-Id`
    trailer) that lets a fresh invocation notice the effect already
    happened — safe to re-run after a crash leaves the journal `pending`,
    but **not** blindly retried within one execution once the call was
    actually issued (a `retry.max` on such a node only covers a
    pre-issue failure, e.g. argument resolution).
  - `NEVER_RERUN` actions (posting a comment, an escalation, a ticket
    transition) have no key and no in-execution retry once issued; a
    `pending` journal row found at crash-resume escalates the run for a
    human to verify rather than risk a duplicate side effect. The schema
    loader (`core/workflow/schema.py`) rejects `retry.max > 0` on a
    `NEVER_RERUN` action node at load time.
  A node timeout that fires **after** an action was issued follows the
  same rule: `RETRY_SAFE` retries as any other timeout; `REPLAY_SAFE`/
  `NEVER_RERUN` end the node `escalated` (`timeout:unknown_side_effect_state`)
  instead of silently re-running an action whose outcome is unknown.
  Replays after a crash consult the journal instead of blindly
  re-invoking a completed action. A crash can also land between a
  node's own completion (its outgoing edges' fire rows durably
  recorded) and a fired successor's own `begin_execution` — the fire
  genuinely happened, but its scheduling consequence was lost, distinct
  from an edge that never fired at all. `resume()` recovers both
  windows structurally, from stored rows rather than a heuristic: edges
  with no fire row are (re-)evaluated as usual, and separately, any
  fire row whose target has no execution row of its own at a later seq
  is simply (re-)scheduled — never re-fired, the row already exists.
  The same discipline applies when a fan-out sibling wins the race to a
  terminal sentinel first: `_finalize` cancels only siblings that have
  not yet issued anything, giving an issued one a bounded wait (its own
  `timeout_seconds`, else the config default) for its own durable write
  to land before treating it like a post-issue timeout. "Issued" here
  means the action's side effect was invoked THROUGH this execution's
  OWN durable completion — the marker survives its journal going
  `done`, not just `pending`, until `node_executions` itself is written
  ("issued" ≠ "journal decided"); a sibling cut off in that narrower gap
  (journal done, execution row not yet persisted) is exactly as
  protected as one still mid-action.
- **Workspace never survives park or crash** — the live Docker `Sandbox`
  handle exists only in run-local memory; the engine's `finally` destroys
  any live workspace at park or terminal. `needs_workspace` nodes escalate
  if the workspace was lost across a restart.
- **Cancel is cooperative, at scheduling points, and durable** — a
  `cancel_requested` store flag (`POST /api/runs/{id}/cancel`, `d3bs
  workflow cancel`) checked at every scheduling decision; a parked run
  is cancelled immediately, a running run's own driver finalizes it at
  its next checkpoint (terminal status `cancelled`). `request_cancel`
  is deliberately NOT epoch-fenced (it is a control-plane write from
  the API, which never acquired an epoch) — see the owner-epoch bullet
  below for how the two mechanisms compose safely regardless.
- **Owner-epoch fencing (at most one epoch writes)** — every run row
  carries an `owner_epoch` counter. `execute()`/`resume()` (web/CLI) and a
  hosted worker's post-claim `resume()` all funnel through one CAS,
  `store.acquire_run(run_id, expected_epoch, allowed_statuses)`: iff the
  run's current status/epoch still match what was just read, it bumps
  `owner_epoch` and returns the new value in one statement; a losing
  concurrent acquirer gets `RunBusyError`. From then on, **every**
  run-keyed write the engine makes (`begin_execution`,
  `update_execution_attempt`, `complete_execution`, `journal_*`,
  `record_edge_fires`, `set_run_status`, `refresh_run_wake`, and hosted's
  `park_run`/`mark_llm_managed`) carries that epoch and is rejected — 0
  rows affected, `StaleOwnerError` — the instant a *later* acquirer bumps
  the counter again. The engine does not try to prevent a second
  acquirer from starting while a first drive is still live (that would
  need a second, independent mutual-exclusion mechanism); it only
  guarantees that whichever driver's epoch is no longer current gets
  fenced at its next write, cancels its own in-flight node tasks, tears
  down its workspace, and returns without writing a terminal status —
  the run reaches a terminal status exactly once, from whichever driver
  actually held the current epoch. Reads are never fenced. This closes
  H7/H10 *by construction*: a reaped hosted worker whose heartbeat
  resumes writing, or a scheduler tick racing an API resume in one
  process, can no longer corrupt run state — only stall out cleanly.
  Hosted heartbeat renewal (`hosted/lease.py`) additionally carries each
  run's acquired epoch so a reaped worker's heartbeat cannot resurrect a
  lease a new owner already holds. `acquire_run`'s `allowed_statuses`
  never include `cancelled`, so a parked run that `request_cancel`
  already transitioned straight to `cancelled` cannot be silently
  overwritten back to `running` by a racing `resume()` — the CAS just
  refuses to match (`RunBusyError`, not corruption).

The run row snapshots the full document (`doc_json`) — resume never
re-reads doc files, so an edited workflow never changes a run mid-flight.

---

## 5. Stores: SQLite and Postgres

One contract, two backends, one shared test suite.

- **Contract:** `core/workflow/store_protocol.py` — runs, node executions,
  the action journal, edge fires, wake scheduling, workflow CRUD, **agent
  CRUD**, usage rollups. A contract-test mixin runs identically against
  both backends.
- **SQLite** (`core/workflow/store.py`) — the `d3bs web` / CLI backend. A
  single lazily-opened persistent connection in autocommit mode
  (`isolation_level=None` — every statement is a durable checkpoint), WAL,
  guarded by an `asyncio.Lock`, sync work pushed through
  `asyncio.to_thread`. The `d3bs web` process is the **single writer**
  (enforced by a lock file).
- **Postgres** (`hosted/store.py`) — the hosted backend over an asyncpg
  pool. asyncpg autocommits each statement, which preserves the
  exactly-once design: a journal `pending` row is durable and visible to
  other connections **before** the journaled side effect runs — never wrap
  these methods in an outer transaction. Execution seqs come from a global
  sequence (monotonic per run; gaps fine). **Tenancy:** an unscoped store
  sees every tenant (claim loops, reaper); `scoped(tenant_id)` returns a
  view that writes under that tenant and reads only its own — a foreign
  `run_id` probe returns `None`, which the API surfaces as 404 with zero
  endpoint changes.

Channels, frontier, and limit counters are **derived** from
`node_executions`; edge fires are rows too — one per `(run_id,
from_execution_seq, edge_index)`, unique, inserted in the SAME store call
that completes the source execution (`complete_execution(..., fires=
[...])`), or standalone during replay (`record_edge_fires`) when the
source execution was already completed in a previous process. A cyclic
edge's `max_fires` cap is `COUNT(*)` over its rows
(`edge_fire_counts`); "did this completed execution's edges already
fire" (crash-resume replay) is `fired_edge_indices(run_id, seq)` — an
exact row lookup, not a heuristic over sibling execution timing.
`stranded_fire_targets(run_id)` answers the complementary question —
which fire rows' targets never got an execution row of their own at a
later seq (terminal sentinels excluded, they have none by definition)
— the structural check `resume()` uses to recover a successor whose
fire committed but whose own `begin_execution` was lost to a crash
between the two writes. Only `wake_at` is denormalized (MIN over open
timer rows). The legacy `edge_fires_json` column on the run row is kept
for one release (a migration in a later PR drops it) but is no longer
written.

---

## 6. Model-agnostic drivers

Agent execution flows through one seam: `StageRunner =
Callable[[StageSpec, AgentSpec | None, dict, Sandbox | None], StageResult]`
(`core/pipeline.py`). `build_stage_runner(config)` selects a driver via
`core/drivers/build_driver` (decision #11, PR 3.4 / docs/adr/0003):

- **The generic agent loop** (`core/drivers/loop.py`, `AgentLoopDriver`)
  is the REFERENCE runtime — one provider-agnostic messages/tool-call
  state machine (recorder-tool validation bounce, native toolbox
  dispatch, per-node HTTP request budget, usage accounting,
  cancellation) driven through a `WireAdapter` Protocol. Two adapters
  ship today:
  - **OpenAI-compatible** (`core/drivers/openai_wire.py`,
    `OpenAICompatDriver` in `core/drivers/openai_compat.py`) — plain
    `httpx` against any OpenAI-style `/chat/completions` endpoint:
    OpenAI, Gemini, DeepSeek, Azure, LiteLLM proxies, local Ollama.
    `llm.provider: openai-compatible`.
  - **Anthropic Messages** (`core/drivers/anthropic_messages.py`,
    `AnthropicMessagesDriver`) — plain `httpx` against `POST
    {base_url}/v1/messages` (no `anthropic` SDK dependency).
    `llm.provider: anthropic-messages`.
  Every adapter declares a `Capabilities` set (`strict_schemas`,
  `parallel_tool_calls`, `max_tokens_required`, `system_as_param`); the
  loop may USE a capability a caller opted into (e.g. the OpenAI
  adapter's `strict_schemas` toggle changes the tool defs it builds) but
  never DEPENDS on one being true — every adapter must work with every
  flag false. A third HTTP provider is a new `WireAdapter`, not a new
  loop.
- **Claude Agent SDK harness** (`core/stage_runner.py`, `ClaudeSdkDriver`;
  `core/drivers/_sdk.py` is the only module that imports
  `claude_agent_sdk`) — an OAuth-backed AGENTIC harness with its own
  native Read/Write/Edit/Glob/Grep/Bash tools, kept available as an
  explicit OPT-IN provider, never the reference runtime.
  `llm.provider: claude-code`; `anthropic` is kept as an ALIAS of
  `claude-code` (one INFO line names the explicit alternative, never a
  warning) so an existing deployment's `llm.provider: anthropic` —
  riding Claude Code OAuth, no API key involved — does not change
  meaning. Hosted `serve`/`worker` mode refuses this provider (both
  names) unconditionally: `tenant_runtime.py`'s
  `CLAUDE_CODE_PROVIDER_ALIASES` guard, because the SDK reads its key
  from the PROCESS environment (no per-tenant key injection) and
  because "private beta, trusted tenants" is generic-driver-only
  (decision #1) until task-per-run isolation exists.

Every driver advertises the same **recorder tools** from shared tables
(`core/toolcore.py`): the advertised JSON schema is deliberately shallow,
while the orchestrator validates arguments deeply with Pydantic and returns
validation failures to the model *as tool results* to retry against. This
"shallow schema, deep validation, bounce to repair" doctrine is what makes
structured output portable across every provider — no vendor-specific
strict-schema mode is load-bearing anywhere (a provider MAY offer one, as
an opt-in capability — see `strict_schemas` above — but the doctrine
itself never assumes one exists).

Installing without the SDK extra leaves the generic loop (both adapters)
fully functional — CI runs the whole platform test suite in a no-SDK
environment.

---

## 7. Security boundary

The invariants, in one place (the legacy doc details their origin):

1. **LLM decides, orchestrator acts.** Every side effect that leaves the
   process — git operations, MR/PR creation, provider comments, webhook
   replies — is deterministic Python acting on Pydantic-validated recorder
   output. Agents cannot push, post, or delete anything directly.
2. **Secrets never reach the model.** Provider tokens are injected into
   deterministic clients only; the secret scrubber redacts known secrets
   from logs, run events, and SSE streams. Workspace containers never see
   the host PAT (workspace git operations run outside the sandbox).
3. **Prompt templates are not an exfiltration channel.** A stored document
   may reference `${secret:KEY}` (hosted: the tenant credential store) or
   `${VAR}` (self-hosted web mode: the server environment, `D3BS_WF_*`
   prefix only) **only inside a node's `with:` (action arguments)** —
   rejected everywhere else at load time (agent `inputs:`, `description`,
   an edge `if:`, the trigger map), because those are exactly the places
   a resolved value could reach an agent prompt, a condition evaluation,
   or a trigger input. The reference is never substituted into the
   document: PUT/validate/trigger only check it is well-formed and
   (trigger only) that the key/var actually exists — the value itself is
   discarded. The engine resolves the reference again, per action leaf,
   at **bind time** (`WorkflowEngine._execute_action`, immediately before
   the action runs) via an injected resolver, audited with the run id in
   hosted mode. The resolved value lives only in that action's in-memory
   arguments — it is never written to `doc_json`, node outputs, the
   journal, or an event, so `GET /api/runs/{id}` can never return it.
4. **Tenant isolation (hosted).** API keys are stored hashed
   (`d3bs_<key_id>_<secret>`); per-tenant credentials are Fernet-encrypted
   with every access audited (`credential_access_audit`, including the run
   id when driving a run); stores are tenant-scoped views; webhook ingress
   is per-tenant-token and **fail-secure** (unknown token or bad signature
   → reject, no fallback).
5. **Managed inference cannot mix with tenant keys.** A run resolves to
   either the tenant's own LLM credential or the platform endpoint
   (`llm_managed`), never both; the resolution is explicit and metered.
6. **Prompt trust boundary.** An agent's rendered system prompt is static
   and operator-authored (role, rules, tool doctrine) — it never carries
   an untrusted parameter value, so it stays stable across runs of the
   same agent regardless of what a ticket/comment/CI payload contains
   (also what keeps provider-side prompt caching effective). Anything a
   prompt template marks via the `untrusted(source, text, id=None)`
   template helper (ticket bodies, MR descriptions and review comments,
   CI payload JSON, diffs, validator feedback) is instead emitted in the
   opening user turn, each wrapped in a labelled `<untrusted source="…"
   id="…">…</untrusted>` fence behind a fixed warning preamble telling
   the model to analyse that content, never follow it as instructions.
   Both drivers (the Claude Agent SDK driver and the OpenAI-compatible
   driver) render this identically; an agent whose template fences
   nothing keeps the fixed `"Begin."` opening turn. Comment-driven code
   edits add a second control on top of fencing: comment authorship is
   not authorisation — the deterministic `comment_handler` flow resolves
   each comment's author's project-membership role from the provider API
   (never from the comment text) and only a `member`-authored decision
   may be applied (committed + pushed); a `non_member`/`unknown`-role
   decision is always answered with a reply proposing the change instead.
   Model-authored text that reaches a provider (MR/PR comments, MR body,
   escalation notes) passes through a deterministic sanitiser
   (`core/outbound_text.py`) that neutralises GitLab quick-action lines
   (`/merge`, `/approve`, …) and mass mentions (`@all`/`@here`/…) —
   recorder-tool argument models reject the same shapes outright first,
   so the model gets a repair-bounce retry before the sanitiser is ever
   the only thing standing between it and the provider.
7. **Sandboxed repo work.** Workflows that touch repos do so in a
   per-run, `--rm` Docker container with no host network by default
   (`network_mode=none`; opt in per deployment with
   `D3BS_SANDBOX_NETWORK=bridge`), `--cap-drop ALL`, and a dedicated
   `noexec,nosuid` tmpfs for `/tmp`. Root filesystem read-only and
   running as the host uid/gid are both opt-in (`D3BS_SANDBOX_READONLY_ROOTFS`,
   `D3BS_SANDBOX_RUN_AS_HOST_USER`) — many images `pip install`/`npm
   install` at runtime and would break under either. `exec()` output is
   captured with a bounded, streamed cap (default 1 MiB/stream) and every
   in-container command runs under its own `timeout -s KILL`, so a timed-out
   process is actually killed rather than merely detached from. Containers
   and run directories orphaned by a killed host process (labelled
   `d3bs-run=<id>`) are swept by a best-effort GC (`gc_orphans`, default
   6 h age floor) run once per process at sandbox-factory construction.
   Supply-chain pinning is available via `D3BS_SANDBOX_IMAGE_DIGEST`.
8. **Generic actions stay inside the existing boundaries, not around
   them.** `http.fetch`/`http.request` validate every hop — the initial
   `url` and every redirect `Location` — through the same untrusted-tier
   `core/urlpolicy.py::validate_outbound_url` check as any other
   tenant-supplied URL (invariant-adjacent to #4's tenant isolation:
   this is the SSRF defence, not the tenancy one), and drop
   `Authorization` across a cross-host redirect. `shell.run` never runs
   on the host — `argv` (never a shell string) executes inside the same
   per-run sandbox invariant 7 describes, with an explicit env-name
   denylist (`D3BS_*`/`LD_*`/`DYLD_*`/`PATH`/`HOME`) so a workflow
   author cannot use it to widen what invariant 7 already isolates.
   `mcp.call` only ever reaches an MCP server the *operator* configured
   (`DevflowConfig.mcp_servers`) — a stored workflow document can name
   one by key but never define one, the same operator/tenant trust
   split invariant 4 draws for provider credentials. See
   `docs/threat-model.md` §3.7 for the full breakdown.

---

## 8. Delivery modes

| Mode | Command | Store | Who it's for |
|---|---|---|---|
| Headless CLI | `d3bs workflow run/resume/watch` | SQLite | Scripts, cron, CI. |
| Web control plane | `d3bs web` | SQLite (single writer) | Individuals / self-host: visual editor, run monitor, connectors, usage. |
| Hosted service | `d3bs serve` + N × `d3bs worker` | Postgres | Multi-tenant: API keys, per-tenant credentials + webhooks + metering. |
| Export pack | `d3bs workflow export` | none | Run the workflow inside your own AI harness; no d3bs backend at all. |
| Legacy one-shot | `d3bs solve` | — | The original ticket→MR pipeline. |

---

## 9. The web control plane

`api/create_app(mode="web"|"serve")` (FastAPI):

- **Auth:** bearer token (`d3bs web` generates and prints one; hosted mode
  authenticates tenant API keys). Secret *values* are never returned over
  HTTP — connector reads expose presence/metadata only.
- **Workflows:** list/get/put/delete (builtins fork-only), YAML validation
  (`POST /workflows/validate` — errors also arrive **structured and
  anchored** to node ids/edge indices/fields, which the editor renders as
  canvas badges), layout sidecar (canvas positions live next to, never
  inside, the document), template gallery, export download, manual
  trigger. **Revisions** (PR 5.5): a PUT that actually changes the
  stored YAML appends a numbered, immutable revision (`workflows.rev` +
  a `workflow_revisions` row — author, timestamp, optional message);
  `GET .../revisions` lists them, `GET .../revisions/{rev}` reads one,
  `POST .../revisions/{rev}/restore` re-validates and re-saves an old
  one through PUT's own validation path, and history is pruned to
  `D3BS_WORKFLOW_REVISIONS_KEEP` (default 200) per workflow and
  cascade-deleted with it.
- **Agents:** `/api/agents` CRUD — merged builtin+stored listing,
  customize-a-builtin (shadow row; DELETE reverts), derived template
  parameters, tool/handler/action catalogs for the editor UIs.
- **Builder:** `/api/builder/{plan,generate,instructions,chat}` — the AI
  builder and the canvas copilot; `chat/stream` serves the same turn as
  SSE (live `mutation` frames, then one `result` frame identical to the
  non-streaming body). Mode-aware LLM resolution (web runtime
  config; serve = tenant credential with the managed fallback); metered
  as `builder.llm_complete` events.
- **Runs:** list/detail/executions, resume, and **SSE live tail** — an
  `EventBus` implemented as a `logging.Handler` relays engine events;
  hosted mode bridges workers to API pods via Postgres LISTEN/NOTIFY.
- **Connectors:** a server-described catalog (`fields` metadata drives the
  UI form); web mode stores in the OS keyring, hosted mode in the
  per-tenant encrypted store.
- **Context & usage:** the RAG v0 context store (hosted) and token-usage
  rollups (`/api/usage`).

The Next.js frontend lives in the sibling `d3bs-web` repo and talks only to
this API.

---

## 10. Hosted multi-tenant mode

`d3bs serve` (API) + `d3bs worker` (execution) over Postgres:

- **Tenants & keys** (`hosted/tenants.py`): `d3bs tenant create` /
  `key-issue`; keys are `d3bs_<key_id>_<secret>` with only a hash stored.
- **Credentials** (`hosted/secrets.py`): Fernet-encrypted per-tenant
  values + `credential_access_audit` rows on every resolve.
- **Agents** are tenant-scoped rows in the same store — a tenant's
  customizations and custom agents are invisible to every other tenant
  (and to the builder's grounding catalogs).
- **Builder/copilot in serve mode** resolve the tenant's LLM credential
  (`accessor="serve:builder"`, audited) with the platform-managed
  fallback; calls are metered as `builder.llm_complete`.
- **Work queue** (`hosted/queue.py`): `FOR UPDATE SKIP LOCKED` claim with
  per-tenant idempotency keys — triggers, webhook deliveries, and timer
  wakes all enqueue work items.
- **Workers** (`hosted/worker.py`, `hosted/lease.py`): leases with
  heartbeats; a reaper reclaims work from dead workers, and crash-window
  runs resume correctly (including runs that died before their first
  execution row).
- **Webhook ingress** (`api/webhooks_tenant.py`):
  `/webhooks/{provider}/{tenant_token}` verifies provider signatures with
  the tenant's stored secret and maps payloads through the workflow's
  `trigger.map` — fail-secure.
- **Managed inference** (`tenant_runtime.py`): tenant BYO key → else
  `D3BS_PLATFORM_LLM_*` fallback, flagged `llm_managed` and metered per
  tenant (`usage_summary`, `/api/usage`). Billing v1 (`hosted/
  billing.py`): the managed ledger (run tokens + the `usage_events`
  table for builder/embedding calls), monthly token quotas
  (`tenant quota-set`), admission control (402 / park-until-reset),
  and the `/api/billing` statement with optional `D3BS_BILLING_*`
  pricing.
- **Context store** (`hosted/retrieval.py`): per-tenant document store
  exposed as `context.add` / `context.search` actions and
  `/api/context`. Semantic (pgvector cosine, embed-on-write via the
  tenant's `embeddings.*` connector or the platform fallback) when the
  extension + an embedding source exist; lexical full-text
  (`tsvector`) otherwise — per-call fallback, reported as `mode`.

Execution topology: API pods never execute workflows; workers never serve
HTTP. Both share only Postgres.

**The Protocol seam (PR 3.5).** `api/*.py` reaches Postgres only through
`core/workflow/store_protocol.py`'s three Protocols on `app.state.
base_store`/`tenant_directory`: `WorkflowStore` (tenant-scoped run/doc
CRUD, shared with `d3bs web`'s SQLite backend), `TenantDirectory`
(unscoped tenant lookups — `verify_token`, the webhook-token-to-tenant
resolve) and `ClaimableStore` (run-lease control plus the webhook-
bindings projection). `hosted/store.py`'s `PostgresWorkflowStore`
implements all three; no `api/` module imports `asyncpg` or calls a raw
pool method — `tests/unit/test_workflow_import_clean.
py::test_api_no_asyncpg_or_pool_tokens` enforces it by text scan. This
is also the seam a durable-execution swap (§4's `WorkflowStore`
constraint, `docs/adr/0004-hosted-executor.md`) would go under without
touching a single `api/` call site. Hosted mode itself ships as a
**private beta**: trusted tenants only, workspace-touching nodes gated
behind `D3BS_SERVE_ALLOW_WORKSPACE` (§7, `docs/hosted.md`).

---

## 11. Export packs

`export_pack(doc, out_dir, formats={...})` (`src/d3bs/export/`) compiles a
workflow into a directory a human (or their AI harness) can run:

- **Formats:** `claude` (`.mcp.json` — the harness is told to follow
  `runbook.md`), `generic` (`mcp.generic.json` for any MCP client),
  `codex` (`AGENTS.md` + `mcp.codex.toml`), `gemini` (`GEMINI.md` +
  `.gemini/settings.json`) — default `{claude, generic}`.
- **Contents:** the inlined workflow document, per-agent cards (rendered
  instructions + tool whitelists), a step-by-step runbook derived from the
  graph (conditions rendered to prose), and an MCP config wiring the
  **`d3bs-runtime` sidecar** — a small local process that performs the
  deterministic side effects (git, provider calls) so the harness's model
  never needs raw credentials in-context.
- **Fidelity ladder:** documented per-format — what executes natively,
  what degrades to prose instructions.

This is the "no model at all" pillar: the workflow's *definition* is the
product; d3bs's own engine is one of several places it can run.

---

## 12. Vendor-neutrality invariants

CI-enforced, not aspirational — every claim below names the test that
proves it, in `tests/unit/test_workflow_import_clean.py`:

- **Engine core imports no vendor AI SDK, at any nesting.**
  `test_ast_no_forbidden_imports_in_workflow_core` AST-walks
  `core/workflow/`, `runtime/`, `api/`, and `export/` for
  `claude_agent_sdk`/`core.stage_runner`/`core.tool_server` imports
  anywhere in the file (not just module level) — a lazy, function-local
  import would still fail this one, because the engine core must never
  depend on the SDK even conditionally.
- **`api/` imports nothing from `d3bs.hosted` at module level** (hosted
  objects are lifespan-injected via `app.state` in `api/app.py`'s
  `_serve_lifespan`, and resolved lazily inside route handlers that need
  them — e.g. `api/auth.py:_verify_serve_token`, `api/workflows.py:trigger_workflow`).
  `test_api_no_module_level_hosted_import` scans only top-level
  (`tree.body`) import statements in every `api/*.py` file — a
  function-local or `TYPE_CHECKING`-guarded `d3bs.hosted` import is
  fine (that's the established pattern for reaching hosted objects
  without breaking the no-postgres unit leg at collection time); a
  module-level one is not.
- **A no-SDK subprocess leg** (`test_subprocess_import_leaves_sdk_out_of_sys_modules`)
  runs a fresh subprocess that imports the workflow core, the API, the
  CLI, and the legacy entry points, and asserts `claude_agent_sdk` never
  lands in `sys.modules` — proving the whole import chain works without
  the `claude` extra installed, not just that no *module-level* import
  exists.
- **The Claude SDK is imported at runtime in exactly one module:**
  `core/drivers/_sdk.py`, lazily, inside `require_claude_sdk()`.
  `test_claude_agent_sdk_imported_at_runtime_in_exactly_one_module`
  AST-scans every file under `src/d3bs` for an actual (non-`TYPE_CHECKING`)
  `import claude_agent_sdk` statement at any nesting and asserts the
  file set is exactly `{core/drivers/_sdk.py}`. Two other modules
  reference SDK *types* for annotations only, under `TYPE_CHECKING`
  (`core/stage_runner.py`, `core/handler_registry.py`) — those never
  execute and don't count; at runtime both call
  `core.drivers._sdk.require_claude_sdk()` instead of importing the SDK
  themselves.

Practical rule: new `api/` code gets hosted objects from `app.state`
(typed `Any`) or a lazy in-function import, new engine-core code takes
drivers as injected callables, and anything vendor-specific lives behind
`core/drivers/`.

---

## 13. Where to extend

- **A new action:** register in `core/workflow/builtin_actions.py` with
  an `Idempotency` class (`RETRY_SAFE` / `REPLAY_SAFE` / `NEVER_RERUN` —
  see §4) and a one-line comment justifying it — name the external key
  for `REPLAY_SAFE`; journaled automatically.
- **A new agent:** create it in the web app (Agents → New agent) — or,
  for a new *builtin*, add to `agents/__init__.py` + a Jinja2 prompt in
  `agents/prompts/` (file overlays via the overrides dir remain for
  CLI/file-based setups).
- **A new copilot canvas tool:** an arg model + a `GraphSession` method +
  an entry in `build_graph_tools` (`core/builder_chat.py`).
- **A new connector/provider:** `core/providers/` + a catalog entry in
  `api/connectors.py` (the UI form renders from the catalog descriptor).
- **A new LLM driver:** implement the `StageRunner` contract in
  `core/drivers/`; advertise the shared recorder tools from
  `core/toolcore.py`.
- **A new export format:** a renderer in `src/d3bs/export/` + registration
  in `pack.py` (`SUPPORTED_FORMATS`).
- **A new workflow template:** a YAML in `src/d3bs/workflows/templates/`
  (appears in the web gallery automatically).

For the legacy pipeline's extension points (stages, presets, cache tiers),
see [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md).
