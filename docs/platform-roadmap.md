# d3bs — graph workflow platform: architecture & roadmap

> **Status:** direction approved 2026-08-24. Supersedes
> [`archive/cloud-saas-roadmap.md`](archive/cloud-saas-roadmap.md) (June 2026,
> archived 2026-09-04) — that doc's premise ("we own the model, Bedrock under
> our account, no user AI keys") is **reversed** here; its multi-tenancy
> mechanics remain valid and are imported by Phase 5.
> **Audience:** maintainers.
> **Companion:** [`ARCHITECTURE.md`](../ARCHITECTURE.md) describes the current
> (v0.1) single-pipeline engine that this plan generalizes. See
> [`adr/0001-delivery-mode.md`](adr/0001-delivery-mode.md) for the
> 2026-09-04 decision that hosted (Phase 5, below) ships as a private
> beta, not a GA-equal delivery mode.

## Status (2026-09-04)

Every roadmap phase below (§11) shipped code — Phase 5, "Later", and "AI
authoring" already carry an inline ✅ in that table; Phases 0-4 predate
that convention but are equally shipped. This table is the "what
actually landed, and under what name" cross-reference against the
sections below — see
[`CHANGELOG.md`](../CHANGELOG.md) for the full feature list per PR.

| Roadmap section | Status | Landed as (PRs) |
| --- | --- | --- |
| §11 Phase 0 — restart housekeeping | shipped | this doc's own Phase 0 row names "PR #2" + "dependabot #3" directly |
| §11 Phase 1 — schema + engine core | shipped | durable graph engine, checkpoint/resume, timer/watch — see §3-§5 above and `ARCHITECTURE.md` |
| §11 Phase 2 — driver neutrality | shipped | generic driver + `ClaudeSdkDriver` adapter behind the `Driver` interface, no-vendor-SDK-in-core CI check |
| §11 Phase 3 — export v1 (neutral pack) | shipped | `d3bs-runtime` sidecar, runbook + agent cards + MCP config (Claude Code + generic driver verified live); Codex/Gemini registration bugs found and fixed, both verified live (d3bs #43, web #27) — see `docs/export.md`'s harness matrix |
| §11 Phase 4 — web v0 | shipped | dashboard, run monitor, workflow CRUD, React Flow visual editor — see `docs/web.md` |
| §11 Phase 5 — hosted multi-tenant | shipped, **private beta** (see [`adr/0001-delivery-mode.md`](adr/0001-delivery-mode.md)) | Postgres backend, per-tenant creds/webhooks, human/approval nodes, cron triggers, named tokens, workflow revisions (d3bs #78-#85, web #35) |
| §11 "Later" — options, not pillars | partial | managed-inference billing v1 shipped (d3bs #42); RAG v1, pgvector with lexical fallback, shipped (d3bs #41); more Layer-2 export renderers (Codex, Gemini) shipped (d3bs #43, web #27) |
| §11 "AI authoring" — post-roadmap pillar | shipped | builder v1 (describe → plan → generate → repair) + canvas copilot + AI-drafted agent instructions (roughly d3bs #27-#40, web #13-#20 — see `CHANGELOG.md`'s Added section for the full list) |
| Security & durability remediation (not on this roadmap; see `tasks/todo.md`) | shipped | Phase 0-2 review remediation, d3bs #45-#70, web #31/#33 — host-RCE closure, secrets/trust boundaries, owner-epoch fencing, durable cancel |
| Operational fundamentals (ditto) | shipped | Phase 4 review remediation, d3bs #71-#77, web #34 — supply chain, release workflow, observability, quality ratchet |
| New capability (ditto) | shipped | Phase 5 review remediation, d3bs #78-#85, web #35 — human nodes, cron, generic actions, revisions, tokens, sidecar graph-awareness |
| Legacy pipeline (§10, `core/followup/` row) | **being frozen now, deleted at v0.3** (Phase 3 decision 2) | `core/followup/` deletion + `d3bs legacy` CLI group — PR 3.1, not yet merged as of this doc's last edit |
| Condition language (§3, "same sandboxed-Jinja expression discipline") | **being replaced** (Phase 3 decision 4) | in-house restricted AST, Jinja accepted one release behind a deprecation warning — PR 3.3, not yet merged; ADR [`0002`](adr/0002-condition-language.md) |
| Executor / driver convergence (§5) | **ADR only, no code change** (Phase 3 decisions 3 & 5) | in-house interpreter and generic-loop reference runtime both kept as-is; ADRs [`0003`](adr/0003-driver-convergence.md) / [`0004`](adr/0004-hosted-executor.md) name the trigger for a future switch — PR 3.4 / PR 3.5, not yet merged |

"Dropped" does not appear above because nothing on this roadmap has been
dropped — Phase 3's decisions (see the ADR log) freeze or replace pieces
of the *legacy* pre-platform pipeline, not the platform roadmap itself.

---

## 1. What d3bs is becoming

A **graph-based workflow platform for development workflows** — think
LangGraph, but domain-native and product-shaped. Users compose stateful,
cyclical, single- or multi-agent workflows out of dev primitives (tickets,
repos, MRs, CI, review comments), run them, and manage them from a web app
whose main view is a **visual graph editor**, backed by a **dashboard of
configured agents/workflows** (running, paused, archived) and their runs.

Three examples that bound the space:

1. **Ticket → MR** — read a Jira/ClickUp ticket, implement the fix in a
   sandbox, open an MR. This is today's entire product; it becomes the
   **flagship template**, not the product.
2. **CI babysitter** — watch an MR's pipeline until merged / until a deadline /
   indefinitely; wake an LLM only when something needs judgment. Long-running,
   cyclic, mostly deterministic. (The `core/followup/` subsystem is this,
   hard-wired.)
3. **Composed flows** — users chain agents: triage → implement → babysit →
   escalate. Composition is the product.

What d3bs is **no longer**: a local CLI with one hardcoded pipeline, and a
we-own-the-model SaaS. The CLI survives as a dev/self-host interface; managed
inference survives only as a possible later convenience (§12).

---

## 2. Design principles

1. **Vendor neutrality (load-bearing, user-mandated).** A market-defining risk
   is hard attachment to any single AI product. Enforced concretely:
   - The engine core has **zero vendor-SDK imports** (no `claude_agent_sdk`,
     no `openai`, …). Model access goes through the `Driver` interface (§5);
     vendor SDKs live only inside driver adapters. CI enforces this with an
     import check.
   - Export (§8) targets **neutral substrates first** — markdown + MCP + the
     `d3bs-runtime` sidecar. Harness-specific renderers (Claude Code plugin,
     Codex `AGENTS.md`, Gemini extensions) are thin, generated, optional, and
     never the only way to get a feature.
   - **MCP as the integration standard is consistent with neutrality**: it is
     an open protocol adopted across vendors' harnesses; betting on MCP is not
     betting on Anthropic.
   - No core feature may depend on a single vendor's model or harness.
     Vendor-specific niceties live in adapters/renderers only.
2. **LLM decides, orchestrator acts** (carried over from v0.1, unchanged).
   Agents return validated structured data; deterministic code performs every
   side effect. This invariant is also *what makes neutrality cheap*: the agent
   contract is prompt + tools + output schema — every serious model supports
   tool-calling + JSON. Nothing vendor-specific lives in the contract, only in
   drivers.
3. **The workflow document is the product surface.** One schema (§3) that the
   visual editor edits, the engine executes, and the exporter compiles.
   Schema-first: no engine feature without a document representation, no
   editor affordance without engine semantics.
4. **Deterministic where possible, LLM where necessary.** A CI check is an API
   call; the LLM wakes only when the pipeline is red. Cheaper, faster, and
   more predictable — and it's why watchers can run indefinitely.
5. **Budgets and caps everywhere** (carried over). Cycles, wall-clock, LLM
   calls, tokens, spend — every workflow declares limits; the engine enforces
   them. No unbounded loops, ever.

---

## 3. The workflow document (schema v0)

Node types:

| Type | Runs | Examples |
| --- | --- | --- |
| `trigger` | on event/schedule/manual | webhook (MR opened, ticket moved), cron, "Run" button |
| `agent` | an LLM via a Driver | ticket_reader, implementer, ci_failure_analyst |
| `action` | deterministic code / MCP tool call | create MR, post comment, read pipeline status |
| `condition` | expression over state | route on `$nodes.x.status` |
| `timer` / `watch` | the scheduler | sleep 5m; poll until predicate or deadline |
| `human` | pauses for a person | approval gate, escalation |

Edges carry optional conditions. **Cycles are allowed** and always governed by
`limits`. State is a set of typed channels; nodes read upstream outputs via
`$nodes.<id>.<field>` — the direct generalization of today's `$stages.*`
resolution in [`core/pipeline.py`](../src/d3bs/core/pipeline.py) (same
sandboxed-Jinja expression discipline as `skip_if`, hardened further per
[`core/workflow/conditions.py`](../src/d3bs/core/workflow/conditions.py):
immutable sandbox, intercepted arithmetic, a capped `range()`, and a
1024-char cap on `if:` itself).

Every numeric knob in `limits`/`retry`/`timeout_seconds`/`max_fires` has a
hard ceiling (`core/workflow/schema.py`: `max_duration` ≤ 90d, timer
`duration` ≤ 30d, `retry.max` ≤ 10, `backoff_seconds` ≤ 3600s,
`timeout_seconds` ≤ 86400s node / ≤ 3600s per agent attempt,
`max_node_executions` ≤ 10 000, `max_llm_calls` ≤ 1000, `max_fires` ≤
10 000) — generous enough for real workflows, tight enough that no value a
document (or the copilot) can express parks a worker for years or hot-loops
a retry. The copilot and the AI-builder compiler enforce/clamp to the same
numbers.

Sketch — the CI babysitter in one screen:

```yaml
workflow: ci-babysitter
version: 0
trigger: { type: gitlab.mr_opened }        # or manual
nodes:
  - { id: check,    type: action, action: gitlab.pipeline_status, with: { mr: $trigger.mr } }
  - { id: nap,      type: timer,  duration: 5m }
  - { id: diagnose, type: agent,  agent: ci_failure_analyst,
      inputs: { failed_jobs: $nodes.check.failed_jobs } }
  - { id: report,   type: action, action: gitlab.post_comment,
      with: { mr: $trigger.mr, body: $nodes.diagnose.summary } }
edges:
  - { from: check, to: done,     if: "$nodes.check.mr_state == 'merged'" }
  - { from: check, to: nap,      if: "$nodes.check.status != 'failed'" }
  - { from: nap,   to: check }                     # the cycle
  - { from: check, to: diagnose, if: "$nodes.check.status == 'failed'" }
  - { from: diagnose, to: report }
  - { from: report,   to: nap }
limits: { max_cycles: 500, max_duration: 14d, max_llm_calls: 20 }
```

Ticket→MR recast: the six stages become six nodes in a line, the sandbox
becomes a workflow-level `workspace` capability (§10), and the never-implemented
`RetryPolicy.feedback_to` finally exists — as an ordinary edge
`validator → implementer` with an iteration cap.

Agent definitions stay what they already are — declarative specs (prompt,
tools, model preference, Pydantic output schema), today in
[`agents/`](../src/d3bs/agents/__init__.py) + overlay YAMLs. That they are
*data, not code* is the entire reason export (§8) is possible.

---

## 4. The engine — grow our own, small and durable

**Decision: generalize the existing runner; do not embed LangGraph.**
Rationale: the workflow document's semantics must be exactly what the engine
runs *and* what the exporter compiles — owning them keeps that honest; the
domain needs (webhook wake-ups, long polls, sandbox-bearing nodes, MR/ticket
primitives) are first-class here and foreign there; and pipeline.py +
followup/scheduler are already a meaningful fraction of a small durable
runner. Steal LangGraph's patterns (checkpointed state channels, conditional
edges), not its dependency. Revisit only if Phase 1 velocity says otherwise.

What exists → what's new:

| Engine concern | Exists today | Phase 1 adds |
| --- | --- | --- |
| Node execution + data flow | `run_pipeline` with `$stages.*` resolution, `skip_if`, per-stage retry/timeout | arbitrary graph, conditional edges, cycles with caps, parallel branches |
| Durable long-running state | `FollowupStore` (SQLite, status + failure streaks) + `FollowupScheduler` poll loop | generalized run/checkpoint store: a run can sleep for days, survive restarts, wake on timer or webhook |
| Triggers | HMAC webhooks (Jira/GitLab) → `EventQueue` Protocol → worker pool | trigger nodes bound per-workflow; cron |
| Recovery | idempotency store, session resume | resume-from-checkpoint as the *normal* path (kill -9 mid-run must be survivable) |

The daemon ([`daemon.py`](../src/d3bs/daemon.py), queue, worker) remains the
execution host. SQLite stays until Phase 5 swaps it for Postgres.

---

## 5. Model-agnostic drivers

The `Driver` interface is extracted at the seam that already exists — the
injectable `sdk_query` in
[`core/stage_runner.py`](../src/d3bs/core/stage_runner.py):

```
Driver.run_agent(spec: AgentSpec, context: dict, tools: ToolSet) -> AgentOutcome
# AgentOutcome = validated outputs (per spec's Pydantic schema) | escalation | error
```

- **Generic driver (the default).** A plain tool-calling loop over
  chat-completions-style APIs — works with Anthropic, OpenAI, Gemini,
  DeepSeek, and any corporate gateway (LiteLLM proxy, OpenRouter, Bedrock
  endpoint) via `base_url`, which
  [`LLMConfig`](../src/d3bs/core/config.py) already models. Implementation
  candidate: **PydanticAI** (model-agnostic, Pydantic-native — mirrors the
  recorder-tool design almost 1:1), with raw LiteLLM as the fallback if the
  framework fights us. Decide with a 1-day spike at Phase 2 start.
- **`ClaudeSdkDriver` (adapter).** Today's `DefaultStageRunner` refactored
  behind the interface. It keeps the suite green through the transition and
  remains available for users who want that harness's extras — but
  `claude-agent-sdk` moves to an **optional dependency extra**, and the engine
  core never imports it.
- Recorder tools re-express per driver: the SDK driver keeps its in-process
  MCP server; the generic driver presents the same Pydantic schemas as native
  tool definitions. The schemas in [`core/tools/`](../src/d3bs/core/tools/__init__.py)
  are shared verbatim — they are also what `d3bs-runtime` ships (§8).
- Codex/Gemini/Claude **CLIs are export targets, not hosted drivers**. Hosted
  execution talks to model APIs; harnesses are where exported packs run.

Model variance is a real risk: a prompt tuned on one model regresses on
another. Mitigation is measurement, not hope — the Tier-1 soak harness
([`docs/soak-methodology.md`](soak-methodology.md), `tests/soak/`) becomes the
cross-driver eval: every template must pass it per supported driver.

---

## 6. Integrations — MCP-first, with a deterministic spine

- **Breadth via MCP.** Connecting "Jira / ClickUp / GitHub / GitLab / Slack /
  …" means configuring MCP servers per tenant/workflow. Agent nodes get scoped
  toolsets from them; **action nodes can call MCP tools programmatically** —
  MCP is JSON-RPC, no LLM required — so one connector model serves both node
  kinds.
- **What stays custom:** (a) **webhook triggers** — MCP has no eventing story;
  the existing HMAC handlers ([`core/webhooks/`](../src/d3bs/core/webhooks/))
  remain the trigger layer, extended per provider; (b) **hot-path deterministic
  actions** where we want exact control (MR creation, branch push, comment
  posting) — the existing [`JiraClient`/`GitLabClient`](../src/d3bs/core/providers/)
  back the built-in `action` library. New breadth providers start as MCP-only;
  a provider gets a hand-built client only when a trigger or hot path demands it.
- Credentials: per-workflow/tenant connector credentials (keyring locally,
  Secrets Manager hosted). In export mode credentials are resolved on the
  user's side and never touch d3bs — see §8.

---

## 7. Delivery modes — one runtime, three ways to run

| Mode | Who executes | AI credentials | Fidelity | Ships in |
| --- | --- | --- | --- | --- |
| **Self-hosted** | user's machine/infra (daemon or CLI) | their key or corporate gateway (`base_url`) | full | Phase 1 (it's what exists) |
| **Export pack** | the user's own AI harness + `d3bs-runtime` sidecar | none — their existing AI seat | high (§8 limits) | Phase 3 |
| **Hosted** | d3bs cloud, multi-tenant | BYO key (stored per tenant) | full | Phase 5 |

The convergence: the deterministic core — action implementations, schema
validation, state checkpointing — is packaged once as **`d3bs-runtime`**.
Hosted mode runs it per-tenant, self-hosted runs it as the daemon, export mode
runs it as a local MCP sidecar inside the user's harness. One codebase, three
delivery shapes.

---

## 8. Export — compile the workflow into the user's harness (vendor-neutral)

The enterprise case: the company holds the AI credentials; the user has an AI
seat (some agentic harness) but no API key. d3bs-web authors the workflow;
export produces something that runs **inside their harness**, with **zero
d3bs-side AI credentials and zero d3bs cloud dependency**.

**Layered design — the neutral core is the product; renderers are garnish:**

- **Layer 0 — the workflow document** (§3). Single source of truth.
- **Layer 1 — the neutral pack (the bet).** Generated from Layer 0:
  1. `runbook.md` — the workflow as precise operator instructions (control
     flow, state protocol, stop conditions);
  2. `agents/*.md` — one card per agent node: role prompt, allowed tools,
     output schema;
  3. an MCP configuration listing the workflow's connectors **plus
     `d3bs-runtime`** — a small installable (`uvx d3bs-runtime`) MCP server
     exposing: the deterministic action tools (built from the existing
     provider clients), `validate_output` (the existing Pydantic schemas), and
     `checkpoint` (a local run-state file protocol).
  This pack works in **any MCP-capable harness** — Claude Code, Codex CLI,
  Gemini CLI, Cursor, and whatever ships next. The runtime is what preserves
  the core invariant *inside someone else's harness*: their LLM decides, our
  runtime acts and validates.
- **Layer 2 — optional per-harness renderers.** Thin transforms of Layer 1
  into native formats (Claude Code plugin/subagents, Codex `AGENTS.md`,
  Gemini extension) for ergonomics. Always generated, never hand-maintained,
  never required, and no capability may exist only at this layer.

**Honest fidelity limits, stated up front:** in engine modes, control flow is
*enforced*; in export mode it is *instructed*, with the runtime mediating the
critical steps (side effects, validation, checkpoints). Indefinite watchers
export poorly — a chat harness is not a daemon — so watcher-heavy workflows
are steered to self-hosted/hosted. No central run history in export mode
(runtime keeps local logs). Exported packs are versioned; updating means
re-exporting.

---

## 9. Web control plane (`d3bs-web`)

Graduates from static marketing site to the product surface, in this order —
read-heavy first, editor last:

1. **Auth + backend** (app DB, API to the engine).
2. **Dashboard + run monitor** — workflows list (running / paused / archived),
   run detail with live per-node events. Cheap: the engine already emits
   structured stage events with correlation IDs; this is a rendering exercise.
3. **Workflow CRUD** — YAML/form editing of the document, agent library
   management, connector setup, export button. *(✅ shipped — including
   full agent management: stored agents shadow builtins with revert.)*
4. **Visual graph editor** (React Flow) — the headline view, built **only
   after Phase 1 freezes the semantics** it manipulates. An editor that
   precedes its semantics lies about what runs. *(✅ shipped — and since
   extended with typed per-node inspectors, budget/trigger editors,
   anchored validation, the AI builder, and the canvas copilot.)*

---

## 10. Disposition of the existing codebase

| Module | Today | Becomes |
| --- | --- | --- |
| [`core/pipeline.py`](../src/d3bs/core/pipeline.py) | sequential stage executor | engine seed — node execution, `$refs`, `skip_if` → edge conditions |
| [`orchestrator.py`](../src/d3bs/orchestrator.py) | hardcoded `solve_ticket` | unbundled: terminal actions → `action` library; the flow → ticket→MR template |
| [`core/stage_runner.py`](../src/d3bs/core/stage_runner.py) | the Claude-SDK runner | `ClaudeSdkDriver` adapter behind the `Driver` interface |
| [`core/tool_server.py`](../src/d3bs/core/tool_server.py) + [`core/tools/`](../src/d3bs/core/tools/__init__.py) | recorder tools | shared schema layer: per-driver tool defs + `d3bs-runtime` validation |
| [`core/followup/`](../src/d3bs/core/followup/__init__.py) | hard-wired MR watchers (PR #2) | `watch`/`timer` node types; its store/scheduler pattern → engine checkpointing |
| [`core/queue.py`](../src/d3bs/core/queue.py), [`core/worker.py`](../src/d3bs/core/worker.py), [`core/webhooks/`](../src/d3bs/core/webhooks/) | daemon | run executor + trigger layer, concept unchanged |
| [`core/providers/`](../src/d3bs/core/providers/__init__.py) | Jira/GitLab clients + ABCs | built-in action backends + webhook triggers; breadth via MCP |
| [`core/sandbox/`](../src/d3bs/core/sandbox/__init__.py) + [`core/hooks.py`](../src/d3bs/core/hooks.py) | per-run Docker, Bash rewrite | `workspace` capability attached only to workflows that edit code |
| [`core/cache/`](../src/d3bs/core/cache/) | 3-tier cache | unchanged; serves workspace-bearing workflows |
| [`cli.py`](../src/d3bs/cli.py) | the product | dev/self-host tool; later a thin API client |
| [`agents/`](../src/d3bs/agents/__init__.py) | 5 built-in agents | node library seeds + template content |
| session/idempotency stores | SQLite | generalized run/checkpoint store (Postgres in Phase 5) |
| `secret_scrubber`, `auth_verify` | hardening | unchanged; scrubber becomes engine middleware + a runtime feature |

The sandbox crux from the June doc **shrinks**: watchers/triage need no
sandbox; export mode inherits the user's harness environment; only *hosted
code-editing* workflows need cloud isolation — deferred to Phase 5 as one
capability, no longer the load-bearing center.

---

## 11. Phased roadmap

Each phase ships something verifiable and de-risks the next. Verification
criteria are the contract.

| Phase | Theme | Delivers | Exit criteria |
| --- | --- | --- | --- |
| **0** | Restart housekeeping | Merge PR #2 (contains the followup subsystem Phase 1 needs); dependabot #3; tag `v0.1.0` + fix `pyproject` version; `claude-agent-sdk` → 0.2.x; model defaults → current family; reconcile `ARCHITECTURE.md` §11/§12 staleness; commit this doc; drop dead `docker` Python dep | main green including weekly security workflow; one real `d3bs solve` passes on SDK 0.2.x |
| **1** | Schema + engine core | Workflow doc v0; graph execution (conditional edges, cycles+caps, parallel); durable checkpoint/resume; timer/watch wake-ups; **ticket→MR and CI-babysitter recast as workflow documents** on the existing `ClaudeSdkDriver` | Babysitter watches a real MR across a process kill/restart; ticket→MR template produces an MR equivalent to the old orchestrator's on the same ticket (diff them) |
| **2** | Driver neutrality | `Driver` interface; generic driver (PydanticAI-or-LiteLLM spike decides); `claude-agent-sdk` → optional extra; **CI check: engine core imports no vendor SDK** | Both templates pass on ≥1 non-Anthropic model; Tier-1 soak comparison across drivers recorded |
| **3** | Export v1 (neutral pack) | `d3bs-runtime` package (MCP server: actions, `validate_output`, `checkpoint`); exporter: workflow doc → runbook + agent cards + MCP config | Exported ticket→MR completes inside **two different vendors' harnesses** with no d3bs engine running — that pair is the neutrality proof |
| **4** | Web v0 | Auth + backend; dashboard/run monitor; workflow CRUD; **then** React Flow visual editor | Create, trigger, and watch a run entirely from the browser; edit a graph visually and see the engine honor it |
| **5** ✅ | Hosted multi-tenant | Postgres, SQS/Redis via the `EventQueue` Protocol, per-tenant Secrets Manager creds + webhook routing (imported from the June doc §7); hosted-sandbox decision (Fargate task-per-run) *made here, not before* | Two isolated tenants run concurrently, no cross-tenant leakage (June doc's Iter-2 criteria) |
| **Later** ✅ | Options, not pillars | Managed inference ("no key? rent ours") as a billing feature; RAG as per-tenant context-enrichment nodes; more Layer-2 renderers; template gallery | — |
| **AI authoring** ✅ | Post-roadmap pillar | Builder v1 (describe → plan gate → generate with validate/repair on ANY driver) + canvas copilot (conversational graph edits, per-turn revert) + AI-drafted agent instructions | Live: a valid workflow generated on a local 3B model in one round; copilot edit + explain turns verified in the browser |

Sequencing rationale: the engine must exist before anything user-facing is
honest (1); neutrality is the strategic bet, so prove it early and cheaply at
the driver level (2) and again at the export level (3) before the expensive
surfaces; export before hosted because it is cheaper, uniquely
differentiating, and sidesteps cloud sandboxing entirely; the visual editor
waits for frozen semantics (4); multi-tenant hosting last because its
mechanics are known-shape work (5).

Dogfooding from Phase 1: the CI babysitter's first real assignment is
**d3bs's own PRs** — a workflow that would have flagged the PR that sat
unmerged, green, for three months.

---

## 12. Risks / open questions

- **Engine durability correctness** (checkpoint/resume, cycles) is the
  hardest pure-engineering piece. Mitigate: keep semantics v0 small;
  kill-and-resume tests from day one; the followup store pattern is prior art.
- **Model variance across drivers** — templates tuned on one model may regress
  on another. Mitigate: soak-harness eval per (template × driver); templates
  may declare per-model prompt variants only as a last resort.
- **Export fidelity expectations** — instructed control flow will sometimes be
  ignored by a weak harness. Mitigate: runtime mediates all side effects;
  runbook includes self-check steps; document the ladder honestly (§8).
- **MCP a moving target** — spec evolution (auth, elicitation, eventing) may
  shift the connector layer. Low blast radius: it's an adapter boundary.
- **Competitive pressure** — LangGraph Platform, n8n, Dify cover adjacent
  ground. The defensible edges are dev-native primitives and the export
  story; neither is their roadmap's center.
- **One-maintainer bandwidth** — this is a platform's worth of surface.
  Phases are strictly sequential and each leaves a standalone-useful artifact
  (engine CLI → agnostic engine → export pack → web → hosted).
- **Deferred, flagged before GA:** data residency / SOC2 (hosted mode),
  billing/metering, RAG effectiveness evals.

- **LLM-authored graphs** (new with AI authoring): hallucinated
  agents/actions, malformed structures, runaway repair cost.
  Mitigations shipped: catalog-grounded prompts whose errors name
  valid alternatives; the plan gate before generation; the compiler's
  deterministic repairs + a hard 3-round repair cap; per-turn revert in
  the copilot; `${VAR}`/`${secret:}` rejection so generated documents
  can never carry credentials.
