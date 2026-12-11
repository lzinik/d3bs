# Changelog

All notable changes to d3bs are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the
project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.0] — 2026-12-11

This section groups everything landed since the `v0.1.0`
tag: the graph-workflow platform pivot (durable engine, hosted
multi-tenant mode, AI builder + copilot, semantic RAG, managed billing)
and the Phase 0-2 security/durability remediation from
the 2026-09-02 internal security review (not published). The platform
work is detailed feature-by-feature under Added/Fixed/Changed/Removed
below (unchanged from how it read under `[Unreleased]` before this cut);
the remediation work — not documented anywhere until now — is summarised
here by area, with PR numbers linking to the review's finding IDs.

### Deprecated

- **The legacy fixed ticket→MR pipeline is frozen and will be removed
  in v0.3** (2026-09-04 review, decision #2; Phase 3.1). Every command
  that drives it now lives under `d3bs legacy ...`: `d3bs legacy solve`,
  `d3bs legacy comments`, `d3bs legacy run`, `d3bs legacy agent run`,
  `d3bs legacy pipelines`, `d3bs legacy daemon start`/`status`. The
  pre-Phase-3 top-level names (`d3bs solve`, `d3bs comments`, `d3bs
  run`, `d3bs agent run`, `d3bs pipelines`, `d3bs daemon ...`) still
  work this release as hidden aliases, but every invocation — either
  spelling — prints a deprecation notice to stderr. `d3bs agents` is
  unaffected (agent *definitions* are shared with graph-workflow agent
  nodes, not legacy-only). `core/followup/` (the MR-babysitting
  background worker, already unused) is deleted outright rather than
  frozen. See [`docs/legacy-pipeline.md`](docs/legacy-pipeline.md) for
  the migration path to graph workflows (the built-in `ticket_to_mr`
  workflow is the direct replacement).

### Security (Phase 0-1 remediation)

- **Host RCE closed** (d3bs #45-#51, web #31 — Phase 0, closes C1-C3,
  H1-H3, H13-H14): `commit_all` no longer accepts a caller-supplied
  `run_id` and quotes what remains; the export sidecar's `HostWorkspace`
  pins its workspace at launch, execs via argv (never a shell), and
  allowlists env; `run_action` allowlisted to the curated tool set; the
  Claude SDK driver denies every tool not explicitly whitelisted
  (`permission_mode="default"` + `can_use_tool` deny + unconditional
  guard hooks) and refuses Bash/Write/Edit with no sandbox configured;
  hosted dispatch acks and records `run_id` before the side effect so a
  redelivered webhook adopts the existing run instead of double-running
  it; git hardening (`.git/` denied in both guards, PAT via
  `GIT_CONFIG_*` env not argv, host allowlist via `ctx.router.resolve`,
  refspec/`mr_id`/`head_sha` validation); sandbox defaults to
  `network_mode="none"` with `--cap-drop ALL --read-only --tmpfs /tmp`
  and in-container timeouts; CI/dependency hygiene (typecheck gated on
  merge, every extra audited, daemon binds `127.0.0.1`, web token no
  longer echoed).
- **Secrets and trust boundaries** (d3bs #52-#60, web #33 — Phase 1,
  closes H4-H6, H12, M1-M3, M5-M9, L5, L15): `${secret:}` values resolve
  at action-bind time in the worker (audited per leaf, never stored in
  the run doc); an outbound URL policy denies private/loopback/
  link-local/metadata addresses on every connector write and driver
  construction; a static system prompt plus labelled untrusted-content
  fences on every builtin agent, with a project-membership gate on
  comment handling; the secret scrubber covers every process-held
  credential and runs before truncation; condition/template evaluation
  is sandboxed (`ImmutableSandboxedEnvironment`, intercepted binops,
  length caps, a thread timeout); webhook ingress caps body size,
  hashes the raw body into the idempotency key, and rate-limits per
  token; per-run quota admission is re-checked on every resume; a cookie
  session with a server-side auth proxy plus strict CSP replaces the
  console's prior token handling (d3bs-web).
- **Threat model and security docs**: [`docs/threat-model.md`](docs/threat-model.md)
  (the attacker set this review and remediation work is scored against)
  and [`SECURITY.md`](SECURITY.md) with a contact, plus a serve-mode
  security matrix test (cross-tenant 404s across the route table, 402 on
  trigger/resume/builder, suspended-tenant handling) and `d3bs.hosted`
  added to the `api/` isolation AST forbid list (d3bs #55).

### Durability (Phase 2 remediation, closes H7-H10, M10-M15, L7, L12)

- **Owner epochs + structural replay** (d3bs #66): a per-run epoch is
  stamped on claim/resume and checked on every run-keyed write in both
  stores; edge fires are now rows on `node_executions`, so the run
  frontier is fully derived and crash replay no longer depends on
  in-memory bookkeeping.
- **Run cancel** (d3bs #64): `POST /api/runs/{id}/cancel` — cooperative
  engine cancel at scheduling points, the worker honours it, the sandbox
  is torn down, terminal status is `cancelled`.
- **Idempotency classes** (d3bs #63): actions are `retry_safe` /
  `replay_safe` / `never_rerun`; `retry.max>0` on a non-idempotent
  action is rejected at load; a non-idempotent action's timeout
  escalates instead of retrying.
- **SSE replay + store shielding** (d3bs #61): `id:` frames with
  `Last-Event-ID` re-snapshot; terminal events are never dropped by a
  bounded relay queue; SQLite `init()`/`close()` are shielded from
  cancellation.
- **Postgres schema migrations + key rotation** (d3bs #62): numbered
  migration modules with a version table, a real SQLite migration path,
  `MultiFernet` + `key_version` + `d3bs tenant reencrypt`, and a
  backup/restore doc.
- Three real engine bugs found by the new property/kill-9 tests and
  fixed at root (d3bs #52, #67, #69): a lost cycle lap when a condition
  thread hop let a successor start mid-edge-firing; an issued fan-out
  sibling left running past a crash between its side effect and its
  durable write; a crash landing between a fire row and its successor's
  `begin_execution` stranding that successor after replay.

### Hosted / platform

- **Hosted multi-tenant mode**: `d3bs serve` + `d3bs worker` over
  Postgres, per-tenant API keys and Fernet-encrypted credentials,
  webhook triggers with a durable work queue, cross-process SSE fan-out.
  The Phase 5 exit harness (`scripts/phase5_exit.py`) covers 45 checks
  including a webhook run past the queue lease, a mid-fan-out SIGKILL,
  and a heartbeat DB outage, on 1 serve + 2 workers (d3bs #70).
- **AI builder + conversational copilot**: describe → plan → generate
  with a bounded validate/repair loop; a 10-tool canvas vocabulary for
  conversational edits (streaming and non-streaming); first-class
  editable agents (DB-stored, shadow builtins); structured,
  canvas-anchored validation errors. See Added below for the full list.
- **Semantic context search (RAG v1)**: pgvector-backed embeddings with
  lexical fallback when the extension or an embedding source is
  unavailable.
- **Managed-inference billing v1**: a per-tenant usage ledger, monthly
  statements, and quota-based admission control.

### Tests

- Hypothesis property tests for `refs`/`conditions`/`trigger_map`/schema;
  a model-based store contract test (`RuleBasedStateMachine`); a
  parametrised kill-9 matrix over node index and fan-out; a DB-free
  `HostedWorker` unit suite with a fake lease; coverage measurement on
  the Postgres CI leg with a no-regression floor (d3bs #65).
- Deflaked `test_two_workers_share_the_load` to assert the contract
  (disjoint + complete claims) instead of timing (d3bs #68).

### Web (d3bs-web)

- Full console UI/UX overhaul: semantic status tokens and shared
  primitives, a typography/spacing pass with node-kind recoloring, an
  accessibility pass (label association, live regions, focus rings),
  destructive-action confirmation, mobile navigation and a
  viewport-height editor frame (web #21-#26).
- Canvas keyboard edge creation — the last drag-only interaction in the
  editor (web #29).
- Cookie-based session via a server-side auth proxy, strict CSP and
  `Permissions-Policy`, `/login?next=` allowlist (web #33).

### Docs

- **ADR log**: `docs/adr/README.md` (template, numbering rule, index)
  and `docs/adr/0001-delivery-mode.md` — self-host `d3bs web` + export
  packs ship first; hosted (`d3bs serve`+`d3bs worker`) is a private
  beta (trusted tenants, generic-driver-only, `needs_workspace` gated)
  until task-per-run isolation exists.
- **Archived** `docs/cloud-saas-roadmap.md` and `docs/followup-agents.md`
  to `docs/archive/` with banners explaining what superseded each;
  fixed every inbound link.
- **`docs/deployment.md` rewritten** for the current product: `d3bs web`
  (state dir, tokens, backups, upgrade, `/metrics`) and `d3bs serve` +
  `d3bs worker` on Postgres (topology, migrations, `D3BS_MASTER_KEYS`,
  rate limits, tenant caps, an inline Docker Compose example for each),
  with a pointer to the frozen legacy daemon guide.
- **README**: a "Delivery modes" section (self-host web, export packs,
  hosted private beta, headless CLI) replacing scattered mentions; a
  hosted-private-beta badge.
- **`docs/platform-roadmap.md`**: a "Status (2026-09-04)" table mapping
  every roadmap section to shipped/partial and the PR numbers that
  landed it.

### Added

- **Postgres schema migrations + Fernet key rotation** (L12, L7): the
  hosted backend's schema is now versioned — numbered modules under
  `hosted/migrations/`, each applying one migration in its own
  transaction, tracked in `schema_migrations`; a database from before
  this framework existed is bootstrapped to version 1 without
  re-running the baseline DDL. `d3bs db status`/`d3bs db migrate`
  inspect/apply migrations directly; `serve`/`worker` still auto-apply
  at boot (`D3BS_AUTO_MIGRATE=1` by default, refuses to start with
  pending migrations when set to `0`). Fixed a concurrent-startup
  schema-lock deadlock class by switching from a blocking
  `pg_advisory_lock` to a non-blocking, polled `pg_try_advisory_lock`
  (a losing session now holds zero locks while it waits, so it can
  never enter Postgres's deadlock-detection wait graph) plus one
  transaction per migration instead of one giant multi-statement
  script.
  `D3BS_MASTER_KEYS` (comma-separated, newest first; `D3BS_MASTER_KEY`
  still accepted as the single-key case) replaces the single-Fernet-key
  model — `MultiFernet` decrypts under any listed key,
  `tenant_credentials.key_version` records which one a row is under,
  `resolve()` logs (never fails) when a row needs an older key, and
  `d3bs tenant reencrypt [--tenant X]` rewrites every row under the
  newest key. `d3bs tenant audit-prune --older-than 90d` bounds the
  previously-unbounded `credential_access_audit` table. SQLite's
  version check now runs BEFORE any DDL (previously the full schema
  ran unconditionally first, making the stepwise `_MIGRATION_Vk`
  scripts no-ops). docs/hosted.md gained migrations, key-rotation
  (with a runbook), and backup/restore sections; docs/deployment.md
  gained the self-hosted `d3bs web` equivalent.
- **Codex + Gemini export verification**: live-driving both CLIs fixed
  the Gemini pack (a root-level `gemini-extension.json` registered
  nothing — replaced by `.gemini/settings.json`, verified to load out
  of the box) and mapped the working invocations (Codex: `codex exec`
  with stdin closed + sandbox notes; Gemini: `--skip-trust`
  `--approval-mode yolo`), now baked into the pack README/headers.
  Two new opt-in live legs (`CODEX_LIVE`/`GEMINI_LIVE`) join the
  Claude and generic ones on shared helpers; model-driven runs gate on
  the respective API keys. docs/export.md's matrix now states exactly
  what is verified.
- **Managed-inference billing v1**: the `llm_managed` flag becomes a
  billing surface. New `usage_events` ledger persists builder/copilot
  and embedding calls (previously log-lines only); `GET /api/billing`
  returns the calendar-month statement (quota, runs/builder/embeddings
  breakdown, remaining, reset date, optional `D3BS_BILLING_PRICE_*`
  amount); `d3bs tenant quota-set` caps monthly managed tokens.
  Enforcement is admission control: interactive managed calls 402
  while exhausted, webhook runs park until the period resets (and
  auto-resume), in-flight runs finish, managed embeds skip softly.
  BYO tenants are never gated.
- **Semantic context search (RAG v1)**: the hosted context store
  embeds documents at write time via a new per-tenant `embeddings`
  connector (OpenAI-compatible `/embeddings`; platform-env fallback
  with the managed-inference exfiltration guard) and searches by
  pgvector cosine distance, falling back to lexical full-text per
  call whenever the extension, an embedding source, or current-model
  rows are missing (`mode` reported; `?mode=lexical` forces it;
  `embedded` flag on writes; stale vectors NULLed on unembedded
  updates). `init_pg` applies the vector columns only when
  `CREATE EXTENSION vector` succeeds — databases without pgvector
  keep working lexically. CI's Postgres image is now
  `pgvector/pgvector:pg17`.
- Streaming copilot `mutation` frames now carry a `doc` snapshot of
  the session document after each edit — the canvas live preview's
  data source. Stream-only: the non-streaming response and the
  `result` frame are unchanged.
- **Embedded ref interpolation** in `with:`/`inputs:` values:
  `$trigger./$nodes./$run.` tokens now resolve inside longer strings
  (`branch: d3bs/$trigger.ticket_id`); whole-string refs keep their
  exact semantics (dicts still pass), embedded tokens must be scalars,
  `$$` escapes a literal `$`, and no existing error path is removed.
  Fixes `ticket_autofix` (its six embedded refs were literal or
  crashing; its `open_mr` node also gained the required `body:`).
- **Undeclared-output-reference warning**: workflow validation now logs
  a warning (never an error) when an edge `if:` condition or a
  `with:`/`inputs:` value references `$nodes.<id>.outputs.<key>` for a
  key the producing node's `outputs:` list does not declare. Runtime is
  unchanged — outputs always flowed and still flow undeclared
  (declarations are informational scaffolding for editors); shipped
  builtins and templates now declare every consumed key.
- **Streaming copilot endpoint** (`POST /api/builder/chat/stream`):
  the same chat turn as SSE — `mutation` frames as the model edits,
  heartbeats during silence, then one `result` frame identical to the
  non-streaming response (which is unchanged). Client disconnect
  cancels the turn; completed turns meter even if undelivered.
- `/api/stats` now includes `agents` — the merged roster count
  (builtins ∪ stored, tenant-scoped in serve mode).
- **Per-node model override**: agent nodes (with `agent:`) may set
  `model:` to override that agent's model for just that node — same
  configured provider/driver; the engine applies it to the resolved
  `AgentSpec`, which both drivers already honor. Free-form string
  (like the agent editor — no catalog check, by design), surfaced in
  the builder IR and the copilot's add_node/update_node vocabulary
  (`clear: ["model"]` removes it).
- **Conversational canvas copilot** (#29, #30, web #14): a Copilot chat
  panel in the workflow editor edits the CURRENT draft through a
  10-tool canvas vocabulary (`POST /api/builder/chat`) and answers
  questions in prose. Caller-injected `SessionTool`s thread through
  both drivers (constructor injection via `build_stage_runner`);
  the session is endpoint-owned so applied mutations survive driver
  timeout/failure; turn-based atomic apply with per-turn revert in the
  UI. Fix: empty values from shallow schemas treated as not-provided.
- **AI builder v1** (#27, web #13): describe → plan (user-approved) →
  generate with a ≤3-round validate/repair loop whose errors name valid
  alternatives; flat LLM-facing IR compiled server-side (limits
  defaults, back-edge capping, secret-ref rejection); needs-setup
  checklist; "Generate with AI" agent-instructions assist. Runs on any
  driver via the recorder doctrine — verified live on a local 3B model.
- **First-class editable agents** (#24, #26, web #9): DB-stored agents
  (SQLite v3 / per-tenant Postgres) shadow builtins by name with
  revert; resolver chain stored → file overlay → builtin (the engine
  awaits store-backed resolvers); `/api/agents` CRUD + tool/handler/
  action catalogs; the web Agents section with instructions-as-hero
  editing and live template-parameter detection. Fixes the hosted-mode
  gap where agents could not be customized at all.
- **Structured validation errors** (#25): `/workflows/validate` and PUT
  422s carry `errors_structured` entries anchored to node ids / edge
  indices / fields (additive; flat strings unchanged) — the editor
  badges offending nodes on the canvas.
- **Hosted builder coverage** (#32): per-tenant grounding isolation,
  `serve:builder` credential-audit assertions, and the generated-doc
  lifecycle over Postgres.

### Fixed

- **Typo'd `$` refs inside longer strings no longer pass as literals**:
  `refs.py` promised that near-misses fail loudly, but embedded
  interpolation only ever matched the three known roots — so
  `"$tirgger.x"` raised while `"d3bs/$tirgger.x"` silently survived and
  a workflow pushed to a branch literally named `d3bs/$tirgger.x`. A
  dotted `$` token whose root is not `$trigger`/`$nodes`/`$run` is now
  rejected at resolution AND at load time (an error, not a warning — a
  typo can never resolve), with the offending node anchored for the
  editor. Requiring the dot keeps `$HOME`, `$5`, `$(cmd)` and `${VAR}`
  out of scope; `$$` still escapes text that only looks like a ref.
  `trigger.map`'s `$payload.*` dialect is untouched.

- **`D3BS_LLM_*` env honored on every config tier** (#31): the keyring
  and lenient tiers silently returned the default (Anthropic) LLM
  config; one shared `llm_config_from_env()` now serves all tiers.

- **Codex + Gemini export renderers, template gallery backend** (Later
  bucket): `d3bs workflow export --format` takes a comma list of
  `claude,generic,codex,gemini` (`codex` → `AGENTS.md` + `mcp.codex.toml`,
  `gemini` → `GEMINI.md` + `gemini-extension.json`; single self-contained
  operating docs composed from the same runbook/agent-card renderers via
  a fence-aware heading shift; `both` kept as a legacy alias). Four
  curated workflow templates ship as YAML resources with `GET
  /api/templates`; every template is validation-enforced (registered
  actions + builtin agents, no `${VAR}`). Also fixed a pre-existing
  wheel-build conflict (redundant force-includes double-adding package
  data).

- **Per-tenant context store (RAG v0)** (Later bucket): a Postgres
  full-text (`tsvector`/`websearch_to_tsquery`, no extension) context
  store — `context.add`/`context.search` workflow actions enrich agent
  inputs, plus `/api/context` CRUD + search. Hosted serve mode only
  (web answers 501); embeddings/pgvector are a documented follow-up.

- **Managed inference: metering + platform fallback** (Later bucket):
  per-tenant token-usage aggregation (`GET /api/usage` — totals,
  managed split, by-workflow, by-day; jsonb-guarded casts) over the
  usage the engine already records; a platform LLM credential
  (`D3BS_PLATFORM_LLM_*`) used when a tenant lacks one, with runs
  flagged `llm_managed` for future billing and a strict no-mixing
  guard (the platform key never pairs with a tenant base_url).
  Verified live end-to-end with Ollama as the platform endpoint.

- **Phase 5 complete — hosted multi-tenant** (PR6): the exit harness
  (`scripts/phase5_exit.py`, also nightly via `tests/e2e/`) proves the
  adapted Iter-2 criterion 19/19 on 1 serve + 2 real workers: two
  tenants, concurrent signed webhooks with the full dedup matrix,
  credential isolation proven by the access audit + recording fakes,
  per-tenant idempotency and single-winner resume locking, total API
  scoping, and cross-process SSE with no secret leakage. The hosted
  sandbox decision is recorded (`docs/sandbox-decision.md`: Fargate
  task-per-run behind the existing Sandbox seam; local Docker stays the
  reference); `docs/hosted.md` carries the runbook, lease semantics,
  the residual double-driver window, and the SQS/Secrets-Manager/Redis
  adapter mappings.
- **`d3bs serve` + `d3bs worker`** (platform Phase 5, PR5): the hosted
  topology — N stateless API instances + N execution workers over one
  Postgres. Workers claim queue events and due runs with SKIP-LOCKED
  leases, heartbeat renewals (a lost lease cancels the local drive),
  and a grace-period reaper that returns stalled runs to the claimable
  pool; resume intent rides the claim (no resume queue events). Run
  events fan out across processes via LISTEN/NOTIFY (scrubbed
  per-tenant before publish; oversized payloads slimmed with a
  truncation flag) into each serve instance's SSE bus. Engine fix:
  resuming a run that crashed before its first node now starts from the
  top instead of hanging (crash window zero). Serve-mode liveness/409
  is lease-based.
- **Webhook triggers + work queue** (platform Phase 5, PR4): TriggerSpec
  gains the webhook binding (provider, event filter, `$payload.<path>`
  input mapping — every required input statically covered); per-tenant
  ingress `POST /webhooks/{provider}/{tenant_token}` resolves the
  tenant BEFORE verifying (fail-secure: no stored secret → 401 with no
  HMAC computed) and enqueues one event per bound workflow;
  `PostgresWorkQueue` behind the new vendor-clean `WorkQueue` Protocol
  (SKIP LOCKED claims, visibility redelivery, dead-lettering,
  per-tenant idempotency at the queue); `dispatch_event` fuses claimed
  events into engine-driven runs through per-run tenant runtimes.
  Workflow CRUD maintains the `webhook_bindings` projection and shows
  each bound doc's webhook URL.
- **Multi-tenant API + credentials** (platform Phase 5, PR3):
  `create_app(mode="serve")` — tenant API keys (`d3bs_<key_id>_<secret>`,
  hashed + constant-time, revocation/suspension fail closed) resolving
  to a `Principal`; every request's store is tenant-scoped (cross-tenant
  probes 404 through unchanged endpoints); per-tenant Fernet-encrypted
  credentials with an access-audit row on every operation including
  misses; per-run tenant runtimes with isolated sandbox/cache roots;
  `${VAR}` refused in hosted stored docs (server-env exfiltration) in
  favor of audited `${secret:KEY}`; SSE/serializer secret scrubbing;
  `d3bs tenant` admin CLI. Anthropic BYO keys documented as
  one-tenant-per-worker (process-global SDK key injection).
- **Postgres store backend** (platform Phase 5, PR2): `d3bs[postgres]`
  extra adds `PostgresWorkflowStore` (asyncpg) implementing the exact
  `WorkflowStore` contract — global-sequence seq assignment (no lock),
  single-statement wake refresh, TIMESTAMPTZ timestamps, and tenant
  scoping via `scoped(tenant_id)` views. The journal exactly-once
  invariant (pending row durable before the side effect) is pinned by a
  second-connection CI test; the shared StoreContract mixin runs against
  both backends every CI run (`test-postgres` leg with a service
  container). `make_store()` selects the backend by `postgres://` DSN.

- **Workflow CRUD + connectors + export over HTTP** (platform Phase
  4C): stored workflow documents (YAML text + visual-editor layout
  sidecar) in a new `workflows` table — schema v2 with a stepwise
  v1→v2 migration; CRUD/validate endpoints (lenient `${VAR}`
  validation with warnings, strict expansion at trigger; builtin names
  are read-only — fork under a new name; stored docs shadow builtins);
  `GET /api/workflows/{name}/export` streams a pack zip; connector
  endpoints over the keyring (status is booleans/metadata only —
  secret values never travel back over HTTP; writes answer
  `restart_required`).
- **Web API** (platform Phase 4A): `d3bs web` serves a FastAPI backend
  (`d3bs.api`) — single-user bearer-token auth (token generated on
  first start, stored 0600 in the state dir), run listing/detail/
  timeline/channels, trigger + resume, live per-run **SSE event
  streams** (a logging handler fans engine/stage events out to
  subscribers; zero engine changes), workflow catalog, and `/api/stats`.
  The wake scheduler runs in-process (single-writer discipline: a
  `web.lock` flock refuses a second instance; don't run
  `d3bs workflow watch` alongside). `WorkflowStore` gains list filters/
  paging, status counts, and a `busy_timeout`. The vendor-neutrality
  import gate now covers `d3bs/api`.

- **Export v1** (platform Phase 3): `d3bs workflow export` compiles any
  workflow into a harness-portable pack — runbook + agent cards (prompt
  templates verbatim) + MCP configs + README — anchored by the new
  **`d3bs-runtime` MCP sidecar** (`d3bs-runtime` console script /
  `python -m d3bs.runtime`): deterministic action wrappers over the
  existing registry, `validate_output` with the byte-exact recorder
  bounce text, and the `.d3bs-run.json` checkpoint protocol with resume
  and loud budget warnings. Packs contain no credentials (test-
  enforced). Verified LIVE in two harnesses: Claude Code headless and a
  generic MCP client driving qwen2.5:3b — both performed real GitHub
  checks through the sidecar. `mcp>=2.1,<3` is now a core dependency.
  See `docs/export.md`.

- **Generic OpenAI-compatible LLM driver** (`core/drivers/`, platform
  Phase 2): any OpenAI-style endpoint — OpenAI, Ollama, DeepSeek,
  OpenRouter, Groq, Gemini-compat, corporate gateways — over plain
  httpx, zero new dependencies. Selected via
  `D3BS_LLM_PROVIDER=openai-compatible` (+ `D3BS_LLM_BASE_URL`,
  `D3BS_API_KEY`/`OPENAI_API_KEY`). Mirrors the Claude driver's
  semantics (same shallow tool schemas + validator via the new
  SDK-free `core/toolcore.py`; escalation-continues-loop; identical
  terminal mapping) with documented improvements: redact-not-block
  secret scrubbing on every tool result, an explicit default turn cap,
  and native Read/Write/Edit/Glob/Grep/Bash implementations with the
  workspace guard ported from the SDK hooks (symlink escapes included).
  Verified live against a local Ollama qwen2.5:3b — mechanics-only
  assertions (`tests/live/`, auto-skip without a server).

### Changed

- **Relicensed from proprietary to Apache-2.0, and the repository is now
  public.** `LICENSE` is the Apache-2.0 text, a `NOTICE` file is added,
  and `pyproject.toml` declares `license = "Apache-2.0"`.
- **`claude-agent-sdk` is now the optional `d3bs[claude]` extra.**
  The engine, `d3bs workflow`, and the generic driver run without it;
  `d3bs solve` / `agent run` / daemon raise a clear install hint when
  the extra is missing on the anthropic provider. Install:
  `pipx install "d3bs[claude] @ git+ssh://..."`. CI gained a
  `test-no-sdk` leg (641 tests green SDK-less, including the
  workflow/legacy parity soak).
- `llm.provider` is validated (`anthropic` | `openai-compatible`) and
  `llm.api_key`/`llm.base_url` are now live (previously dead fields);
  the keyring `ANTHROPIC_API_KEY` env injection is gated on the
  anthropic provider.

### Added

- **Graph workflow engine** (`core/workflow/`, platform Phase 1): durable
  graph execution — conditional edges evaluated natively (fixes the
  legacy skip_if string-truthiness class of bug), cycles bounded by
  per-edge `max_fires` + mandatory per-doc limits, OR-join with
  coalescing, concurrent fan-out, timer nodes that PARK the run
  (checkpointed SQLite state; SIGKILL-resume verified by test with
  exactly-once action journaling). Engine core is vendor-clean — no
  `claude_agent_sdk` import, enforced by an AST + subprocess test; the
  Claude driver is injected via `workflow_runtime.py`.
- **Builtin workflows**: `ci_babysitter` (watch an MR/PR to merge/close;
  LLM wakes at most once to diagnose a red pipeline; survives API
  outages and runs keyless while green) and `ticket_to_mr` (the
  solve_ticket pipeline as a graph, with the validator→implementer
  feedback loop as a REAL bounded edge; every failure routes to a
  needs-human escalation). Parity with the legacy orchestrator is
  asserted by `tests/soak/test_tier1_workflow_parity.py`.
- **`d3bs workflow` CLI**: `list` / `run` / `resume` / `status` /
  `watch` (foreground wake scheduler). Lenient config resolution: a
  GitHub-only watcher setup needs nothing but `GITHUB_TOKEN`.
- **Minimal GitHub provider** (`providers/github.py`): check-runs →
  GitLab status vocabulary, PR state, PR comments — the babysitter
  surface, so watcher workflows can babysit GitHub PRs.
- **`ci_failure_analyst` builtin agent** + `record_ci_diagnosis`
  recorder tool.

### Fixed

- **Latent implementer-prompt crash**: `implementer.md` iterated
  `context.acceptance_criteria`, a field `record_context` never emits —
  masked at load time by placeholder params but fatal on any real
  run's re-render. Template is now tolerant and the workflow doc
  threads acceptance criteria from `ticket_reader` (their real source).
  Caught by the workflow/legacy parity harness.
- Soak fixture `in_scope` data made schema-faithful (ScopeItem dicts,
  not strings).

### Changed

- **`claude-agent-sdk` floor raised to `>=0.2.0`** (from `>=0.1.0`;
  validated against 0.2.144). All SDK symbols and `ClaudeAgentOptions`
  fields d3bs uses are unchanged in 0.2.x.
- **Default agent model updated to `claude-sonnet-5`** (was
  `claude-sonnet-4-5`) in `LLMConfig`, env-fallback resolution, and
  `DefaultStageRunner`. The Tier-1 soak harness stays pinned to
  `claude-sonnet-4-5` deliberately — its recorded baseline
  (token/latency trend line) is model-matched; re-baselining on the new
  default is a separate, explicit step.
- New product direction documented in `docs/platform-roadmap.md`
  (graph workflow platform, vendor-neutral drivers, export); the June
  cloud-SaaS roadmap is superseded and kept with a banner.

### Removed

- **Dead `docker` Python dependency.** The sandbox shells out to the
  `docker` CLI via `asyncio.subprocess`; nothing imported the SDK.

## [0.1.0-pre] — 2026-05-06 — Before the platform pivot

**Two conflicting dates, now flagged rather than silently picked.** This
section documents the original six-stage Jira/GitLab pipeline, before
the platform pivot to graph workflows — content-wise it matches exactly
what `git show v0.1.0:CHANGELOG.md` contains (the tag's tree really is
this pre-pivot state: it sits only 26 commits into history,
`git rev-list --count v0.1.0`, with 145+ commits — the entire platform
pivot through Phase 2 of the 2026-09-02 remediation — following it
before reaching `[0.2.0]` above). But `git log -1 v0.1.0` reports a
committer-date of 2026-08-24 on that same tag commit, not 2026-05-06 —
the two dates disagree about when this same pre-pivot snapshot was cut,
and nothing in this repo resolves which one is right. This file keeps
the original 2026-05-06 (unchanged, so old links/references still
point at the same date) and records the discrepancy here instead of
guessing. Separately: the plain `0.1.0` label was ALSO, until this PR,
`pyproject.toml`'s `[project] version` for the entire current codebase
(pivot included) — a second, scope-level conflict distinct from the
date one. Renaming this section to `0.1.0-pre` frees `0.1.0`/`0.2.0`
to mean what they say: `[0.2.0]` above is the real next release.

First tagged release. All major subsystems landed; suitable for
opt-in real-world use by the maintainer and authorized collaborators.

### Added

- **Six-stage agent pipeline** with deterministic auto-resolution of
  per-stage inputs: `ticket_reader → context_gatherer → implementer
  → validator → diff_capture → mr_author`. Each agent returns
  Pydantic-validated structured data via recorder tools; the
  orchestrator performs every side-effect.
- **OS keyring-backed authentication** (`d3bs auth login` /
  `status` / `logout`) for Jira, GitLab, and Anthropic credentials.
  Replaces env-var-only configuration as the developer-laptop default.
- **Three-tier on-disk cache**:
  1. Warm clones (refreshed via `git fetch` per access),
  2. Project profiles (invalidated by manifest SHA-256),
  3. Per-ticket context (skips the whole `context_gatherer` stage on
     retries / daemon re-events).
  Inspect with `d3bs cache status`; reclaim with `d3bs cache clean`.
- **Daemon mode** (`d3bs daemon start`): FastAPI webhook ingress for
  Jira + GitLab, asyncio in-process queue, configurable worker pool.
  HMAC-verified signatures, SQLite-backed deduplication, structured
  health/status endpoints.
- **`d3bs init` bootstrap**: prereq checks, interactive auth login,
  bundled `Dockerfile.sandbox` build, post-build sandbox smoke test.
  Re-runnable safely; finished steps auto-detected and skipped.
- **Production hardening**:
  - `D3BS_SANDBOX_NETWORK=none` blocks LLM-directed `curl`
    exfiltration when the image is self-contained.
  - `scrub_secrets` PostToolUse hook scrubs tokens (Jira, GitLab,
    GitHub, JWT, generic patterns) from every tool output before it
    re-enters the LLM context.
  - Webhook secrets are validated at daemon startup — empty secrets
    fail-secure (refuse to boot) rather than fail-open.
  - Sandbox image digest pinning via `D3BS_SANDBOX_IMAGE_DIGEST`.
  - PAT never enters the sandbox: cloned URL is scrubbed
    immediately, subsequent `git fetch`/`push` use
    `http.extraHeader` from the host.
- **Structured JSON logging** (`D3BS_LOG_FORMAT=json`): per-stage
  `event=stage.complete` records carrying `duration_ms`, token
  counts (input/output/cache_read/cache_write), and status. Designed
  for log-aggregator dashboards and the cost model in
  `docs/soak-methodology.md`.
- **CI + security workflows**: ruff lint, mypy smoke typecheck, unit
  tests, pip-audit dependency scan, secret-scan on PRs.
- **Soak methodology** (`docs/soak-methodology.md`): five-tier
  fixture-based regression methodology covering trivial → adversarial
  workloads, with cost/latency baseline harness sketch.
- **Deployment guide** (`docs/deployment.md`): systemd unit, nginx
  reverse-proxy template, weekly cache-clean cron, security
  checklist for going live.

### Known limitations

- **GitLab is the only repo provider** today. The `RepoProvider` ABC
  exists; `GitHubClient` is the missing concrete implementation.
- **Single-tenant.** One Jira/GitLab tenant per daemon. Run multiple
  daemon instances on different ports for multi-tenant.
- **In-process queue.** To scale beyond one host, swap
  `AsyncioEventQueue` for a Redis/SQS-backed implementation —
  `EventQueue` is the extension Protocol.

[Unreleased]: https://github.com/lzinik/d3bs/compare/v0.1.0...HEAD
[0.2.0]: https://github.com/lzinik/d3bs/compare/v0.1.0...HEAD
[0.1.0-pre]: https://github.com/lzinik/d3bs/releases/tag/v0.1.0
