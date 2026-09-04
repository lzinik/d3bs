> **📦 ARCHIVED (2026-09-04):** superseded by
> [`platform-roadmap.md`](../platform-roadmap.md) and
> [`adr/0001-delivery-mode.md`](../adr/0001-delivery-mode.md) — self-host
> `d3bs web` + export packs are the product; hosted stays a private beta.
> Kept for the multi-tenancy mechanics it originated (imported by
> Phase 5), not as a live plan.
>
> **⚠️ SUPERSEDED (2026-08-24)** by [`platform-roadmap.md`](../platform-roadmap.md).
> The "we own the model / Bedrock / no user AI keys" premise was reversed —
> d3bs is now a vendor-neutral graph workflow platform. §7 (multi-tenancy
> model) and the Iter-2 mechanics remain valid and are imported by the new
> doc's Phase 5. Kept for reference.

# d3bs in the cloud — architecture & iterative roadmap

> **Status:** design / proposal (iteration 0). Nothing here is shipped.
> **Audience:** maintainers planning the move from a local CLI to a hosted,
> multi-tenant service on AWS.
> **Companion docs:** [`ARCHITECTURE.md`](../../ARCHITECTURE.md) (how a run works
> today), [`deployment.md`](../deployment.md) (running the daemon in production).

---

## 1. Context — why this doc exists

Today d3bs is a **local tool**: a user installs the CLI, brings their own
Jira/GitLab tokens **and their own Anthropic API key**, and runs the pipeline
against a local Docker sandbox. We are repositioning it into a **hosted,
multi-tenant platform on AWS**. The product rethink has four pillars:

1. **Hosted, not local.** d3bs runs on AWS. Subscribers operate nothing.
2. **A web control plane.** Each subscriber gets an interactive UI
   (`d3bs-web`) to connect their ticket system and **trigger a run on a
   specific ticket**, then watch it progress.
3. **We own the model.** Inference runs on **Amazon Bedrock under our AWS
   account** — *no user-supplied AI keys*. Because every agent call already
   funnels through one chokepoint, we can pin the model per agent, apply
   guardrails, meter cost, and **control each agent's output**.
4. **RAG-augmented agents.** Per-tenant retrieval over the customer's
   codebase, past tickets→MRs, org docs, and ticket history makes the agents
   measurably more effective.

This is a **multi-tenant SaaS rethink**, not a lift-and-shift. We expect
several iterations to find a workflow that works; the roadmap (§9) is staged
so each iteration ships something verifiable and de-risks the next.

The encouraging finding from the code audit: **the seams already exist.** The
LLM backend is a reserved provider field, all inference goes through one
runner, the queue is a swap-ready Protocol, and the provider ABCs already name
ClickUp/Notion. Most of this work is *filling in seams the code anticipates*,
plus two genuinely new axes — **multi-tenancy** and a **RAG layer** — and one
hard refactor (the **sandbox execution model**).

---

## 2. Where we are today (grounded in the code)

| Concern | Today | File |
| --- | --- | --- |
| HTTP surface | FastAPI: `POST /webhooks/{jira,gitlab}`, `GET /health`, `GET /status` | [`core/webhooks/server.py`](../../src/d3bs/core/webhooks/server.py) |
| Run trigger | Inbound webhook → parse → HMAC-verify → dedup → enqueue | [`core/webhooks/`](../../src/d3bs/core/webhooks/) |
| Queue | In-process `asyncio.Queue` behind an `EventQueue` **Protocol** ("swap in Redis without touching worker code") | [`core/queue.py`](../../src/d3bs/core/queue.py) |
| Workers | asyncio pool, per-ticket lock, idempotency, session resume | [`core/worker.py`](../../src/d3bs/core/worker.py) |
| State | **SQLite** files (idempotency, sessions) | [`core/session_store.py`](../../src/d3bs/core/session_store.py) |
| Run entrypoint | `solve_ticket(ticket_id, *, repo, config, …)` | [`orchestrator.py:118`](../../src/d3bs/orchestrator.py) |
| **Inference** | **One chokepoint:** every agent stage runs via `claude_agent_sdk.query()` with `ClaudeAgentOptions(model=…)` | [`core/stage_runner.py`](../../src/d3bs/core/stage_runner.py) |
| **LLM backend** | `llm.provider` field **reserved for future backends** ("only `anthropic` today"); `model`, `api_key`, `base_url`/proxy already modeled | [`core/config.py:353-378`](../../src/d3bs/core/config.py) |
| LLM key | User-supplied: `D3BS_API_KEY` / `ANTHROPIC_API_KEY`, or OS keyring | [`core/config.py`](../../src/d3bs/core/config.py), [`core/credentials.py`](../../src/d3bs/core/credentials.py) |
| Sandbox | `docker run` per run, `docker exec` per Bash call (security boundary), workspace bind-mounted 1:1 | [`core/sandbox/`](../../src/d3bs/core/sandbox/), [`core/hooks.py`](../../src/d3bs/core/hooks.py) |
| Providers | `TicketProvider` + `RepoProvider` ABCs; Jira + GitLab done; **ClickUp/Notion named in the ABC docstring** | [`core/providers/__init__.py`](../../src/d3bs/core/providers/__init__.py) |
| Tenancy | **None** — one keyring + one config = one customer | — |

**The gaps separating this from the target SaaS:**

1. **Managed inference on Bedrock** — flip the reserved `provider` seam to
   Bedrock; remove the user-key path; wrap the single chokepoint as our
   control point.
2. **RAG layer** (net-new) — per-tenant knowledge base + retrieval injected
   into agent prompts.
3. **Multi-tenancy** (net-new) — per-tenant provider creds, config, webhook
   routing, run ownership, isolation.
4. **The Docker sandbox in the cloud** (hard refactor) — see §6.
5. **Distributed state** (mechanical) — SQLite → Postgres, asyncio → SQS/Redis.

`d3bs-web` is, today, a **static marketing/docs site** — no auth, no API
routes, no DB. It becomes the control plane (§8).

---

## 3. Target architecture (AWS)

```
┌─────────────────────────── CONTROL PLANE ───────────────────────────┐
│  d3bs-web (Next.js)                                                   │
│   • subscriber auth (sessions, user↔tenant)                          │
│   • "Connect Jira" → store provider token (encrypted)                │
│   • ticket browser + "Run on this ticket" button                     │
│   • run list + live stage status / MR link                           │
│         │  authenticated JSON control API                            │
└─────────┼────────────────────────────────────────────────────────────┘
          ▼
┌─────────────────────────── DATA PLANE (AWS) ─────────────────────────┐
│  Control API (FastAPI — extends today's daemon app)                 │
│   • POST /v1/runs   • GET /v1/runs/:id   • /webhooks/* (tenant-routed)│
│         │                                                            │
│         ▼  Queue (SQS/Redis)  ──►  Worker pool (ECS)                 │
│                                      │ per run:                      │
│              ┌───────────────────────┼───────────────────────┐      │
│              ▼                       ▼                        ▼      │
│   RAG retrieval            Managed inference          Sandbox backend│
│   (Bedrock Knowledge        gateway → Bedrock          (§6): ephemeral│
│    Bases, per tenant)       (Claude, OUR account,      isolated      │
│              │               guardrails, metering)     compute/run   │
│              └──────── injected into agent prompts ────┘             │
│                                                                      │
│  State: Postgres (tenants, integrations, runs, stage_events)        │
│         Secrets Manager/KMS — per-tenant PROVIDER creds (no LLM key) │
│         S3 — run artifacts (diffs, logs);  vector store per tenant  │
└──────────────────────────────────────────────────────────────────────┘
```

Mapping to what exists: the **Control API** is today's FastAPI app with
authenticated `/v1/runs` routes added; the **Queue** is the `EventQueue`
Protocol with an SQS/Redis impl; the **Worker pool** is `core/worker.py`
loading per-tenant config per event; the **inference gateway** wraps the
single `stage_runner` chokepoint; **RAG** and the **sandbox backend** are the
two net-new subsystems (§5, §6).

---

## 4. Managed inference — Claude on Bedrock, we own the key

**Decision:** all inference runs on **Amazon Bedrock under d3bs's AWS
account**. Subscribers never supply an AI key.

**Why it's a small change mechanically:** the SDK already supports Bedrock —
set `CLAUDE_CODE_USE_BEDROCK=1` and the standard AWS credential chain (IAM
role) replaces the Anthropic key; all SDK features work unchanged. And every
agent call already passes through `DefaultStageRunner`
([`core/stage_runner.py`](../../src/d3bs/core/stage_runner.py)), so there is
exactly **one** place to make Bedrock the backend and exactly one place to
enforce control.

**The chokepoint becomes the control point.** Wrapping the runner gives us, in
one location:

- **Model governance** — pin model id + version + params **per agent** (the
  per-stage `model:` override already exists); no user tampering, no drift.
- **Guardrails** — apply **Bedrock Guardrails** on inputs/outputs (block
  prompt-injection from ticket text, secret leakage, disallowed content),
  *plus* the structured-output validation d3bs already does on each agent's
  `capture.outputs`.
- **Metering & limits** — per-tenant token/cost accounting and ceilings (the
  `implementer` stage dominates spend).
- **Observability** — every prompt/response logged per tenant×agent for eval
  and debugging.

**What goes away:** the user `api_key` path
([`config.py`](../../src/d3bs/core/config.py) `D3BS_API_KEY`/`ANTHROPIC_API_KEY`)
and the keyring LLM entry. Per-tenant Secrets Manager holds only **provider**
tokens (Jira/GitLab) — *not* an LLM key, because that's ours.

> First cut (per your call) = **gateway + guardrails**: managed Bedrock with
> per-agent pinning, metering, Bedrock Guardrails, and existing structured
> validation. An optional later layer (critic/verifier pass + offline eval
> harness) is noted in §9 but not in the first cut.

---

## 5. RAG — per-tenant retrieval to lift agent effectiveness

**Decision:** each tenant gets a private **knowledge base** indexing **all
four** sources, retrieved into agent prompts at the stages that benefit.

| Source | Indexed content | Primarily helps |
| --- | --- | --- |
| **Customer codebase** | Each connected repo, chunked + embedded | `context_gatherer` / `implementer` — semantic code search beyond grep: right files, patterns, call sites |
| **Past tickets → MRs** | Resolved tickets paired with the MR that fixed them | `context_gatherer` — "how we solved a similar one" as worked examples; approach quality + consistency |
| **Org docs & conventions** | Wikis / style guides / arch docs (Confluence, Notion, READMEs) | All stages — house rules: naming, patterns, do-not-touch areas |
| **Ticket-system history** | Broader Jira project: comments, linked issues, labels | `ticket_reader` — richer ticket understanding |

**AWS-native shape:** **Amazon Bedrock Knowledge Bases** over a per-tenant
vector store (OpenSearch Serverless or Aurora pgvector) with Bedrock
embeddings. Managed ingestion, chunking, and retrieval; same IAM/account story
as inference. Strict **per-tenant index isolation** (separate KB / namespace
per tenant) is a hard requirement — retrieval must never cross tenants.

**How it plugs in (minimal blast radius):** retrieval is a **prompt-context
augmentation**, injected before `stage_runner` renders an agent's prompt — it
does not change agent contracts or the orchestrator. Concretely:

- `context_gatherer` gains a retrieval step (code + precedent + conventions)
  feeding its existing `relevant_files` / `proposed_approach` outputs.
- `ticket_reader` gains ticket-history retrieval.
- Index freshness: re-embed a repo on connect and on push (webhook); past
  tickets/MRs on resolution.

**Effectiveness is measured, not assumed:** RAG ships with an eval set so we
can show a lift vs. the non-RAG baseline (§10).

---

## 6. The sandbox decision (the crux)

Unchanged from the prior analysis — this is where "many iterations" will go.

**Problem.** Today the orchestrator and sandbox share a host: `docker run` +
rewrite every Bash call into `docker exec -w <workspace> <cid>`
([`core/hooks.py`](../../src/d3bs/core/hooks.py)). That assumes a local Docker
daemon and gives only process-level isolation — wrong for multi-tenant
untrusted code execution, and impossible on Fargate (no DinD).

**Recommendation — two steps, not a one-shot rewrite:**

- **Step A (interim substrate):** EC2 + Docker, lift-and-shift. *Zero* sandbox
  code change; exists only to prove the rest of the path. Process-level
  isolation is acceptable for **private beta only**.
- **Step B (the real change):** a pluggable `SandboxBackend` interface with a
  **Fargate task-per-run** backend — each run is one ephemeral task that *is*
  the sandbox; the agent loop runs *inside* it; the orchestrator needs no
  local Docker socket. Task/VM-level isolation per run + scale-to-zero.
  Keep `LocalDockerBackend` behind the same interface for local dev/CI.

CodeBuild considered and rejected as primary (build-oriented exec model fights
the edit→test→fix loop); EC2-forever rejected as target (host patching +
weak isolation).

---

## 7. Multi-tenancy model

- **Tenant** = subscribing org; owns every run, integration, credential, and
  RAG index.
- **Identity:** subscribers auth to `d3bs-web`; control-API calls carry a
  tenant-scoped token.
- **Provider credentials:** per-tenant Jira/GitLab tokens in **Secrets
  Manager** (KMS-encrypted). **No per-tenant LLM key** — inference is ours.
- **RAG isolation:** separate per-tenant vector index/namespace; retrieval
  never crosses tenants.
- **Webhook routing:** per-tenant webhook path/secret
  (`/webhooks/jira/:tenant_token`) so HMAC picks the right secret; the
  empty-secret fail-secure check stays.
- **Run isolation:** every queue event carries `tenant_id`; worker loads that
  tenant's config/creds; the sandbox backend (Step B) isolates compute.

---

## 8. Web control plane (`d3bs-web`)

Graduates from static site to authenticated app:

- **Auth** + user↔tenant mapping.
- **Integrations page:** "Connect Jira" → verify via existing `auth_verify` →
  store token in Secrets Manager. (No AI-key field — we own that.)
- **Ticket trigger UI:** pick a Jira ticket + target repo → **Run** →
  `POST /v1/runs`. The headline feature.
- **Run detail:** stream `GET /v1/runs/:id` — the six stages, MR link, scope
  split.

Control-API contract (new routes on the existing FastAPI app, mirroring
`solve_ticket`'s real inputs, tenant-scoped via the caller's token):

```
POST /v1/runs               { ticket_id, repo:{host,namespace,name}, options } → 202 {run_id}
GET  /v1/runs/:id           → { status, stages:[…], mr_url?, scope_split? }
GET  /v1/integrations       → connection status per provider
POST /v1/integrations/jira  { url, email, token } → verify + store
```

---

## 9. Iterative roadmap

| Iter | Theme | Delivers | Exit criteria |
| --- | --- | --- | --- |
| **0** | This doc | Architecture + roadmap agreed | Sign-off on §4–§6 |
| **1** | Cloud path **+ managed Bedrock** | Daemon+workers on EC2+Docker (single tenant, Jira). **Inference flipped to our Bedrock account — no user key anywhere.** `d3bs-web` auth + Run button → `/v1/runs` → daemon. Run status. | A web-triggered Jira ticket opens an MR, running Claude-on-Bedrock under our account, zero user AI key |
| **2** | Multi-tenant control plane | Postgres; per-tenant provider creds in Secrets Manager; per-tenant webhook routing; queue → SQS/Redis | Two isolated tenants run concurrently; no cross-tenant leakage |
| **3** | **RAG** | Per-tenant Bedrock Knowledge Bases over all four sources; retrieval injected at `context_gatherer` + `ticket_reader`; eval set | Measurable quality lift vs. non-RAG baseline; per-tenant index isolation verified |
| **4** | **Sandbox refactor** | `SandboxBackend` interface + `FargateTaskBackend`; orchestrator drops the local Docker socket | A run executes in an ephemeral Fargate task; `LocalDockerBackend` still passes the suite |
| **5** | Harden inference + scale | Bedrock **Guardrails** on the gateway, per-agent model pinning, per-tenant cost metering/limits; autoscaling workers; S3 artifacts; stage-event streaming to UI | Guardrails block injection/secret-leak cases; cost metered per tenant; concurrent-run targets met |
| **6+** | More integrations | ClickUp, then Notion as `TicketProvider`s + connect flows | Each connects, triggers, runs through the unchanged pipeline |

**Sequencing rationale:** own the model from day one (Iter 1 — we never want
user keys); make it multi-tenant (Iter 2) before adding the effectiveness work
the product is really about (**RAG, Iter 3**); harden isolation for GA with
Fargate (Iter 4) once quality is proven; guardrails/scale hardening (Iter 5);
integrations last (Iter 6) because the seam already exists. EC2+Docker
process-isolation gates us to **private beta** until Iter 4 lands.

---

## 10. Open questions / risks

- **Bedrock SDK reliability.** A reported issue has the Agent SDK hang after
  the initial `SystemMessage` under `CLAUDE_CODE_USE_BEDROCK=1`. **Iter 1
  starts with a spike** to confirm a clean end-to-end agent call on Bedrock
  before committing. (See sources below.)
- **Bedrock model availability/region.** Confirm the exact Claude model ids /
  inference profiles enabled in our target region; per-agent pinning depends
  on it.
- **RAG quality & freshness.** Embedding model choice, chunking strategy,
  re-index triggers (push/resolve), and a real eval set — the highest
  uncertainty for "effectiveness."
- **Per-tenant index isolation** must be airtight (separate KB/namespace) —
  retrieval leakage across tenants is a security incident.
- **Sandbox in-task exec model (Iter 4)** — running the agent loop inside a
  Fargate task changes the Bash/file hooks ([`core/hooks.py`](../../src/d3bs/core/hooks.py)); focused spike.
- **Repo access from AWS** — per-tenant deploy tokens, egress controls, and a
  multi-tenant key for the warm-clone cache ([`core/cache/`](../../src/d3bs/core/cache/)).
- **`d3bs-web` hosting** — Vercel vs. ECS alongside the data plane; decide in
  Iter 1.
- **Optional output-control depth** — a critic/verifier pass + offline eval
  harness beyond guardrails; deferred unless quality demands it.
- **Data residency / SOC2** — out of scope here; flag before GA.

---

## 11. Verification per iteration

- **Iter 1:** From the web UI, trigger a known Jira ticket against a test repo;
  assert an MR opens and `GET /v1/runs/:id` reports all six stages — **and**
  that the run used Bedrock under our account (no `ANTHROPIC_API_KEY` in the
  worker env). Re-run `tests/` against the EC2 image.
- **Iter 2:** Two tenants, distinct Jira projects, concurrent webhooks; assert
  each run uses only its own creds (audit Secrets Manager access) and
  idempotency/locks are per-tenant.
- **Iter 3:** Run a fixed eval set with RAG on vs. off; assert a quality lift
  and that retrieval for tenant A never returns tenant B's chunks.
- **Iter 4:** Same ticket through `LocalDockerBackend` (CI) and
  `FargateTaskBackend` (staging); diff the MRs — should match. Confirm no
  Docker socket on the orchestrator host.
- **Iter 5:** Fire prompt-injection / secret-leak fixtures; assert Guardrails
  block them. Load-test concurrent runs; assert autoscaling + per-tenant cost
  metering.

---

## Sources

- Claude Agent SDK on Bedrock (env flags, AWS credential chain, no Anthropic
  key): <https://builder.aws.com/content/3AC38DtkrFlNL0p076gVNPzSHuw/running-claude-agent-sdk-with-skills-on-amazon-bedrock>,
  <https://code.claude.com/docs/en/agent-sdk/overview>
- Reported Bedrock hang issue:
  <https://github.com/anthropics/claude-agent-sdk-python/issues/224>
