# d3bs hosted mode (Phase 5) — multi-tenant on Postgres

Hosted mode splits d3bs into stateless API instances and execution
workers over one Postgres:

```bash
d3bs serve  --db-url postgresql://…    # API + webhook ingress; drives nothing
```

```bash
d3bs worker --db-url postgresql://…    # claims runs + queue events; N instances
```

`d3bs web` (SQLite, single-user, in-process engine) is unchanged — the
Phase 4 self-hosted contract. Internally it is tenant `"default"`
flowing through the same code paths.

## Tenancy model

- A **tenant** owns its runs, stored workflows, **stored agents**
  (customized builtins + custom agents — invisible to every other
  tenant, including in the AI builder's grounding catalogs),
  credentials, and webhook endpoint. Tables carry `tenant_id`; workflow names are
  namespaced per tenant (`PRIMARY KEY (tenant_id, name)`).
- **API keys**: `d3bs_<key_id>_<secret>`. Lookup by public `key_id`,
  sha256(secret) compared constant-time; revocation and tenant
  suspension fail closed. Verified principals are cached ~30s
  in-process (revocation is eventually consistent within that window).
- **Scoped stores**: every request's store view is
  `base_store.scoped(principal.tenant_id)` — a foreign `run_id` probe
  returns nothing, so cross-tenant access surfaces as 404 through the
  unchanged endpoint code.

```bash
d3bs tenant create acme --db-url postgresql://…
```

prints the tenant's webhook token and its first API key **once**.
`d3bs tenant key-issue|key-revoke|cred-set|cred-list|cred-delete|
webhook-url` manage the rest. Credential values are read from stdin or
`--value-env NAME` — never argv.

## Credentials + the access audit

Per-tenant credentials live Fernet-encrypted in `tenant_credentials`
(`D3BS_MASTER_KEY` is the envelope key — swapping it for a KMS data key
is the documented cloud adapter, not built here; **rotation is out of
scope** and loss makes stored credentials unreadable). Recognized keys:
`jira.url|token|email`, `gitlab.url|token`, `github.token|url`,
`llm.provider|model|api_key|base_url`,
`embeddings.base_url|api_key|model`, `webhook.<provider>.secret`.

**Every** `set`/`resolve`/`delete` — including misses — writes a row to
`credential_access_audit` (tenant, key, accessor, run_id when driving,
found). That table is the local stand-in for "audit Secrets Manager
access" in the Phase 5 exit criterion: the proof that each run resolved
only its own tenant's credentials.

Per-run runtimes (`tenant_runtime.py`) are built fresh for each drive —
deliberately not cached — so the audit trail is truthful per run.
Each tenant also gets isolated sandbox/cache roots
(`$D3BS_TENANT_RUN_ROOT/<tenant>/…`, 0700), closing the shared
clone-cache read surface. The sandbox container itself defaults to
`network_mode=none`, `--cap-drop ALL`, and a `noexec,nosuid` `/tmp`
tmpfs (H14) — the same `SandboxConfig` knobs as standalone `d3bs`, so a
tenant workflow with a prompt-injected agent cannot exfiltrate over the
network by default. A killed worker's orphaned containers/run-dirs are
swept by a best-effort GC (`gc_orphans`, 6 h default age floor) run once
per process when the sandbox factory is built.

## Connectors API

``GET /api/connectors/catalog`` describes the supported connectors
(typed fields; webhook-secret entries are hosted-only) so clients
render forms blindly. ``GET /api/connectors`` lists what the
authenticated tenant has configured — derived from stored key NAMES
only (no decrypts, no audit noise). ``PUT /api/connectors/{id}``
``{"values": {...}}`` writes each value into the tenant credential
store (audited, accessor ``serve:connectors``); changes apply from the
next run — runtimes are built per run, so there is no restart. In
self-hosted ``d3bs web`` the same endpoints back onto the OS keyring
with the historical restart-required semantics.

## Managed inference (metering, billing + platform fallback)

When a tenant has neither `llm.api_key` nor `llm.base_url` stored and
the worker environment sets `D3BS_PLATFORM_LLM_BASE_URL` (+ optional
`D3BS_PLATFORM_LLM_API_KEY` / `D3BS_PLATFORM_LLM_MODEL`), runs are
driven on the platform credential and flagged `llm_managed`. The
platform key is **never** combined with a tenant-stored base_url
(exfiltration guard), and it joins the event redactor automatically.
`GET /api/usage?since&until` returns per-tenant token totals, the
managed split, by-workflow and by-day rollups.

**Billing v1** sits on top of that flag:

- **The ledger** = node-execution tokens of managed runs PLUS the
  `usage_events` table, where builder/copilot and embedding calls —
  which have no run execution — now persist (source, purpose,
  llm_managed, token counts). `GET /api/billing` returns the current
  calendar-month (UTC) statement: quota, per-surface breakdown
  (runs / builder / embeddings), remaining, reset date — and a priced
  amount when the operator sets `D3BS_BILLING_PRICE_INPUT_PER_MTOK` /
  `D3BS_BILLING_PRICE_OUTPUT_PER_MTOK` (+ `D3BS_BILLING_CURRENCY`).
  Tokens are the truth; price is presentation.
- **Quotas** — `d3bs tenant quota-set <tenant> <tokens|none>` sets a
  monthly managed-token cap (NULL = unlimited; shown in
  `tenant list`). The cap gates ONLY the managed path — BYO tenants
  are never blocked.
- **Enforcement is admission control**: manual triggers and
  builder/copilot calls that would run managed answer **402** with
  the reset date while the quota is spent; webhook-dispatched runs
  are created but **parked** with `wake_at` = the next period start
  (`status_reason` "managed quota exhausted; resumes <date>") and the
  workers' claim-due loop re-checks and drives them when quota
  replenishes; in-flight runs finish (their own limits bound them);
  managed embedding calls skip softly (`embedded: false`, lexical
  search) rather than erroring.

Known limitations: managed attribution is run-scoped at runtime build
(an action-only managed run bills zero; a run is never split
BYO/managed); the openai-compatible driver reports usage only on
successful turns, so failed attempts are unmetered (follow-up); with
no platform env set, a credless tenant falls through to the driver's
process-env key chain unflagged — keep `OPENAI_API_KEY`/`D3BS_API_KEY`
out of worker environments (operational check in the release
walkthrough).

## Agents + AI builder in serve mode

Stored agents are tenant-scoped rows (`PRIMARY KEY (tenant_id, name)`)
edited through `/api/agents`; the engine's resolver consults the
tenant's rows first, so a customized `ci_failure_analyst` applies only
to that tenant's runs. The AI builder and canvas copilot
(`/api/builder/{plan,generate,instructions,chat}`) resolve the
tenant's own `llm.*` credential (audited, accessor `serve:builder`)
with the platform-managed fallback when none is stored, and meter as
`builder.llm_complete` events. Coverage:
`tests/integration/test_api_builder_pg.py` (grounding isolation,
audit, generated-doc lifecycle) +
`tests/integration/test_api_agents_pg.py` (CRUD isolation).

## Environment references in stored documents

Hosted stored documents may not read the server process environment:
`${VAR}` is rejected (422) — it would let any tenant exfiltrate e.g.
`D3BS_MASTER_KEY`. Use `${secret:KEY}` instead, resolved from the
tenant credential store at trigger time (audited).

**Limitation (documented, deliberate):** resolved `${secret:…}` values
are embedded in the run's immutable document snapshot for the run's
lifetime. Use them for low-sensitivity configuration (URLs, project
ids); provider credentials belong in the credential store proper, where
the per-tenant runtime injects them without ever entering a document.

## Context store (RAG v1: semantic with lexical fallback)

Each tenant has a Postgres context store. Load documents with
`PUT /api/context/{doc_id}` (`{title, body}`; doc_id
`^[A-Za-z0-9._-]{1,128}$`, body ≤256 KB), list/get/delete/`search?q=`
alongside; workflows enrich agent inputs with the `context.add` and
`context.search` actions.

**Semantic search** activates when BOTH hold, and degrades to lexical
full-text (`ts_rank`, core Postgres, always available) when either is
missing — per call, reported as `"mode": "semantic"|"lexical"` in
search responses:

1. the database has the **pgvector extension** (`init_pg` runs
   `CREATE EXTENSION IF NOT EXISTS vector` and applies the vector
   columns only on success — a database without pgvector keeps
   working untouched);
2. the tenant has an **embedding source**: the `embeddings` connector
   (`base_url` to an OpenAI-compatible `/embeddings` endpoint +
   `model`; `api_key` optional — keyless local endpoints work), or
   the platform fallback `D3BS_PLATFORM_EMBED_BASE_URL`/`_MODEL`
   (+ optional `_API_KEY`; never combined with a tenant base_url —
   the same exfiltration guard as managed inference).

Documents embed at write time, best-effort: the write always
succeeds, `"embedded": false` marks rows that didn't embed (and an
update without a fresh embedding NULLs any stale vector). Semantic
search covers rows embedded under the tenant's CURRENT model (the
`vector` column is dimensionless; per-row model tags make dimension
mismatches impossible) and falls back to lexical when no such rows
match. `?mode=lexical` forces the fallback. Embedding calls audit as
accessor `serve:context` and meter as `context.embed_complete`
events. Caveats: exact scan (no vector index in v1 — per-tenant
stores are small); text-search config hardcoded `english` for the
lexical path. Web mode has no context store (the endpoints answer
501).

## Known limitations (v0)

- **Anthropic BYO keys**: the claude SDK reads its key from the process
  environment, which cannot carry per-tenant values — `llm.provider`
  `anthropic` is refused at `cred-set`. The `openai-compatible` driver
  takes its key per instance and is the hosted BYO path. Workaround for
  anthropic tenants: a dedicated worker process per tenant.
- Serve-mode API scrubbing is pattern-only; per-tenant known-literal
  scrubbing happens where events originate (the worker, which resolves
  the credentials — PR5).
- The residual double-driver window: a worker stalled longer than
  lease+grace is reaped and its run reclaimed; on waking it may
  complete one more node before its next failed heartbeat cancels it.
  The journal's per-`node_id:seq` idempotency and the global sequence
  bound the blast radius to one non-idempotent action inside that
  window; task-per-run sandboxing (docs/sandbox-decision.md) closes it
  fully.
- Global agent concurrency = workers × per-worker `--concurrency`.

## Execution topology

Workers tick (default 5s): reap expired leases → claim queue events
(webhook triggers → dispatch → engine) → claim due runs (elapsed
timers + resume requests; resume intent rides the claim and is
consumed by it). Leases (60s default) renew via batched heartbeats
(15s); a failed renewal cancels the local drive — another worker owns
the run now. Run events fan out over Postgres LISTEN/NOTIFY into every
serve instance's SSE bus (payloads scrubbed with the tenant's redactor
before publish; >7.5KB slimmed with `truncated: true` — the SSE
snapshot-on-connect reconciles).

## Adapter mappings (documented, not built)

| Local (verified) | Cloud adapter |
| --- | --- |
| `PostgresWorkQueue` (SKIP LOCKED, visible_at, attempts) | SQS: SendMessage / ReceiveMessage / DeleteMessage / ChangeMessageVisibility, DLQ redrive |
| `PostgresCredentialStore` (Fernet + `D3BS_MASTER_KEY`) | Secrets Manager + KMS envelope; the audit table maps to CloudTrail data events |
| LISTEN/NOTIFY relay | Redis pub/sub or SNS fan-out |
| Postgres itself | RDS |

## Exit criterion (verified 2026-08-26)

`scripts/phase5_exit.py` (also `tests/e2e/test_phase5_exit.py`,
nightly): two tenants provisioned via the admin CLI, **1 serve + 2 real
worker processes** on a scratch database, then 19 checks — same-named
tenant-scoped workflows; 8 interleaved HMAC-signed webhook deliveries;
the dedup matrix (intra-tenant duplicate 409, the same delivery id
running once per tenant, cross-signed 401, missing-secret 401 with an
audited miss and no HMAC computed); all runs done with both workers in
the claim history; **zero audit rows pairing a tenant with another
tenant's run** and every recorded provider call using its own tenant's
sentinel token; exactly-one-attempt queue accounting; two concurrent
resumes producing exactly one drive; cross-tenant 404s everywhere;
scoped stats; and worker-driven SSE frames arriving through the relay
with no sentinel token in the raw bytes.

**Adaptation, stated honestly:** synthetic signed payloads + injected
recording provider fakes + the local `credential_access_audit` table
stand in for real Jira/GitLab traffic and AWS Secrets Manager access
auditing. The mechanics of Iter-2 are proven on the local substrate;
cloud-service isolation is not claimed.

## Legacy daemon

`d3bs daemon` (webhook → WorkerPool → the legacy pipeline) remains
functional but deprecated; it was not tenant-ported. The hosted path
above is its successor.
