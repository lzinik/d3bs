# d3bs hosted mode (Phase 5) — multi-tenant on Postgres

> **Status: private beta.** Hosted mode (decision #1, 2026-09-02 review)
> ships to **trusted tenants an operator provisions directly** — there is
> no self-service signup, and every tenant on a deployment is assumed to
> be a party the operator trusts, not an arbitrary public signup (see
> `docs/threat-model.md` §2's hosted trust paragraph). Concretely, until
> task-per-run sandbox isolation replaces today's process-level isolation
> (H14 — `docs/sandbox-decision.md`):
>
> - **Generic OpenAI-compatible driver only.** The Claude Code (SDK)
>   harness is refused in serve mode (`tenant_runtime.py`) — see
>   `docs/adr/0003-driver-convergence.md`.
> - **Workspace-touching nodes are off by default.** A stored document
>   with a `needs_workspace: true` node, or a `workspace.*`/`shell.run`
>   action, is rejected at `PUT`/`trigger` with a 422 naming the node,
>   until the operator sets `D3BS_SERVE_ALLOW_WORKSPACE=1`. A worker
>   double-checks at drive time and escalates
>   (`status_reason=hosted:workspace_disabled`) if a doc slips through
>   this gate (flag flipped off after acceptance). See
>   `docs/adr/0004-hosted-executor.md`.
> - **No SLA.** The kill-9 property-test matrix and the 45-check exit
>   harness (`scripts/phase5_exit.py`) are the evidence bar today, not a
>   contractual uptime/latency commitment.
>
> `d3bs web` (self-hosted) is unaffected by any of this — the operator
> IS the sandbox owner there.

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
  in-process, keyed by `sha256(token)` (not the plaintext bearer
  token). `d3bs tenant key-revoke`/`suspend` run out-of-process (the
  CLI, against a separate `d3bs serve`) and never see a warm process's
  cache, so **that 30s window is the revocation SLA** on every pod
  serving traffic at revocation time — not a bug, and not shrinkable
  without a shared invalidation channel (out of scope here). A
  same-process caller that does hold the plaintext token can drop its
  cache entry immediately via `api.auth.invalidate_principal_cache`.
- `d3bs tenant activate|suspend <tenant_id>` flip a tenant's status
  directly (see "Webhook ingress" below for why `activate` matters on
  a fresh install).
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
(`D3BS_MASTER_KEYS`/`D3BS_MASTER_KEY` is the envelope key — swapping it
for a KMS data key is the documented cloud adapter, not built here).
Recognized keys: `jira.url|token|email`, `gitlab.url|token`,
`github.token|url`, `llm.provider|model|api_key|base_url`,
`embeddings.base_url|api_key|model`, `webhook.<provider>.secret`.

**Key rotation.** `D3BS_MASTER_KEYS` is a comma-separated list of
Fernet keys, NEWEST FIRST (`D3BS_MASTER_KEY`, a single key, is still
accepted — it's the one-element case). New values always encrypt
under the newest key; `resolve()` accepts a value encrypted under ANY
listed key, so old ciphertext keeps working the moment its key is
still in the list, and logs (never fails) when a row needed a
non-newest key. Runbook:

1. Generate a new key: `python -c 'from cryptography.fernet import
   Fernet; print(Fernet.generate_key().decode())'`.
2. Prepend it: `D3BS_MASTER_KEYS=<new>,<old>` and deploy (serve +
   worker both need the updated env).
3. Run `d3bs tenant reencrypt` (add `--tenant <id>` to scope it) —
   rewrites every credential row under the new key and prints
   `checked N row(s), rewrote M`. Re-run it any time; it's idempotent.
4. Once a run of `d3bs tenant reencrypt` reports `rewrote 0` (or
   `d3bs tenant cred-list <id> --key-version` shows `key_version=0`
   for everything), drop `<old>` from `D3BS_MASTER_KEYS` and deploy
   again.

Losing every key in the list — not just rotating past one still in
use — makes every stored credential permanently unreadable; see
"Backups, restore, and key loss" below.

The audit table (`credential_access_audit`) has no built-in retention
and grows one row per credential touch (including misses) forever;
run `d3bs tenant audit-prune --older-than 90d` periodically (a cron
job, alongside the cache-hygiene one in docs/deployment.md) to keep it
small.

**Every** `set`/`resolve`/`delete` — including misses — writes a row to
`credential_access_audit` (tenant, key, accessor, run_id when driving,
found), with one deliberate exception: the webhook route resolves the
per-provider signing secret with `audit=False` (it runs on every
unauthenticated POST, so auditing it unconditionally would let anyone
with a tenant's webhook URL fill the table for free) and instead writes
one row itself, via `audit_verified`, only once a signature actually
checks out. That table is the local stand-in for "audit Secrets Manager
access" in the Phase 5 exit criterion: the proof that each run — or
verified webhook delivery — resolved only its own tenant's credentials.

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

## Outbound URL policy (egress / SSRF defence)

Every ``url``-typed connector value (``github.url``, ``gitlab.url``,
``jira.url``, ``llm.base_url``, ``embeddings.base_url``) is validated
by ``core/urlpolicy.py`` before it is stored (``PUT
/api/connectors/{id}``, ``d3bs tenant cred-set``) and again when the
worker constructs a client from it (``build_driver``, the embeddings
client). This closes H4 (2026-09-02 review): the API pod itself makes
the outbound LLM/embeddings request on the tenant's behalf, so an
unvalidated ``base_url`` was a direct SSRF primitive against the pod's
own network, including cloud metadata endpoints — and the first 300
bytes of any non-2xx response used to come back in the error, which
was enough to read metadata credentials back out through the API.

A tenant-supplied URL must be ``https://``, must not embed userinfo
(``user:pass@host``), must not carry a query string or fragment (a
trailing ``?`` lets a naive ``f"{base_url}/chat/completions"`` join
swallow the appended path into the query, redirecting the request back
onto the base URL alone — the drivers now join with
``urllib.parse.urljoin`` instead, which cannot be steered this way
regardless), and its host must not be — nor resolve to — a loopback,
link-local, RFC1918/ULA, multicast, or unspecified address, nor a
known cloud metadata host (``169.254.169.254``,
``metadata.google.internal``, ``100.100.100.200``), nor
``localhost``/``*.localhost``/``*.internal``. A rejected write gets a
422 naming which field and why (never upstream response text); a
value that somehow reaches construction time invalid (e.g. written
before this check existed) is treated as unconfigured rather than
used.

Operator-controlled values — an explicit ``--config`` YAML file, the
process's own ``D3BS_LLM_BASE_URL``/``D3BS_PLATFORM_EMBED_BASE_URL``
env vars, or a self-hosted ``d3bs web`` operator's own keyring entry —
are exempt from the loopback/private-address checks (an operator
already has host access; pointing at their own local Ollama or an
internal GitLab is not a privilege escalation for them). This
exemption is threaded explicitly through the code
(``trusted_operator_config=True`` / ``LLMConfig._trusted_operator``,
never inferred from the URL itself) — a tenant's stored credential is
never exempt, however it is set.

Two env vars widen what a **deployment** (not a tenant — these are
process-level, a tenant cannot set them through any API) allows:

- ``D3BS_EGRESS_ALLOW_HTTP=1`` — allow ``http://`` (still subject to
  every other check).
- ``D3BS_EGRESS_ALLOW_HOSTS=host1,host2`` — comma-separated hostnames
  or IP literals that skip every check (scheme included). This is the
  actual "run against my own local Ollama from a hosted worker" knob,
  e.g. ``D3BS_EGRESS_ALLOW_HOSTS=127.0.0.1,localhost``.

The workflow engine's generic ``http.fetch``/``http.request`` actions
(Phase 5, PR 5.3 — ``core/workflow/builtin_actions.py``) apply this same
policy to every request they make, not just base URLs: the initial
``url`` argument AND every redirect ``Location`` the target sends back
are each validated through ``validate_outbound_url`` before that hop's
request goes out, untrusted (never ``trusted_operator_config=True`` — a
workflow document's ``url`` is tenant-controlled). ``Authorization`` is
dropped across a cross-host redirect, and ``assert_resolved_ip_allowed``
runs a second time immediately before each hop's request — see
``docs/threat-model.md`` §3.7 for the full breakdown, including
``shell.run`` (sandbox-only, never the host) and ``mcp.call`` (only ever
reaches an operator-configured ``DevflowConfig.mcp_servers`` entry, never
one a workflow document can define itself).

**Not built here — Phase 2 scope:** this validates the hostname's
*current* DNS answer at write time and again at construction time,
which narrows but does not close a DNS-rebinding window (the resolved
address could change between validation and the actual request). A
connect-time IP pin (resolve once, hand the HTTP client the literal
IP, verify TLS against the original hostname) closes that gap;
``core.urlpolicy.assert_resolved_ip_allowed`` is the seam it will call.
Construction-time validation also does not yet reach the GitHub/
GitLab/Jira provider clients themselves (``core/providers/*.py``) —
only their write path (the connectors above) is covered today; see the
PR that introduced this section for the exact reason (a shared
construction factory used by both the trusted self-hosted CLI path and
the untrusted per-tenant path, with no existing seam to distinguish
them without changing files outside this PR's scope).

## Webhook ingress

`POST /webhooks/{provider}/{tenant_token}` (`github`, `gitlab`, `jira`)
authenticates by the URL token, not an API key, so the ingress path
gets its own hardening on top of the shared credential-store and
tenant-status checks:

- **Body size**: capped at 2 MB (`D3BS_WEBHOOK_MAX_BODY_BYTES`) by a
  global middleware in `api/app.py`, enforced before any handler reads
  a byte — from `Content-Length` up front, and by counting bytes as
  they arrive for chunked/lying requests. `/api/*` gets a separate,
  larger default (4 MB, `D3BS_MAX_BODY_BYTES`).
- **Order of operations**: resolve tenant by URL token → check
  `status='active'` → check the per-token rate limit → resolve the
  provider secret (unaudited) → verify the signature/token → **only
  then** write the one audit row for this route, and read/parse the
  body's JSON.
- **Rate limiting**: failed signature attempts increment an in-memory,
  per-token counter (`D3BS_WEBHOOK_RATE_LIMIT`, default 30/min,
  `D3BS_WEBHOOK_RATE_LIMIT_WINDOW_SECONDS` default 60) → 429 once
  tripped. Per-process only — a fleet of API pods each enforce this
  independently, so the effective ceiling scales with pod count.
- **Replay/idempotency**: the queue's dedup key is
  `sha256(raw_body):{workflow_name}`, not the provider's delivery-id
  header — GitHub's and Jira's HMAC covers only the body and GitLab's
  token covers nothing at all, so a captured valid delivery replayed
  with a fresh header value used to create a new run every time. The
  header is now stored as advisory metadata on the queued event only.
  Jira additionally carries a signed `timestamp` in the body; deliveries
  older than `D3BS_JIRA_WEBHOOK_MAX_AGE_SECONDS` (default 300s) are
  rejected as stale. GitHub and GitLab send nothing equivalent the
  signature covers — not implemented for those two, documented here
  instead.
- **Default tenant**: the seeded `default` tenant is created
  `status='suspended'` with a random `webhook_token` generated at
  `init_pg` time (previously: active, with the fixed, public token
  `'default-local'` — a valid webhook URL anyone reading this repo
  already knew, live in every fresh hosted DB). A DB seeded before this
  fix has its `default` tenant rotated + suspended the same way,
  idempotently, on the next `init_pg`. Run `d3bs tenant activate
  default` to use it for local dogfood, or `d3bs tenant create` a real
  tenant instead.

## Schedules

The `schedule` trigger (PR 5.2, plan §3 item 6): `trigger: {type:
schedule, cron: "0 9 * * mon-fri", timezone: "America/New_York"}`.
No `croniter` dependency (`uv.lock` is frozen) — `core/workflow/cron.py`
is an in-house standard 5-field parser (`*`, lists, ranges, steps,
month/day names, `@hourly|@daily|@weekly|@monthly`, Vixie
dom/dow OR-semantics) plus a DST-safe `next_after`.

- **The binding is a store row**, not hosted-only raw SQL like
  `webhook_bindings`: `workflow_schedules` (`tenant_id, workflow_name,
  cron, timezone, next_fire_at, last_fired_at, last_run_id, enabled,
  updated_at`, `PRIMARY KEY (tenant_id, workflow_name)`) is on the
  `WorkflowStore` Protocol (`sync_schedule` / `get_schedule` /
  `list_schedules` / `delete_schedule` / `claim_due_schedules` /
  `mark_schedule_run`), implemented identically by `d3bs web`'s SQLite
  backend (`workflow_schedules`, schema v9) and this backend's Postgres
  one (migration `0009_workflow_schedules`) — the self-hosted
  `WakeScheduler` and the hosted `HostedWorker` both fire schedules
  through the exact same store surface, just against different rows.
  `PUT /api/workflows/{name}` syncs the binding whenever the trigger is
  `schedule` (and deletes it otherwise); `DELETE /api/workflows/{name}`
  cascades via `store.delete_workflow` itself, not a separate call.
  `GET /api/workflows/{name}` echoes `schedule: {cron, timezone,
  next_fire_at, last_fired_at, last_run_id} | null`; `GET
  /api/schedules` lists every binding for the caller's tenant (the
  unscoped root store sees every tenant — the worker's claim loop).
- **The claim CAS**: read due, enabled rows (`next_fire_at <= now()`),
  then per row — in Python, since the next fire time depends on THAT
  row's own cron/timezone —

  ```sql
  UPDATE workflow_schedules
  SET next_fire_at = $new_next_fire_at, last_fired_at = $now, updated_at = $now
  WHERE tenant_id = $tenant_id AND workflow_name = $workflow_name
    AND next_fire_at = $value_just_read
  RETURNING *
  ```

  A concurrent claimer that read the same row loses this CAS (0 rows,
  `RETURNING` empty) instead of double-firing — proven under REAL
  concurrent tasks in `tests/integration/test_pg_store.py::
  test_claim_due_schedules_concurrent_claimers_exactly_one_wins`
  (10 racing `claim_due_schedules` calls against one due row: exactly
  one winner). SQLite has no concurrent connections to race, but runs
  the identical CAS shape (`store.py`'s single global lock makes the
  "loser sees 0 rows" branch structurally unreachable there, not
  skipped).
- **Misfire policy**: the CAS recomputes `next_fire_at` from `now()`,
  never from the missed occurrence — a schedule that was due hours or
  days ago (the process was down, or capacity was full) still fires
  exactly ONCE when finally claimed, and reschedules from the moment
  it fires, not a backlog of every period it missed. No catch-up
  storm, ever.
- **`HostedWorker.tick`**: claims due schedules AFTER its event/run
  claiming, bounded by whatever capacity (`free`) those left — an
  over-capacity worker just leaves excess due schedules unclaimed
  (their `next_fire_at` untouched) for a later tick or another worker,
  never double-fires them. Per claimed row: resolve the tenant-scoped
  stored document, the SAME managed-quota admission gate
  `POST .../trigger` uses (`BillingService.managed_admission_error`) —
  refused admission logs `worker.schedule_deferred` and skips creating
  a run THIS fire (the schedule stays `enabled`, fires again next
  time; it is never disabled by an admission refusal) — then
  `create_leased_run(..., start_parked=True)` (parked, unleased: it
  joins the ordinary `claim_due_runs` pool rather than being driven
  immediately by the firing worker) and `mark_schedule_run`. Counter:
  `d3bs_schedule_fires_total`.
- **Multi-worker**: any number of `d3bs worker` processes can claim
  schedules concurrently — the CAS above is the only coordination
  needed; there is no separate lock or leader election for firing.

## OpenAPI / Swagger

`docs_url`/`redoc_url`/`openapi_url` are all `None` under `d3bs serve`
— the full route/schema map is real reconnaissance value to an
anonymous caller against a multi-tenant hosted instance. `d3bs web`
keeps them on (default FastAPI paths): it's single-tenant, loopback-
bound by default, and the docs are useful during local development —
turning them off there would be a surprising regression for the
audience that actually uses them.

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
- **Enforcement is admission control**: manual triggers, `POST
  /runs/{id}/resume` (`force` does not bypass it), and builder/copilot
  calls that would run managed answer **402** with the reset date while
  the quota is spent; webhook-dispatched runs are created but
  **parked** with `wake_at` = the next period start (`status_reason`
  "managed quota exhausted; resumes <date>") and the workers'
  claim-due loop re-checks and drives them when quota replenishes;
  in-flight runs finish (their own limits bound them); managed
  embedding calls skip softly (`embedded: false`, lexical search)
  rather than erroring. The worker independently re-checks admission on
  **every** drive of an `llm_managed` run, not only ones already parked
  for quota — the endpoint check and the worker check are two
  independent gates on the same rule, so a run admitted at
  trigger/resume time but exhausted by the time a worker actually
  claims it still parks instead of driving.
- **Partial billing on disconnect**: a builder/copilot streaming turn
  cancelled mid-flight (client disconnect, server timeout) is still
  billed for whatever the driver had accumulated before cancellation —
  the `usage_events` row is written with `partial=true` rather than
  silently dropped.

Known limitations: managed attribution is run-scoped at runtime build
(an action-only managed run bills zero; a run is never split
BYO/managed); a turn that fails outright (an HTTP error, not a
disconnect) still reports no `token_usage` and stays unmetered —
partial billing only covers the client-disconnect/cancellation case
above; the SDK driver additionally has no incremental usage signal to
feed a cancelled turn's partial billing (only the OpenAI-compatible
driver does); with no platform env set, a credless tenant falls
through to the driver's process-env key chain unflagged — keep
`OPENAI_API_KEY`/`D3BS_API_KEY` out of worker environments
(operational check in the release walkthrough).

## Agents + AI builder in serve mode

Stored agents are tenant-scoped rows (`PRIMARY KEY (tenant_id, name)`)
edited through `/api/agents`; the engine's resolver consults the
tenant's rows first, so a customized `ci_failure_analyst` applies only
to that tenant's runs. The AI builder and canvas copilot
(`/api/builder/{plan,generate,instructions,chat}`) resolve the
tenant's own `llm.*` credential (audited, accessor `serve:builder`)
with the platform-managed fallback when none is stored, and meter as
`builder.llm_complete` events. The driver built from that credential is
always one of the generic loop's plain-HTTP adapters
(`openai-compatible` or `anthropic-messages`, PR 3.4) — the Claude Code
SDK harness (`claude-code`/`anthropic`) never runs in serve mode; see
`tenant_runtime.py`'s guard and docs/adr/0003-driver-convergence.md.
Coverage:
`tests/integration/test_api_builder_pg.py` (grounding isolation,
audit, generated-doc lifecycle) +
`tests/integration/test_api_agents_pg.py` (CRUD isolation).

## Environment references in stored documents

Hosted stored documents may not read the server process environment:
`${VAR}` is rejected (422) — it would let any tenant exfiltrate e.g.
`D3BS_MASTER_KEY`. Use `${secret:KEY}` instead — a reference to the
tenant credential store, checked for existence at PUT/trigger time
(audited) but resolved to its actual value only at **action-bind
time**, inside the engine, immediately before the action that
references it runs. A reference may only appear inside a node's
`with:` (action arguments); the same syntax anywhere else in the
document — agent `inputs:`, `description`, an edge `if:`, the trigger
map — is a load-time validation error, because those are the places a
resolved value could reach an agent's system prompt, a condition
evaluation, or a trigger input before the resolver ever runs.

**PR 3.3 / decision #4 (sigil collapse):** the preferred spelling is now
a document-level `secrets:` block —
`secrets: {GITLAB_TOKEN: {secret: gitlab_token}, API_HOST: {env: API_HOST}}`
— referenced as `$secrets.GITLAB_TOKEN` inside `with:`. It resolves
through the exact same bind-time path and carries the identical
placement restriction (`with:` only); `${secret:KEY}`/`${VAR}` keep
working, with a load-time deprecation warning when the document has no
`secrets:` block at all (`D3BS_CONDITIONS_STRICT=1` turns that, and the
condition-grammar fallback, into a load-time error instead — see
`docs/adr/0002-condition-language.md`).

The document itself is **never substituted**: `doc_json` (the run's
stored snapshot, returned by `GET /api/runs/{id}`) always keeps the
literal `${secret:KEY}` text, for the run's entire lifetime. The
resolved value lives only in the referencing action's in-memory
arguments for the duration of that one call — it is never written to
`doc_json`, node outputs, the action journal, or an SSE event.

**Backfill note:** runs created before this change (pre-dating
bind-time resolution) may still have a resolved secret VALUE embedded
in their `doc_json` snapshot, from the old textual-substitution design.
If you have long-lived pre-upgrade run rows you care about, treat any
credential referenced by one as exposed and rotate it — this is a
one-time cleanup, not an ongoing concern for runs created after the
upgrade.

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

## Schema migrations

The Postgres schema is versioned: numbered modules under
`hosted/migrations/` (`_0001_baseline`, `_0002_key_rotation`,
`_0003_run_cancel`, `_0004_owner_epoch_edge_fires`,
`_0005_tenant_limits`, `_0006_claim_cap_index`,
`_0007_drop_edge_fires_json`, `_0008_workflow_revisions`,
`_0009_workflow_schedules`, ...), each applying one migration inside
its own transaction, tracked in `schema_migrations (version, name,
applied_at)`. `0001_baseline` creates the full schema for a fresh
database; an existing database from before this framework (no
`schema_migrations` rows, but its tables already exist) is
bootstrapped straight to version 1 without re-running that DDL —
`hosted/pg.py`'s module docstring has the full detection rule. New
schema changes always ship as a NEW numbered module; nothing already
applied to a real database is ever edited in place. `0007` is a
worked example of that rule in the other direction — dropping a
column: `0004` replaced `workflow_runs.edge_fires_json` (a
denormalized JSON map) with the `edge_fires` table (one row per fired
edge) but kept the column, unwritten, for a few releases; `0007` drops
it (numbered past `0005`/`0006` — two other concurrent worktree
agents' migrations landed first). `DROP COLUMN` is metadata-only in
Postgres — cheap even on a large table. `0008` (PR 5.5, workflow
document revisions) is the "new table + backfill of pre-existing rows"
worked example: it adds `workflows.rev` and the `workflow_revisions`
history table, then backfills a synthetic rev-1 row (`created_by =
'migration'`) for every `workflows` row that already existed — a
document saved before this migration ships does not suddenly report
"no history". `0009` (PR 5.2, the `schedule` trigger's binding table)
renumbered around `0008` at rebase, the same concurrent-worktree-agent
rule as `0007` — see that migration's own module docstring.

`d3bs serve` and `d3bs worker` auto-apply pending migrations at boot
(`D3BS_AUTO_MIGRATE=1` by default). Set `D3BS_AUTO_MIGRATE=0` to
require an explicit migration step first — with it unset/`1`, both
commands apply pending migrations themselves; with it `0`, they
refuse to start if any are pending instead of silently altering the
schema on the way up. Either way:

- `d3bs db status --db-url ...` — lists applied and pending
  migrations.
- `d3bs db migrate --db-url ...` — applies pending migrations and
  exits; safe to run any time, including with `D3BS_AUTO_MIGRATE=1`
  (a no-op if nothing is pending).

Two processes racing migrations against the same fresh database use a
non-blocking, polled advisory lock (not a blocking one) specifically
because a blocking lock request enters Postgres's own lock-wait graph
and can be swept into a deadlock alongside the DDL locks the winning
session holds — see `hosted/pg.py`'s module docstring for the full
analysis; `tests/integration/test_pg_migrations.py` asserts this with
concurrent `init_pg` calls as a permanent regression guard.

`init_pg` also fast-paths the far more common boot: a `d3bs worker` or
`serve` process joining a database another process already brought up
to date. A plain, lock-free read of `schema_migrations` that finds
every migration already applied skips the advisory lock (and the
pgvector ALTER, which is itself now a no-op read once its columns
exist) entirely, so a worker starting into an already-migrated,
already-busy database never asks Postgres for a table-level exclusive
lock — see `hosted/pg.py`'s module docstring ("Worker-joins-a-busy-
database contention") and
`tests/integration/test_init_pg_contention.py` for the regression
test and the contention this closes.

The `pgvector` extension stays outside the versioned migrations
(applied, best-effort, on every boot) — it's genuinely
environment-conditional (present or not), not a step in a fixed
schema history.

## Backups, restore, and key loss

What to back up for hosted mode, and why each piece is load-bearing:

- **The Postgres database.** Everything durable lives here: runs,
  executions, the action journal, workflows, agents, tenants, API
  keys, and the Fernet-encrypted `tenant_credentials`. A logical dump
  is enough for a single-node deployment:

  ```
  pg_dump "$D3BS_DATABASE_URL" --format=custom --file=d3bs-$(date +%F).dump
  ```

  Restore with `pg_restore --create --clean -d postgres
  d3bs-<date>.dump` against an empty target, then run `d3bs db migrate
  --db-url ...` if the dump predates a migration that's since shipped.
- **Every key ever in `D3BS_MASTER_KEYS`, not just the current one.**
  `tenant_credentials.ciphertext` is only as restorable as the key
  that encrypted it. Back the keys up somewhere OTHER than the
  Postgres dump (a secrets manager, an offline vault) — losing a key
  that's still encrypting live rows makes those specific credentials
  permanently unreadable (the process, not a bug: there is no
  recovery path around Fernet by design). This is why the rotation
  runbook above says drop an old key only after `reencrypt` confirms
  nothing is under it anymore.
- **Sandbox run roots and the clone cache are disposable** — never
  back these up. They're scratch state (`$D3BS_TENANT_RUN_ROOT`,
  the clone cache directory); a fresh worker rebuilds what it needs
  from the provider on demand.

Self-hosted `d3bs web` (SQLite) has a different, simpler shape — there
is no Fernet layer or `D3BS_MASTER_KEYS` there at all; credentials go
through the OS keyring, not `tenant_credentials`. See
docs/deployment.md's backup paragraph for what to back up in that
mode.

## Known limitations (v0)

- **Claude Code (SDK) harness BYO keys**: the SDK harness reads its
  key from the process environment, which cannot carry per-tenant
  values — `llm.provider` `claude-code`/`anthropic` (its alias) is
  refused at `cred-set` and again, belt-and-braces, at run-build time
  (`tenant_runtime.py`, `CLAUDE_CODE_PROVIDER_ALIASES` — see
  ARCHITECTURE.md Sec.6 and docs/adr/0003-driver-convergence.md). The
  generic loop's two plain-HTTP drivers — `openai-compatible` and
  `anthropic-messages` (PR 3.4) — take their key per instance and are
  the hosted BYO path; `anthropic-messages` is a first-class BYO option
  for a tenant on Anthropic's own API, not just a workaround. Workaround
  for a tenant that specifically wants the SDK harness: a dedicated
  worker process per tenant.
- Serve-mode scrubbing is two-layer and neither layer is total. The
  worker scrubs at write time with the tenant's known literals (the
  primary defense — it resolves the credentials), and the API read path
  re-scrubs with a short-lived per-tenant known-literal redactor built
  from the credential store (`api/runs.py::_redactor_for`), covering
  `/runs`, `/runs/{id}`, `/executions`, `/channels` and both SSE snapshot
  frames. What is NOT covered: a third-party secret the platform never
  stored is matched by regex only, and SSE *log* frames rely on the
  write-time scrub alone (re-scrubbing every log frame per subscriber was
  judged too costly for the hot path).
- The double-driver window is now fenced by owner-epoch, not merely
  narrowed: a worker stalled longer than lease+grace is reaped and its
  run reclaimed by another worker's `resume()` (a fresh `acquire_run`
  CAS, bumping `owner_epoch`); on waking, the stalled worker MAY still
  complete one more node's WORK before its next failed heartbeat
  cancels it, but that node's completion WRITE — `complete_execution`,
  carrying the epoch it originally acquired — is rejected at the store
  (`StaleOwnerError`) because the epoch has moved on. The stalled
  worker cancels its remaining tasks and stops without writing anything
  further; the new owner drives to a terminal status on its own,
  current epoch. A non-idempotent action can still run twice in the
  narrow window between the reclaim and the stalled worker's next
  heartbeat check noticing (the ACTION's side effect already happened
  before the write was attempted — the fence is on the store write, not
  on preventing the action from running again at all), same as any
  non-idempotent action re-run after a crash; task-per-run sandboxing
  (docs/sandbox-decision.md) closes that fully. See ARCHITECTURE.md §4
  for the full owner-epoch invariant. (Phase0-0.3 removed a *separate*
  window this used to share a name with — a webhook run driven inside
  the queue claim, re-dispatched as a brand-new run every claim lease
  period; see "Dispatch" below. What remains is only the ordinary
  run-lease stall, same as a resumed run's.)
- A queue-event redelivery landing between "run created + leased" and
  "event acked" (a crash inside that narrow window, not a stalled
  drive) can still produce a genuine duplicate run — bounded by the
  same at-least-once tradeoff every step of this pipeline makes, not
  eliminated by this PR. It is rare (one specific statement's failure
  window, not a run's entire duration) and self-heals: the orphaned
  leased-but-unacked-for row expires its own lease and becomes
  claimable normally.
- Global agent concurrency = workers × per-worker `--concurrency`.

## Observability: tracing, metrics, rate limiting, tenant caps

**Tracing (OpenTelemetry).** `core/telemetry.py` is a facade — `span()`,
`counter()`, `histogram()` — that is a genuine no-op unless BOTH
`D3BS_OTEL_ENABLED=1` AND the `d3bs[otel]` extra
(`opentelemetry-sdk` + `opentelemetry-exporter-otlp`, on top of the
always-present `opentelemetry-api`) is installed; the exporter target
is the standard `OTEL_EXPORTER_OTLP_ENDPOINT` env var, and the resource
`service.name` is `d3bs-<mode>` from `D3BS_OTEL_SERVICE_MODE` (set this
per process — e.g. `serve`, `worker` — there is no automatic detection).
Spans: `d3bs.run` (one per `execute()`/`resume()` drive: `run_id`,
`workflow`, `tenant_id`, `mode`, and the resulting `status` set once the
drive returns), `d3bs.node` (one per node execution task: `node_id`,
`kind`, `attempt`, `status`), `d3bs.llm.request` (one per LLM call:
`provider`, `model`). When a span is active, `core/log.py`'s
`log_event` threads `trace_id`/`span_id` into the structured log record
automatically. Neither `opentelemetry` nor `prometheus_client` (below)
is ever imported at module level outside `core/telemetry.py` itself —
the rest of the codebase only calls the facade.

**Metrics (`GET /metrics`).** Prometheus text exposition format via
`prometheus_client` (the `d3bs[metrics]` extra) — 501 with a clear body
if that extra isn't installed. Counters `d3bs_runs_total{mode,status}`,
`d3bs_node_executions_total{kind,status}`, `d3bs_llm_requests_total
{provider}`, `d3bs_rate_limited_total{scope}`,
`d3bs_tenant_cap_deferrals_total`; gauges `d3bs_active_runs` (this
process's own in-flight drives — always 0 on a `serve` API pod, which
never drives runs itself), `d3bs_worker_active_drives` (set by `d3bs
worker` on every tick, but NOT scrapable today — the worker process
runs no HTTP server, and gauges are Prometheus-only in
`core/telemetry.py`'s facade, never mirrored to OTel; recorded anyway
so a future worker-side `/metrics` has nothing left to wire up);
histograms `d3bs_node_duration_seconds`,
`d3bs_llm_request_seconds`. `d3bs_webhook_deliveries_total{provider,
outcome}` is in the catalog but not yet wired into the webhook route.
Bearer-protected by the SAME auth as `/api/*` (a tenant API key in
`serve` mode, the file token in `d3bs web`) unless
`D3BS_METRICS_PUBLIC=1`, for a scraper on a private network with no
credential to hand it.

**Rate limiting.** `api/ratelimit.py`'s `RateLimitMiddleware` wraps
every `/api/*` route with an in-process token bucket, keyed by a hash
of the caller's `Authorization` header (NOT a verified `Principal` —
re-verifying in ASGI middleware, ahead of FastAPI's dependency
injection, would double-authenticate every request against Postgres;
see that module's docstring for the tradeoff this accepts). Default
600 requests/min sustained, burst 120; `/api/builder/*` and
`/api/workflows/*/trigger` (LLM-backed / side-effecting) get a
separate, tighter bucket at 60/min, burst 20. A rejected request gets
`429` with a `Retry-After` header and increments
`d3bs_rate_limited_total{scope}`. **Per-process** — a fleet of `serve`
pods each enforce their own ceiling independently, so the effective
ceiling scales with pod count; closing that needs a shared counter
(Postgres/Redis), out of scope here. Knobs: `D3BS_RATE_LIMIT_ENABLED`
(default `1`), `D3BS_RATE_LIMIT_RPM` (600), `D3BS_RATE_LIMIT_BURST`
(120), `D3BS_RATE_LIMIT_BUILDER_RPM` (60), `D3BS_RATE_LIMIT_BUILDER_BURST`
(20). In `d3bs web` there is exactly one credential (the file token),
so the whole mechanism is effectively off.

**Per-tenant worker concurrency cap.** `tenants.max_concurrent_runs`
(migration `_0005_tenant_limits` — see that file's docstring for a
numbering caveat around PR "4.6"'s own migration) caps how many runs a
tenant may have `running` at once, across the whole worker fleet.
`NULL` (the default for every tenant) falls back to the process-wide
`D3BS_TENANT_MAX_CONCURRENT_RUNS` (default 4) — this is deliberately
NOT the same convention as `managed_token_quota`'s NULL-is-unlimited;
an uncapped brand-new tenant on a shared worker pool is the wrong
default. Set per tenant with
`d3bs tenant quota-set <id> <tokens> --max-concurrent-runs N` (or
`--max-concurrent-runs none` to clear back to the default). Enforced in
`hosted/lease.py`'s `claim_due_runs`: a tenant already at its cap has
its OTHER due runs simply skipped that tick — they stay `parked` and
claimable, picked up as soon as one of the tenant's runs stops being
`running`. The check is a correlated subquery read moments before the
claim's own `FOR UPDATE SKIP LOCKED`, not one atomic statement, so a
**small overshoot under contention is possible and accepted** (documented
in `lease.py`'s `_TENANT_AT_CAP_SQL`) — the worker's own global
`--concurrency` bound is unaffected and still the hard ceiling on any
one worker process. `d3bs_tenant_cap_deferrals_total` counts due rows
skipped this way (best-effort, sampled once per worker tick, not a
transactionally-consistent count).

**Workflow revision retention.** `D3BS_WORKFLOW_REVISIONS_KEEP`
(default 200, floor 1) caps how many `workflow_revisions` rows are kept
per workflow document — `put_workflow` prunes to the newest N after
every revision it appends (a layout-only save or a no-op re-PUT never
triggers a prune, since neither appends). Read fresh on each call, so
it can be overridden per-process without a restart-sensitive cache.
Same knob, same behavior, on both backends (`core/workflow/store.py`
for `d3bs web`, `hosted/store.py` for `serve`/`worker`).

## Cancelling a run

`POST /api/runs/{id}/cancel` (tenant-scoped, same 404-across-tenants
boundary as every other run endpoint) sets a durable `cancel_requested`
flag on the run row. A **parked** run has no worker driving it, so the
same statement that sets the flag also performs the terminal transition
— 200 `{status: "cancelled"}`, immediately, no worker involved. A
**running** run only gets the flag set (202 `{status:
"cancel_requested"}`); the worker currently holding its lease notices
on its own heartbeat cadence — the heartbeat loop polls
`cancel_requested` in one batch query for every run it still holds
after renewing leases, and cancels the local drive task the same way an
ordinary lease loss does. The engine's `CancelledError` handler
re-reads the same flag to tell a genuine cancel request apart from an
unrelated cancellation (lease loss, heartbeat fail-stop) and writes
terminal status `cancelled` only for the former — a fenced/lease-lost
driver still leaves the row exactly as before (resumable by whoever
claims it next). Cancelling in-flight cancels the node tasks, marks any
action journal row left `pending` `failed` (reason `cancelled`), tears
down the workspace, and clears the lease on the way out (the ordinary
`release_run` path). A cancelled run is terminal: `request_resume`
409s on it, the scheduler/claim loops never pick it up again, and usage
already recorded against it is still counted. A terminal run 409s on a
second cancel request. The console's own **Cancel** button is a
follow-up, not part of this PR.

## Human/approval nodes in serve mode (PR 5.1)

Serve mode never drives in-process (see "Dispatch" below), so
`POST /api/runs/{id}/input` never calls `engine.resume` directly the
way web mode's `spawn_run_task(engine.resume(run_id))` does. Instead,
after `PostgresWorkflowStore.submit_node_input` durably merges the
decision into the waiting `human` node's row (unfenced, tenant-scoped
by the caller's own run lookup), the endpoint calls
`request_resume(run_id, force=False)` — the same admission-gated path
`POST /runs/{id}/resume` uses (M5's managed-quota re-check applies
identically here: a parked run nudged back onto the platform credential
re-checks quota at input time, not only at trigger time). A worker's
claim loop then picks the row up like any other resume-requested run
and drives the completion. The response is `202
{run_id, node_id, status: "resume_requested"}` rather than web mode's
`"resuming"` — there is no local task to report as already running.

## Dispatch: the run is the durable unit, not the event

A claimed `webhook.trigger` event used to be driven to completion
*inside* the queue claim, with the event acked only afterward. Nothing
ever renewed `queue_events.claim_expires_at` while that drive was in
flight, so an agent node slower than the claim lease got re-claimed —
by any worker, including the same one — and re-dispatched as a **new**
run, repeating every lease period until the first ack finally landed.

Fixed: `hosted.dispatch.dispatch_event` now creates the run **already
parked-and-leased to itself** (`PostgresWorkflowStore.create_run`'s
`start_parked`/`lease_owner`/`lease_expires_at` kwargs — one INSERT,
not a create-then-stamp pair a crash could land inside), records the
run id on the queue event, and **acks it — all before driving**. Only
then does it call `engine.resume()` on that parked-at-start row, the
same call path (and lease-loss cancellation, via the worker's
`_active` registration and heartbeat) used to drive any other claimed
run. Nothing in this pipeline drives while holding an unrenewed queue
claim anymore — the claim's whole job is done in a handful of
statements before the (possibly long) drive even starts.

If an already-acked event somehow comes back for redelivery (its
`run_id` is set — `nack` itself refuses to reopen a 'done' row, so
this is only reachable if something else does), `dispatch_event` does
not create a second run: it adopts the existing one, nudging it back
to claimable if it is parked or orphaned (see below), and re-acks. Per
tenant idempotency (`UNIQUE (tenant_id, event_id)`) is a separate
mechanism and is unaffected.

The API's synchronous trigger endpoint (`POST
/api/workflows/{name}/trigger` in serve mode) had the same two-statement
shape (`start_run` then a separate `make_claimable`) with the same
crash window; it now creates the run `parked, wake_at=now()` in the
one insert too.

**Orphan recovery (H11).** A run row is never `running` (or
parked-and-about-to-run) without a lease for longer than one INSERT —
closed at the source above. As a second line of defense (a worker
alive-but-crashing mid-drive can still leave a run `running` with its
lease cleared by `release_run` before it re-parks or finalizes), the
reaper additionally sweeps `status='running' AND lease_expires_at IS
NULL`, aged past grace via `updated_at` (there is no lease timestamp to
check in that case). `POST /runs/{id}/resume` → `request_resume` now
matches this same orphan condition, not just `status='parked'`, and
reports truthfully whether it changed anything — it used to return 202
while updating zero rows for exactly this state.

**Poison claims (M14).** A claimed row already at its attempts budget
is excluded from the reclaim predicate (`AND attempts < max_attempts`)
instead of being handed out forever once its claim expires; a sweep
(`dead_letter_exhausted`, run every tick) moves such rows to `dead`,
mirroring `nack`'s own dead-lettering.

**Heartbeat fail-stop (H9).** The heartbeat loop used to have no
try/except at all — one transient `asyncpg` error killed the task
silently, and the worker kept driving with leases nobody was renewing
until every run it held was reaped out from under it. It now retries
transient failures, and after 3 consecutive failures cancels every
active drive (the same path as an ordinary lease loss), marks the
worker unhealthy, and raises — `run_forever` observes that (via
`asyncio.wait` on the heartbeat task alongside the tick sleep, not a
bare `asyncio.sleep`) and propagates the failure so a process
supervisor restarts a clean worker instead of babysitting one that
silently stopped protecting its runs.

## Execution topology

Workers tick (default 5s): reap expired leases (+ orphan sweep) →
dead-letter exhausted queue claims → claim queue events (webhook
triggers → dispatch: create + lease + ack, THEN drive) → claim due
runs (elapsed timers + resume requests; resume intent rides the claim
and is consumed by it). Leases (60s default) renew via batched
heartbeats (15s, fail-stop after 3 consecutive failures); a failed
renewal cancels the local drive — another worker owns the run now. Run
events fan out over Postgres LISTEN/NOTIFY into every serve instance's
SSE bus (payloads scrubbed with the tenant's redactor before publish;
>7.5KB slimmed with `truncated: true` — the SSE snapshot-on-connect
reconciles).

## Adapter mappings (documented, not built)

| Local (verified) | Cloud adapter |
| --- | --- |
| `PostgresWorkQueue` (SKIP LOCKED, visible_at, attempts) | SQS: SendMessage / ReceiveMessage / DeleteMessage / ChangeMessageVisibility, DLQ redrive |
| `PostgresCredentialStore` (Fernet + `D3BS_MASTER_KEY`) | Secrets Manager + KMS envelope; the audit table maps to CloudTrail data events |
| LISTEN/NOTIFY relay | Redis pub/sub or SNS fan-out |
| Postgres itself | RDS |

## Exit criterion (verified 2026-08-26; Phase 2 durability section added 2026-09-03)

`scripts/phase5_exit.py` (also `tests/e2e/test_phase5_exit.py`,
nightly): two tenants provisioned via the admin CLI, **1 serve + 2 real
worker processes** on a scratch database, then the C1-C6 checks —
same-named tenant-scoped workflows; 8 interleaved HMAC-signed webhook
deliveries; the dedup matrix (intra-tenant duplicate 409, the same
delivery id running once per tenant, cross-signed 401, missing-secret
401 with an audited miss and no HMAC computed); all runs done with both
workers in the claim history; **zero audit rows pairing a tenant with
another tenant's run** and every recorded provider call using its own
tenant's sentinel token; exactly-one-attempt queue accounting; two
concurrent resumes producing exactly one drive; cross-tenant 404s
everywhere; scoped stats; and worker-driven SSE frames arriving through
the relay with no sentinel token in the raw bytes.

A third tenant (`kappa`) and a second, dedicated pair of workers
then pin the Phase 2 exit criteria — the Phase 0 fixes for C3/H8/H9 —
at the real-process level (`--skip-phase2` opts out for a quick local
pass; the nightly job and the pytest wrapper always run it):

- **C3 (lease outlive):** a webhook-triggered run whose agent node
  runs for ~3x the queue/run lease still dispatches exactly once — the
  queue event is acked, with its `run_id`, before the run finishes
  (observed live: acked `done` while the run itself is still
  `running`), so it can never be re-claimed and re-driven as a
  duplicate.
- **H8 (mid-fan-out SIGKILL):** `A->{B,C}`, B fast, C a deliberately
  slow agent turn; the worker driving C is SIGKILLed while C is
  in-flight and B has already completed, a replacement worker takes
  over, and the run completes `done` with D and E (B's and C's
  respective successors) each executed exactly once — C's own
  `node_executions` row reaches a terminal status exactly once too,
  proving the killed worker never got to write its completion. Where
  the `owner_epoch` column exists (PR 2.1), the check additionally
  asserts the epoch changed across the kill and reclaim.
- **H9 (heartbeat DB outage):** one worker's Postgres connections are
  starved via `pg_terminate_backend` (targeted with `application_name`,
  set per worker through the DSN) for longer than 3 heartbeat
  intervals; the worker fail-stops (non-zero exit) within the grace
  window, the run it was driving is reaped and completed by the other
  worker exactly once, and the harness's own supervisor restarts a
  worker so the pool is back to 2.

The C3/H8/H9 nodes reach their delay purely through `scripts/fake_llm.py`
(a `delay_marker`/`delay_seconds` hook on the fake OpenAI-compatible
endpoint) — no product-code change was needed to make a node run far
longer than a lease.

**Adaptation, stated honestly:** synthetic signed payloads + injected
recording provider fakes + the local `credential_access_audit` table
stand in for real Jira/GitLab traffic and AWS Secrets Manager access
auditing. The mechanics of Iter-2 are proven on the local substrate;
cloud-service isolation is not claimed. The Phase 2 section's SIGKILL
and connection-starvation are real (an actual OS process kill, an
actual Postgres `pg_terminate_backend`), not simulated.

## Legacy daemon

`d3bs daemon` (webhook → WorkerPool → the legacy pipeline) remains
functional but deprecated; it was not tenant-ported. The hosted path
above is its successor.
