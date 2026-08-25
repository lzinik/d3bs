# d3bs hosted mode (Phase 5) — multi-tenant on Postgres

*Skeleton — grows through the Phase 5 PRs; finalized with the exit
harness (PR6).*

Hosted mode splits d3bs into stateless API instances and execution
workers over one Postgres:

```bash
d3bs serve  --db-url postgresql://…    # API + webhook ingress; drives nothing
```

```bash
d3bs worker --db-url postgresql://…    # claims runs + queue events (PR5)
```

`d3bs web` (SQLite, single-user, in-process engine) is unchanged — the
Phase 4 self-hosted contract. Internally it is tenant `"default"`
flowing through the same code paths.

## Tenancy model

- A **tenant** owns its runs, stored workflows, credentials, and
  webhook endpoint. Tables carry `tenant_id`; workflow names are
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
`llm.provider|model|api_key|base_url`, `webhook.<provider>.secret`.

**Every** `set`/`resolve`/`delete` — including misses — writes a row to
`credential_access_audit` (tenant, key, accessor, run_id when driving,
found). That table is the local stand-in for "audit Secrets Manager
access" in the Phase 5 exit criterion: the proof that each run resolved
only its own tenant's credentials.

Per-run runtimes (`tenant_runtime.py`) are built fresh for each drive —
deliberately not cached — so the audit trail is truthful per run.
Each tenant also gets isolated sandbox/cache roots
(`$D3BS_TENANT_RUN_ROOT/<tenant>/…`, 0700), closing the shared
clone-cache read surface.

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

## Known limitations (v0)

- **Anthropic BYO keys**: the claude SDK reads its key from the process
  environment, which cannot carry per-tenant values — `llm.provider`
  `anthropic` is refused at `cred-set`. The `openai-compatible` driver
  takes its key per instance and is the hosted BYO path. Workaround for
  anthropic tenants: a dedicated worker process per tenant.
- Serve-mode API scrubbing is pattern-only; per-tenant known-literal
  scrubbing happens where events originate (the worker, which resolves
  the credentials — PR5).
- Run liveness (`live` flag / resume 409) is lease-based and arrives
  with the worker (PR5); until then serve-mode resume records intent on
  the run row (`resume_requested_at`, `resume_force`).
