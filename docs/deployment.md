# d3bs deployment guide

d3bs runs in three shapes. This guide covers the two you deploy as a
server; the third (export packs) has no server to deploy — see
[`docs/export.md`](export.md).

| Mode | Process(es) | State | Who it's for |
| --- | --- | --- | --- |
| **`d3bs web`** | one process | SQLite | Self-hosted, single install. **The primary, recommended path.** |
| **`d3bs serve` + `d3bs worker`** | N+1 processes | Postgres | Multi-tenant hosted. **Private beta** — trusted tenants only; see [`docs/adr/0001-delivery-mode.md`](adr/0001-delivery-mode.md). |
| legacy `d3bs daemon` | one process | SQLite | The pre-platform ticket→MR pipeline behind webhooks. Frozen; see [`docs/legacy-pipeline.md`](legacy-pipeline.md). |

Both server modes are FastAPI/uvicorn processes with the same shape of
concerns (TLS termination, a reverse proxy, systemd or a container
orchestrator in front). Neither binds anything but `127.0.0.1` by
default — put a TLS-terminating reverse proxy (nginx / Caddy / Traefik
/ a cloud load balancer) in front before exposing either publicly, and
pass `--host 0.0.0.0` only once you understand you're doing that
yourself.

---

## `d3bs web` — self-hosted, single process

```bash
d3bs web
# → http://127.0.0.1:8787  (prints the API token on first run only)
```

One process runs the FastAPI app, the workflow engine, and the wake
scheduler in-process against a single SQLite file. It holds an flock
(`web.lock`) next to the database — a second instance on the same DB
refuses to start, and `d3bs workflow watch` must not run alongside it.

**State directory.** `${D3BS_STATE_DIR:-$XDG_STATE_HOME:-~/.local/state}/d3bs/`
holds `workflows.db` (the SQLite database — runs, executions, the
action journal, stored workflows and agents), `web_token` (the
bootstrap bearer token, mode 0600), and `web_tokens.sqlite3` (named
tokens, mode 0600). `--db <path>` overrides just the database file;
`D3BS_STATE_DIR` relocates all three together.

**Auth.** Two credential shapes, both bearer tokens:
- The **bootstrap token** is generated on first start and printed once;
  after that `d3bs web` prints only the token file's path — pass
  `--show-token` to have it echoed again, or read the file directly.
  Delete the file to rotate it.
- **Named, revocable tokens** (`d3bs token create <label>`) mint a
  `d3bsw_<id>_<secret>` value, printed once and never stored or shown
  again. `d3bs token list` shows labels and last-used timestamps (no
  secrets); `d3bs token revoke <id|label>` kills one immediately — no
  cache to invalidate, so a running server picks it up on its very
  next request. Same three operations over the API:
  `GET`/`POST /api/tokens`, `DELETE /api/tokens/{id}`.
- **No RBAC in v0** — any authenticated caller has full access. See
  [`docs/web.md`](web.md) for the full auth writeup.

**Flags** (`d3bs web --help` for the complete set): `--host` (default
`127.0.0.1`), `--port`/`D3BS_WEB_PORT` (default `8787`), `--db`,
`--config`, `--overrides`, `-v/--verbose`,
`--log-format`/`D3BS_LOG_FORMAT` (`text` or `json`).

**Backups.** Back up `$D3BS_STATE_DIR/d3bs/workflows.db` — a plain file
copy is a valid backup as long as you also copy the `-wal`/`-shm`
sidecar files (WAL mode), or stop `d3bs web` first so it checkpoints
and removes them. Also back up whatever holds your provider
credentials: they live in the OS keyring (`d3bs auth login`), which has
no separate export — re-running `d3bs auth login` on a fresh machine is
the restore path. **Never back up** the on-disk clone cache
(`D3BS_CACHE_ROOT`, default `~/.cache/d3bs`) or sandbox run
directories — both are scratch, rebuilt on demand. Schedule a weekly
`d3bs cache clean --older-than 30d --force` via cron to keep the clone
cache bounded; `d3bs cache status` shows current usage.

**Upgrade.** `d3bs --version` (or `GET /api/health`'s `version` field)
reports the installed package version. Pin the next install to a tag,
don't float `HEAD`:

```bash
# From a GitHub Release (once v0.2.0 or later exists — no SSH needed):
gh release download v0.2.0 -R lzinik/d3bs -p '*.whl'
pipx install --force "./d3bs-0.2.0-py3-none-any.whl[claude]"
# or, with SSH access:
pipx install --force "d3bs[claude] @ git+ssh://git@github.com/lzinik/d3bs@v0.2.0"
```

Read the `CHANGELOG.md` section for the version you're moving to for
anything needing operator action, then restart the process (`d3bs
web` migrates its SQLite schema in-process on start — no separate
step) and confirm the new version on `GET /api/health`. Rollback is
the same procedure with the previous tag.

**Metrics, health, logs.** `GET /api/health` is unauthenticated and
reports `{status, version, scheduler}`. `GET /metrics` (Prometheus text
format, needs the `d3bs[metrics]` extra — 501 otherwise) is
bearer-protected by the same token as `/api/*` unless
`D3BS_METRICS_PUBLIC=1`. `--log-format json` emits newline-delimited
JSON log records suitable for an aggregator; OpenTelemetry spans are a
genuine no-op unless both `D3BS_OTEL_ENABLED=1` and the `d3bs[otel]`
extra are installed (`OTEL_EXPORTER_OTLP_ENDPOINT` sets the export
target, `D3BS_OTEL_SERVICE_MODE` sets `service.name=d3bs-<mode>` — set
it per process, there's no auto-detection).

---

## `d3bs serve` + `d3bs worker` — hosted, multi-tenant (private beta)

```bash
d3bs serve  --db-url postgresql://…    # API + webhook ingress; drives nothing
d3bs worker --db-url postgresql://…    # claims runs + queue events; N instances
```

`serve` and `worker` are separate processes that share only Postgres —
API pods never execute a run, workers never serve HTTP. Both accept
`--db-url` or read `D3BS_DATABASE_URL`. This mode is currently a
**private beta**: offered to trusted tenants directly, not a self-serve
sign-up, until task-per-run compute isolation exists (see
[`docs/adr/0001-delivery-mode.md`](adr/0001-delivery-mode.md) and
`docs/sandbox-decision.md`). The Postgres backend, tenancy, billing,
and durability mechanics below are real and covered by the same CI as
everything else in this repo — the private-beta label is about *who
it's offered to*, not about missing functionality. Full detail on all
of this lives in [`docs/hosted.md`](hosted.md); this section is the
deployment-shaped summary.

**Topology.** Run one or more `serve` pods behind a load balancer for
the API/webhook surface, and a separate pool of `worker` processes
(each with its own `--concurrency`, default 4) that claim due runs and
queue events from Postgres. Neither process type needs to know about
the other beyond the shared DSN. `d3bs worker` flags: `--concurrency`,
`--tick-seconds` (default 5), `--lease-seconds` (default 60),
`--heartbeat-seconds` (default 15), `--grace-seconds` (default 15).
`d3bs serve` flags: `--host`, `--port`/`D3BS_SERVE_PORT` (default
`8788`), `--db-url`.

**Tenants.** `d3bs tenant create <name> --db-url ...` prints a
webhook token and first API key once; `key-issue`/`key-revoke`,
`cred-set`/`cred-list`/`cred-delete`, `activate`/`suspend`,
`webhook-url` manage the rest. Per-tenant credentials (Jira/GitHub/
GitLab/LLM/embeddings/webhook secrets) are Fernet-encrypted in
Postgres under `D3BS_MASTER_KEYS` (comma-separated, newest first;
`D3BS_MASTER_KEY` is the one-key form) — see hosted.md's key-rotation
runbook before you ever need it, and back these keys up somewhere
other than the Postgres dump.

**Migrations.** The schema is versioned (`hosted/migrations/`,
tracked in `schema_migrations`). `D3BS_AUTO_MIGRATE=1` (default) makes
`serve`/`worker` apply pending migrations at boot; set it to `0` to
require an explicit `d3bs db migrate --db-url ...` first (both
processes then refuse to start with pending migrations). `d3bs db
status --db-url ...` lists applied/pending migrations.

**Environment reference** (every var below is read somewhere under
`src/d3bs/`):

| Var | Default | Purpose |
| --- | --- | --- |
| `D3BS_DATABASE_URL` | — | Postgres DSN; `--db-url` on any hosted command overrides it. |
| `D3BS_MASTER_KEYS` / `D3BS_MASTER_KEY` | — | Fernet key(s) for `tenant_credentials`. Required before storing any tenant credential. |
| `D3BS_AUTO_MIGRATE` | `1` | `0` to require `d3bs db migrate` explicitly before boot. |
| `D3BS_SERVE_PORT` | `8788` | `d3bs serve` port (also `--port`). |
| `D3BS_TENANT_MAX_CONCURRENT_RUNS` | `4` | Default per-tenant worker concurrency cap; `tenants.max_concurrent_runs` overrides per tenant via `d3bs tenant quota-set --max-concurrent-runs N`. |
| `D3BS_TENANT_RUN_ROOT` | `/tmp/d3bs-tenants` | Root for per-tenant sandbox/cache dirs (`<root>/<tenant>/…`, mode 0700). |
| `D3BS_RATE_LIMIT_ENABLED` | `1` | `0` disables the `/api/*` rate limiter outright. |
| `D3BS_RATE_LIMIT_RPM` / `D3BS_RATE_LIMIT_BURST` | `600` / `120` | Default `/api/*` token-bucket sustained rate / burst, per process. |
| `D3BS_RATE_LIMIT_BUILDER_RPM` / `D3BS_RATE_LIMIT_BUILDER_BURST` | `60` / `20` | Tighter bucket for `/api/builder/*` and `/api/workflows/*/trigger`. |
| `D3BS_WEBHOOK_RATE_LIMIT` / `D3BS_WEBHOOK_RATE_LIMIT_WINDOW_SECONDS` | `30` / `60` | Failed-signature rate limit on tenant webhook ingress. |
| `D3BS_JIRA_WEBHOOK_MAX_AGE_SECONDS` | `300` | Reject a Jira webhook whose timestamp is older than this. |
| `D3BS_MAX_BODY_BYTES` / `D3BS_WEBHOOK_MAX_BODY_BYTES` | `4 MiB` / `2 MiB` | Request body-size caps (API / webhook routes respectively). |
| `D3BS_WEB_ALLOW_ORIGIN` | — | CORS allow-origin for the API, if set. |
| `D3BS_METRICS_PUBLIC` | `0` | `1` exposes `GET /metrics` unauthenticated (for a credential-less scraper). |
| `D3BS_OTEL_ENABLED` / `OTEL_EXPORTER_OTLP_ENDPOINT` / `D3BS_OTEL_SERVICE_MODE` | `0` / — / `unknown` | Tracing — see the `d3bs web` section above; set `D3BS_OTEL_SERVICE_MODE=serve` / `worker` per process (becomes `service.name=d3bs-serve` / `d3bs-worker`). |
| `D3BS_PLATFORM_LLM_BASE_URL` / `_MODEL` / `_API_KEY` | — | Optional platform-managed inference fallback for tenants without their own LLM credential. |
| `D3BS_PLATFORM_EMBED_BASE_URL` / `_MODEL` / `_API_KEY` | — | Same, for the embeddings/RAG path. |
| `D3BS_BILLING_PRICE_INPUT_PER_MTOK` / `_OUTPUT_PER_MTOK` / `D3BS_BILLING_CURRENCY` | — / — / `USD` | Managed-inference billing rates, if priced statements are wanted. |
| `D3BS_WORKFLOW_REVISIONS_KEEP` | `200` | Cap on `workflow_revisions` rows kept per workflow (floor 1). |
| `D3BS_SANDBOX_*` | see README | Sandbox knobs (image, network, digest pin, …) apply identically to hosted workflows that use a workspace — see the README's "Sandbox image" section. |

Sandbox, log-format, and OTel behavior are otherwise identical to
`d3bs web` — see that section above and `docs/hosted.md`'s
Observability section for the full metrics/tracing catalog.

---

## Docker Compose (inline example — no `deploy/` directory yet)

A tracked `deploy/` directory with maintained Compose files is a
follow-up, not part of this doc. These are starting points, not
production-ready as written (no TLS, no restart policy tuning).

**`d3bs web`:**

```yaml
services:
  d3bs-web:
    image: python:3.12-slim   # or your own image with d3bs installed
    command: d3bs web --host 0.0.0.0 --port 8787
    ports: ["8787:8787"]
    volumes:
      - d3bs-state:/root/.local/state/d3bs
    environment:
      D3BS_LOG_FORMAT: json
      ANTHROPIC_API_KEY: ${ANTHROPIC_API_KEY}
volumes:
  d3bs-state:
```

**`d3bs serve` + `d3bs worker` on Postgres:**

```yaml
services:
  postgres:
    image: postgres:17
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: d3bs
    volumes: ["pgdata:/var/lib/postgresql/data"]

  d3bs-serve:
    image: python:3.12-slim
    command: d3bs serve --host 0.0.0.0 --port 8788
    ports: ["8788:8788"]
    environment:
      D3BS_DATABASE_URL: postgresql://postgres:${POSTGRES_PASSWORD}@postgres/d3bs
      D3BS_MASTER_KEYS: ${D3BS_MASTER_KEYS}
    depends_on: [postgres]

  d3bs-worker:
    image: python:3.12-slim
    command: d3bs worker --concurrency 4
    deploy: { replicas: 2 }
    environment:
      D3BS_DATABASE_URL: postgresql://postgres:${POSTGRES_PASSWORD}@postgres/d3bs
      D3BS_MASTER_KEYS: ${D3BS_MASTER_KEYS}
    depends_on: [postgres]
volumes:
  pgdata:
```

Put a TLS-terminating reverse proxy in front of `d3bs-serve` (and
`d3bs-web`, if exposed beyond localhost) the same way you would any
other uvicorn service — nginx/Caddy/Traefik or your cloud load
balancer's TLS termination. Neither process terminates TLS itself.

---

## Legacy daemon

The original `d3bs daemon` (fixed ticket→MR pipeline behind webhooks)
is frozen — see [`docs/legacy-pipeline.md`](legacy-pipeline.md) for its
deployment details (TLS/systemd/reverse-proxy patterns, required
environment, the security checklist). It remains supported for the
legacy `solve_ticket` path but is not where new deployments should
start; prefer `d3bs web` or `d3bs serve`+`worker` above.
