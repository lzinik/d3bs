# d3bs deployment guide

> **Era note (2026-08):** this guide covers the **legacy** `d3bs daemon`
> (the fixed ticket→MR pipeline behind webhooks). For the current
> platform, deploy one of:
>
> - **`d3bs web`** — single-user control plane on SQLite (see
>   [`web.md`](web.md)); one process, single writer, bearer-token auth.
> - **`d3bs serve` + N × `d3bs worker`** — hosted multi-tenant mode on
>   Postgres (see [`hosted.md`](hosted.md)); API pods never execute,
>   workers never serve HTTP, both share only Postgres. The TLS/systemd/
>   reverse-proxy patterns below apply to `serve` unchanged (it is also a
>   FastAPI/uvicorn process).
>
> The daemon remains supported for the legacy `solve_ticket` path.

This document covers running `d3bs daemon` in production: TLS termination,
systemd, reverse proxies, and the security knobs the daemon exposes.

The daemon is a long-lived asyncio process that:

1. Receives Jira + GitLab webhooks on `POST /webhooks/{jira,gitlab}`,
2. Verifies their signatures,
3. Deduplicates via SQLite,
4. Enqueues onto an in-memory asyncio queue,
5. Drains the queue with N worker tasks running `solve_ticket()` /
   `handle_comments()`.

It is **not** a hardened public-internet server on its own. Do not expose
the uvicorn port directly. Always sit behind a TLS-terminating reverse
proxy (nginx / Caddy / Traefik / a managed cloud load balancer).

---

## Required environment

Set these before starting the daemon — the daemon refuses to boot if any
configured provider is missing its `webhook_secret`:

```bash
# LLM
export ANTHROPIC_API_KEY="sk-ant-…"

# Providers
export JIRA_URL="https://yourcompany.atlassian.net"
export JIRA_EMAIL="bot@yourcompany.com"
export JIRA_TOKEN="…"
export JIRA_WEBHOOK_SECRET="$(openssl rand -hex 32)"

export GITLAB_URL="https://gitlab.yourcompany.com"
export GITLAB_TOKEN="glpat-…"
export GITLAB_WEBHOOK_SECRET="$(openssl rand -hex 32)"

# Daemon
export D3BS_DAEMON_PORT=8080
export D3BS_DAEMON_WORKERS=3
export D3BS_DAEMON_API_TOKEN="$(openssl rand -hex 32)"  # gates /status
export D3BS_LOG_FORMAT=json                              # for log aggregation
```

The same secret you use for `JIRA_WEBHOOK_SECRET` must be configured in
the Jira webhook UI (and likewise for GitLab). Use long random values —
the daemon refuses to start with empty secrets, but a short one is just
HMAC-bruteforceable.

> **Note on webhook secrets.** The `*_WEBHOOK_SECRET` env vars above are
> consumed by a YAML config that references them via `${VAR}` expansion
> — they are *not* read directly by `config_from_env()`. The minimal
> `config.yaml` you point the daemon at via `--config` looks like:
>
> ```yaml
> providers:
>   jira:
>     url: ${JIRA_URL}
>     auth: { type: basic, username: ${JIRA_EMAIL}, password: ${JIRA_TOKEN} }
>     webhook_secret: ${JIRA_WEBHOOK_SECRET}
>   gitlab:
>     url: ${GITLAB_URL}
>     auth: { type: token, token: ${GITLAB_TOKEN} }
>     webhook_secret: ${GITLAB_WEBHOOK_SECRET}
> ```
>
> Without YAML, the daemon refuses to boot because the configured
> providers have empty `webhook_secret` fields.

---

## Sandbox image

Build the bundled polyglot sandbox image at least once, then point the
daemon at it:

```bash
docker build -f Dockerfile.sandbox -t d3bs-sandbox:latest .
docker images --digests d3bs-sandbox:latest
# → d3bs-sandbox  latest  sha256:<digest>  <date>  <size>

export D3BS_SANDBOX_IMAGE="d3bs-sandbox:latest"
# Optional but recommended in prod — pins to the exact build:
# export D3BS_SANDBOX_IMAGE_DIGEST="sha256:<digest from above>"
```

Two separate digest pins, at two separate times (Phase 4.1 / H13, M20).
`Dockerfile.sandbox` itself is digest-pinned **at construction**:
`FROM debian:bookworm-slim@sha256:...` instead of a floating tag, so every
build of the sandbox image starts from the exact same base layer
regardless of when or where `docker build` runs — a compromised or
force-repointed `bookworm-slim` tag can't silently change what you build.
`D3BS_SANDBOX_IMAGE_DIGEST` above is the separate, optional pin **at
deployment**: it fixes which already-built image your `d3bs` daemon
actually runs, independent of what `d3bs-sandbox:latest` currently points
at in your local/registry tag namespace. Use both — construction-time
pinning protects the build, deployment-time pinning protects the runtime
— they are not substitutes for each other.

Hardened deployments where the image already has all language deps
should also disable container network access:

```bash
export D3BS_SANDBOX_NETWORK="none"
```

This blocks the LLM-directed-`curl` exfiltration vector. It will, however,
break any test/build step that pulls dependencies inside the sandbox at
run time (e.g. `npm install`, `pip install -r requirements.txt`). If
your repos rely on that, leave it at the `bridge` default and accept the
trade-off.

---

## Reverse proxy + TLS (nginx example)

Replace `daemon.example.com` and the upstream port as appropriate.

```nginx
server {
    listen 443 ssl http2;
    server_name daemon.example.com;

    ssl_certificate     /etc/letsencrypt/live/daemon.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/daemon.example.com/privkey.pem;

    # TLS hardening (Mozilla intermediate, 2024)
    ssl_protocols           TLSv1.2 TLSv1.3;
    ssl_prefer_server_ciphers off;
    ssl_session_cache       shared:SSL:10m;
    ssl_session_timeout     1d;
    add_header Strict-Transport-Security "max-age=31536000" always;

    # The webhook payload from GitLab/Jira can exceed the default 1 MB.
    client_max_body_size    10M;

    # Webhooks: forward as-is so signature/HMAC bytes survive intact.
    location ~ ^/webhooks/(jira|gitlab)$ {
        proxy_pass         http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header   Host              $host;
        proxy_set_header   X-Real-IP         $remote_addr;
        proxy_set_header   X-Forwarded-For   $proxy_add_x_forwarded_for;
        proxy_set_header   X-Forwarded-Proto $scheme;

        # Rate-limit to discourage brute-forcing the HMAC. Tune to your traffic.
        limit_req zone=d3bs_webhook burst=10 nodelay;
    }

    # Health: public, used by load balancer probes.
    location = /health {
        proxy_pass http://127.0.0.1:8080;
        access_log off;
    }

    # Status: only for ops. We require both the upstream API token AND a
    # source-IP allowlist. Tune to your jump-host / VPN range.
    location = /status {
        allow 10.0.0.0/8;
        allow 192.168.0.0/16;
        deny  all;
        proxy_pass http://127.0.0.1:8080;
    }
}

# Top-level rate-limit zone for the webhook block above.
limit_req_zone $binary_remote_addr zone=d3bs_webhook:10m rate=30r/s;

# Force-redirect plaintext.
server {
    listen 80;
    server_name daemon.example.com;
    return 301 https://$host$request_uri;
}
```

Whatever proxy you use, three rules are non-negotiable:

1. **Don't strip request bodies** — Jira's HMAC is over the raw bytes.
2. **Don't rewrite URLs** — webhook paths are exact.
3. **TLS is on the proxy, not the daemon** — `d3bs daemon start` binds
   `127.0.0.1` by default for exactly this reason. Put a reverse proxy in
   front (as above); only pass `--host 0.0.0.0` explicitly if you
   understand you're exposing the daemon directly, unproxied and without
   TLS.

---

## systemd unit

Drop into `/etc/systemd/system/d3bs-daemon.service`:

```ini
[Unit]
Description=d3bs webhook daemon
Documentation=https://github.com/lzinik/d3bs
After=network-online.target docker.service
Wants=network-online.target docker.service

[Service]
Type=simple
User=d3bs
Group=d3bs
WorkingDirectory=/var/lib/d3bs

# Secrets live in this file (mode 0600). Never commit it.
EnvironmentFile=/etc/d3bs/daemon.env

ExecStart=/usr/local/bin/d3bs daemon start --host 127.0.0.1 --port 8080 --config /etc/d3bs/config.yaml --log-format json
Restart=on-failure
RestartSec=5

# Hardening
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/d3bs /var/cache/d3bs
ProtectKernelModules=true
ProtectKernelTunables=true
ProtectControlGroups=true
RestrictNamespaces=true
RestrictRealtime=true
SystemCallArchitectures=native
LockPersonality=true
MemoryDenyWriteExecute=true

# Resource caps — tune for your traffic.
LimitNOFILE=65536
TasksMax=1024

# We need to talk to the docker socket to run sandboxes.
SupplementaryGroups=docker

[Install]
WantedBy=multi-user.target
```

`/etc/d3bs/daemon.env` (mode 0600, owned by root):

```ini
ANTHROPIC_API_KEY=sk-ant-…
JIRA_URL=https://yourcompany.atlassian.net
JIRA_EMAIL=bot@yourcompany.com
JIRA_TOKEN=…
JIRA_WEBHOOK_SECRET=…
GITLAB_URL=https://gitlab.yourcompany.com
GITLAB_TOKEN=glpat-…
GITLAB_WEBHOOK_SECRET=…
D3BS_DAEMON_PORT=8080
D3BS_DAEMON_WORKERS=3
D3BS_DAEMON_API_TOKEN=…
D3BS_LOG_FORMAT=json
D3BS_SANDBOX_IMAGE=d3bs-sandbox:latest
D3BS_CACHE_ROOT=/var/cache/d3bs
```

Reload + start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now d3bs-daemon
sudo journalctl -u d3bs-daemon -f
```

---

## Cache disk hygiene

The on-disk cache (`~/.cache/d3bs/` by default, or `D3BS_CACHE_ROOT`)
grows as more repos pass through. Long-running installations should
schedule a weekly cleanup:

```cron
# /etc/cron.weekly/d3bs-cache-clean
0 3 * * 0  d3bs  /usr/local/bin/d3bs cache clean --older-than 30d --force >/var/log/d3bs-cache.log 2>&1
```

Adjust the cutoff to match your SLA. A 30-day window keeps any repo
touched in the last month warm; older ones get re-cloned on demand.

To peek without touching anything:

```bash
$ d3bs cache status
  clones      8 entries     2.4 GB
  profiles    8 entries     12.4 KB
  contexts   42 entries    284.0 KB
  ────────────────────────────────────────
  total      58 entries     2.4 GB
```

---

## Backups

What's durable state versus disposable scratch, for a `d3bs web`
(self-hosted, SQLite) deployment:

- **Back up**: the workflow database — `$D3BS_STATE_DIR/d3bs/workflows.db`
  (default `~/.local/state/d3bs/workflows.db`; `$XDG_STATE_HOME` if
  `D3BS_STATE_DIR` is unset) — runs, executions, the action journal,
  stored workflows and agents all live there. It's a single SQLite
  file in WAL mode; a plain file copy is a valid backup as long as you
  copy the `-wal`/`-shm` sidecar files alongside it (or stop `d3bs
  web` first, which checkpoints and removes them). Also back up
  whatever holds your provider credentials — the OS keyring entry
  (`d3bs auth login`) has no separate export; re-running `d3bs auth
  login` on a fresh machine is the "restore" path for it.
- **Disposable, never back up**: the on-disk clone cache
  (`D3BS_CACHE_ROOT`, see "Cache disk hygiene" above) and any sandbox
  run directories — both are scratch that gets rebuilt on demand.

Running hosted mode (`d3bs serve`/`d3bs worker` against Postgres)
instead of `d3bs web`? See docs/hosted.md's "Backups, restore, and key
loss" section — it's a materially different story there (a Postgres
dump, plus the `D3BS_MASTER_KEYS` Fernet key material, which — unlike
the keyring here — has no re-run-a-command recovery path if lost).

---

## Release / upgrade

d3bs releases are cut from `vX.Y.Z` git tags — see
[`releasing.md`](releasing.md) for how a release is built (wheel + sdist
+ SBOM + provenance attestation, no PyPI publish) and what's attached to
it. To upgrade a running deployment:

1. **Check what you're running.** `d3bs --version` (or `GET
   /api/health`'s `version` field for `web`/`serve`) reports the
   installed package's version, resolved from its build metadata —
   `X.Y.Z` for an install from a tagged release, `X.Y.Z.devN+g<sha>` for
   anything built off an untagged commit.
2. **Pin the next install to a tag, don't float `HEAD`:**
   ```bash
   # From a GitHub Release (once v0.2.0 or later exists — no SSH needed):
   gh release download v0.2.0 -R lzinik/d3bs -p '*.whl'
   pipx install --force "./d3bs-0.2.0-py3-none-any.whl[claude]"
   # or, with SSH access, pinned the same way the Quick start line is:
   pipx install --force "d3bs[claude] @ git+ssh://git@github.com/lzinik/d3bs@v0.2.0"
   ```
3. **Read the CHANGELOG section for the version you're moving to**
   (`CHANGELOG.md`) for anything that needs an operator action — a new
   required env var, a config default change, etc.
4. **Hosted (`serve`/`worker` on Postgres) deployments:** run `d3bs db
   status` then `d3bs db migrate` BEFORE restarting workers on the new
   version, or leave `D3BS_AUTO_MIGRATE=1` (the default) to apply at
   boot — `serve`/`worker` refuse to start with pending migrations when
   it's set to `0`. See `hosted.md`'s migrations section. `d3bs web`
   (SQLite) migrates in-process on start; no separate step.
5. **Restart the service** (`systemctl restart d3bs` for the unit
   above, or however `d3bs web` is supervised) and confirm the new
   version on `/api/health` (the legacy daemon's `/health` above does
   not report a version).

**Rollback** is the same procedure with the previous tag. A Postgres
schema migration is not automatically reversible — see `hosted.md`'s
"Backups, restore, and key loss" section before rolling back a
deployment that already migrated forward.

---

## Health & monitoring

| Endpoint | Purpose | Auth |
|---|---|---|
| `GET /health` | Liveness + readiness combined. Returns 503 when the worker pool is degraded (any worker task has died) or stopped. | none — public |
| `GET /status` | Queue depth, completed/failed counts. | `Authorization: Bearer $D3BS_DAEMON_API_TOKEN` if set |
| `GET /webhooks/jira` (POST) | Webhook ingress. | HMAC-SHA256 in `X-Hub-Signature-256` |
| `GET /webhooks/gitlab` (POST) | Webhook ingress. | constant-time token compare on `X-Gitlab-Token` |

Wire `/health` into your load balancer / k8s readiness probe. Wire
`/status` into your alerting (queue depth > N for > T minutes ⇒ page).

The structured-JSON log lines (`D3BS_LOG_FORMAT=json`) carry stage timing
and token usage — pipe them to your log aggregator and dashboard:

```
event=stage.complete   stage=implementer  duration_ms=18420  token_input=12100  token_output=380   status=ok
event=solve.cache      tier=context       status=hit         ticket_id=PROJ-42  repo=team/app
event=solve.complete   ticket_id=PROJ-42  repo=team/app      status=ok          duration_ms=24180
event=worker.error     event_type=jira.ticket_triggered  ticket_id=PROJ-99    duration_ms=812
```

---

## Security checklist before going live

- [ ] Both `JIRA_WEBHOOK_SECRET` and `GITLAB_WEBHOOK_SECRET` env vars set to >= 32-char random strings.
- [ ] `D3BS_DAEMON_API_TOKEN` set; `/status` returns 401 without it.
- [ ] Daemon binds on `127.0.0.1`, NOT `0.0.0.0`.
- [ ] Reverse proxy terminates TLS with a valid cert (Let's Encrypt is fine).
- [ ] Reverse proxy enforces a body-size cap (`client_max_body_size`).
- [ ] Reverse proxy rate-limits the webhook endpoints.
- [ ] `D3BS_SANDBOX_IMAGE_DIGEST` pins the sandbox image (supply-chain).
- [ ] `D3BS_SANDBOX_NETWORK=none` if your repos don't fetch deps at test time.
- [ ] `d3bs cache clean --older-than 30d` runs weekly via cron.
- [ ] systemd unit uses `User=d3bs`, hardening flags applied.
- [ ] Daemon logs (`D3BS_LOG_FORMAT=json`) shipped to an external aggregator
      with retention (so `worker.error` events survive a host loss).
- [ ] `Authorization: Bearer …` token rotated when an operator with access leaves.

---

## What's NOT in scope (yet)

- **Multi-tenant isolation** — d3bs runs as a single Unix user; one tenant
  per daemon. To support multiple Jira/GitLab tenants, run multiple
  daemon instances on different ports.
- **Distributed queue / multi-host workers** — the queue is in-process
  asyncio. To scale beyond one host, swap `AsyncioEventQueue` for a
  Redis/SQS-backed implementation (the `EventQueue` Protocol is the
  extension point).
- **Prometheus metrics endpoint** — JSON logs cover most observability
  needs. If/when you need a `/metrics` endpoint, it's a thin wrapper
  around `WorkerPool.status_counts` + a few Counter/Histogram objects.
- **mTLS / client certificates** — handle in the reverse proxy if needed.
