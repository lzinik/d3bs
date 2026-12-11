# d3bs web v0 — self-hosted control plane

Phase 4 of the platform roadmap (§9): the browser surface over the
workflow engine. Two processes, one machine:

```bash
d3bs web                       # FastAPI backend + engine + scheduler (:8787)
```

```bash
pnpm dev                       # the d3bs-web Next.js app (:3000)
```

> The `d3bs-web` front end is a separate repository that is not public
> yet. Everything below that describes an HTTP endpoint works against
> `d3bs web` alone, with `curl` or the CLI.

Open http://localhost:3000/app, paste the API token — `d3bs web` prints
it the first time it generates one; after that it only prints the token
*file* path (`~/.local/state/d3bs/web_token`, 0600), and you re-run with
`--show-token` if you need the value echoed again — and you have:
dashboard + runs list, a live run monitor, workflow CRUD with a YAML
editor and a React Flow visual editor (typed per-node inspectors,
budget/trigger editors, validation errors anchored on the canvas), an
**Agents** section (customize builtins with one-click revert or create
your own; live template-parameter chips; AI-drafted instructions), the
**AI builder** ("Describe it" — plan gate → generate → needs-setup
checklist) and the **canvas copilot** (chat that edits the live graph
and answers questions, per-turn revert), connector setup, and one-click
export packs.

## Architecture notes

- **Single writer.** `d3bs web` runs the engine and the wake scheduler
  in-process and holds a `web.lock` flock — a second instance refuses
  to start. Don't run `d3bs workflow watch` alongside it. The plain
  CLI (`d3bs workflow status`, `run` from another terminal) is not
  blocked but not recommended while the server is up; the store's
  `busy_timeout` makes casual reads safe.
- **`schedule` triggers** (PR 5.2): the SAME in-process wake scheduler
  also fires due `schedule` (cron) trigger bindings — no separate
  process. `d3bs workflow schedules` lists the current binding
  projection (name, cron, tz, next/last fire, last run id); see
  `docs/hosted.md`'s Schedules section for the claim CAS and misfire
  policy, identical on this SQLite backend.
- **Auth.** Two credential shapes, both bearer tokens, both checked by
  `api/auth.py::require_token`. The **bootstrap file token** is
  generated on first start, stored 0600 next to the workflow DB
  (`D3BS_STATE_DIR` relocates both); delete the file to rotate it —
  this is still the credential of last resort. On top of it, **named,
  individually revocable tokens** (PR 5.6): `d3bs token create <label>`
  mints one in the format `d3bsw_<id>_<secret>` and prints it exactly
  once (it is never stored or shown again); `d3bs token list` shows
  labels + created/last-used timestamps, no secrets; `d3bs token revoke
  <id|label>` kills one immediately — there's no cache to invalidate,
  so a running server picks up the revocation on its very next request.
  The same three operations are available over the API —
  `GET`/`POST /api/tokens`, `DELETE /api/tokens/{id}` — 404 in `serve`
  mode, where hosted's own per-tenant keys apply instead (see
  `docs/hosted.md`). Named tokens live in their own 0600 sqlite file
  (`web_tokens.sqlite3`, next to `workflows.db` and `web_token`) and
  authenticate identically to the bootstrap token once verified; a
  revoked or garbage token 401s exactly like a wrong bootstrap token
  does. **No RBAC (v0):** any authenticated caller — bootstrap token or
  named — can create, list, and revoke tokens, itself included; see
  `docs/threat-model.md`. Every mutating `/api/*` request (POST/PUT/
  PATCH/DELETE) logs one `api.request` event —
  `method, path, status, key_id, duration_ms`, never the token or a
  body — so you can tell which caller did what; `key_id` is `"local"`
  for the bootstrap token or the token's label for a named one. The UI
  keeps whichever token you paste in localStorage and sends
  `Authorization: Bearer`. There is still no cross-tenant boundary here
  (single self-hosted operator) — actual multi-tenant auth is
  `docs/hosted.md`'s `serve` mode.
- **Metrics + rate limiting.** `GET /metrics` (Prometheus text format,
  needs the `d3bs[metrics]` extra) is bearer-protected by the same
  token, unless `D3BS_METRICS_PUBLIC=1`. `/api/*` carries a per-process
  token-bucket rate limit (600/min sustained, burst 120 — see
  `docs/hosted.md`'s Observability section for the full knob list and
  `d3bs_*` metric catalog, which applies identically in web mode); with
  a single credential in play, this is generous enough to be
  effectively invisible to normal use.
- **Same-origin proxy.** The Next app rewrites `/api/*` to
  `D3BS_API_ORIGIN` (default `http://127.0.0.1:8787`) — no CORS, and
  the SSE stream works with a plain header. The backend also accepts a
  direct-origin setup: set `D3BS_WEB_ALLOW_ORIGIN` to enable CORS.
- **Live events.** Engine events are captured by a logging handler
  (zero engine changes) and fanned out per run over SSE: a `snapshot`
  frame first, then `log` frames, `done` on terminal. `parked` keeps
  the stream open — the in-process scheduler's later resume feeds the
  same subscribers. SSE responses carry `Cache-Control: no-transform`;
  proxies that gzip the stream buffer small frames into silence.
  - **Ids + replay (M15).** Every frame carries `id: <run_id>:<seq>`,
    `seq` a per-run monotonic counter assigned as each event is
    published. Reconnecting with a `Last-Event-ID: <run_id>:<seq>`
    request header makes the stream open with a fresh `snapshot` frame
    (derived straight from the store: run status + every execution)
    marked `"replay": true` in its JSON body, instead of the plain
    connect-time snapshot's `"replay": false` — then live events, same
    as any other connect. If the run is already terminal by the time
    the stream opens, the `done` frame follows immediately and the
    stream ends, replay or not. **The web frontend does not send this
    header today** — `hooks/useRunEvents.ts` / `lib/sse.ts` parse the
    stream from a plain `fetch()` call (needed to attach the
    `Authorization` header; the browser's native `EventSource` can't set
    custom headers), and fetch-based SSE never sets `Last-Event-ID`
    automatically on reconnect the way `EventSource` does — a follow-up
    there needs to track the last frame's `id` itself and pass it as a
    header on the next fetch to actually use this contract.
  - **Terminal events are never dropped** from the bounded per-run
    queues (`EventBus`: 256 frames; hosted's cross-process
    `NotifyPublisher`: 512) — a full queue evicts its oldest entry
    (`EventBus`) or, for `NotifyPublisher`, only evicts-to-make-room
    when the new arrival is itself terminal (a non-terminal arrival
    still just drops, unchanged from before). Even so, nothing
    guarantees delivery end-to-end (a hosted LISTEN connection can drop
    for seconds) — so the SSE generator independently re-reads the
    run's durable status from the store on every heartbeat tick and
    closes the stream itself if the run already finished. This, not the
    queue behavior, is the actual "a client never heartbeats forever"
    guarantee.
  - **Ordering is honest, not global.** A `seq` is monotonic **per run,
    within one driver epoch** — a fresh `EventBus` (an API process
    restart, or in hosted mode a different worker claiming the run
    after a lease loss) starts counting from zero again with no memory
    of a previous epoch's numbers; connecting/reconnecting seeds the
    floor from the run's durable execution-seq high-water mark to keep
    numbers moving forward, but two ids from different epochs are not
    guaranteed comparable. In hosted mode the seq a client sees is the
    worker process's own local per-run counter, carried inside the
    `pg_notify` payload and preserved as-is by the serve instance's
    relay; cross-worker/cross-process global ordering is not attempted.
  - **Hosted reconnect (M15).** `hosted.notify.NotifyRelay` also emits a
    `replay: true` snapshot — the same shape as a client's own
    `Last-Event-ID` replay — for every run with a currently-connected
    local SSE subscriber whenever its own LISTEN connection to Postgres
    reconnects (not the very first connect at process start): any
    NOTIFY traffic lost during that outage is unrecoverable, so this is
    the relay reconciling on the subscriber's behalf instead of waiting
    on the heartbeat fallback above.
- **Stored workflows.** User documents live as YAML text in the
  `workflows` table (schema v2), with the visual editor's node
  positions in a `layout_json` sidecar — never on the document
  (`NodeSpec` is `extra="forbid"`, and export packs stay unchanged).
  Builtin names are read-only; saving one forks it under a new name;
  a stored name shadows a builtin at read/trigger time.
- **Revisions.** Every `PUT /api/workflows/{name}` that actually changes
  the stored YAML text appends a numbered revision (`workflows.rev` +
  a `workflow_revisions` row: `yaml`, `created_at`, `created_by` — the
  caller's token id — and an optional `message`, ≤ 500 chars, from the
  request body); a layout-only save or a no-op re-PUT bumps neither.
  `GET /api/workflows/{name}/revisions` lists newest-first (`rev`,
  `created_at`, `created_by`, `message`, `size_bytes` — no YAML body,
  `?limit=&offset=` to page); `GET .../revisions/{rev}` returns one
  revision WITH its YAML; `POST .../revisions/{rev}/restore` re-validates
  that old YAML through the exact same path `PUT` uses (an old
  revision that no longer validates gets PUT's own 422 shape and writes
  nothing) and saves it as a new revision stamped
  `message: "restore of rev N"`. History is pruned to the newest
  `D3BS_WORKFLOW_REVISIONS_KEEP` revisions per workflow (default 200)
  after every append, and is deleted in full when the workflow itself
  is (`ON DELETE CASCADE`). Also available offline: `d3bs workflow
  revisions <name>`, `revision-show <name> <rev>`, `restore <name>
  <rev>`.
- **Env references (H5).** A stored document may reference the server
  environment as `${VAR}`, restricted to the `D3BS_WF_` prefix and only
  inside a node's `with:` (action arguments) — any other name or
  location is a load-time error, at both PUT and `/validate`. The
  document is never substituted: `/validate` is lenient (an unset
  allowed var is a warning); trigger/export are strict (fail with the
  ConfigError message if unset), but in both cases only the var's
  *presence* is checked — its value is discarded. The engine reads the
  real value from `os.environ` itself, per action leaf, at bind time
  (immediately before that action runs) — never at load/parse time, and
  never persisted into `doc_json`, node outputs, the journal, or an SSE
  event.
- **Connectors.** Status endpoints return booleans and metadata only —
  secret values never travel back over HTTP. Writes go to the OS
  keyring and answer `restart_required: true`: provider clients are
  built once per process.
- **Cancelling a run.** `POST /api/runs/{id}/cancel` (or `d3bs workflow
  cancel <run_id>`) — 409 for a run already terminal, 200
  `{status: "cancelled"}` for a parked run (cancelled immediately, no
  driver needed), 202 `{status: "cancel_requested"}` for a running one.
  A running run's own driving task (`app.state.run_tasks`) is cancelled
  right away so the engine notices without waiting on a poll; the
  engine's `CancelledError` handler re-reads the durable flag to tell
  this apart from an unrelated cancellation (process shutdown) and
  writes terminal status `cancelled` instead of leaving the row
  `running`. In-flight node tasks are stopped, any action journal row
  left `pending` is marked `failed` (reason `cancelled`), and the
  workspace is torn down, same as any other terminal transition. A
  cancelled run can never be resumed (`request_resume` 409s on it, same
  as `done`/`failed`/`escalated`). The CLI detects `web.lock` and talks
  to the API instead of touching the SQLite file as a second writer.
  The console's own **Cancel** button is a follow-up (not in this PR).
- **Human/approval nodes (PR 5.1).** A `type: human` node parks the run
  durably (same shape as a timer — "a timer whose completion comes from
  a person") until a decision arrives. `GET /api/runs/{id}` lists open
  gates as `waiting: [{node_id, seq, prompt, choices, wake_at}]`.
  `POST /api/runs/{id}/input` — body `{node_id?, decision, comment?}`
  (`node_id` optional only when exactly one node is waiting) — records
  `submitted_by`/`submitted_at` and resumes the run (`spawn_run_task`,
  same as `/resume`, so a 409 `"run is already being driven"` is
  possible on a rare race): 404 unknown run; 409 terminal / not parked /
  no waiting node / already decided; 422 an unknown decision or a
  `comment` over 4000 chars. `d3bs workflow input <run_id> --decision
  <choice> [--node <id>] [--comment ...]` is the CLI equivalent — it
  refuses when `d3bs web` holds the lock, same as every other
  direct-SQLite CLI command.

## Exit criterion, as verified (2026-08-25)

All in the browser against real GitHub PRs, on this repo's own pull
requests (the dogfood tradition):

1. **Create** — forked `ci_babysitter` in the workflows UI; edited it
   in the YAML tab (a broken graph surfaced the engine's exact
   validation error live; fixing it flipped the panel to valid) and in
   the visual editor.
2. **Trigger** — started runs from the TriggerDialog; `start_run`
   validates inputs synchronously (422 on missing), execution drives
   in the background (202 + run id).
3. **Watch** — the run monitor streamed `node.start`/`node.complete`
   frames live, showed a park with its wake time, then showed the
   in-process scheduler wake the run and continue on the *same* open
   stream; after the PR merged, a browser-clicked resume ran the check
   and the stream closed on `workflow.complete`.
4. **Visual edit honored** — rewrote the `check → done` edge condition
   in the React Flow editor to a never-true expression, saved
   (condition + layout persisted), retriggered against a *merged* PR:
   the run routed `check → nap → parked` instead of `done`. Reverting
   the condition restored the old behavior.

## Pointers

- API surface: `src/d3bs/api/` (auth, runs + SSE, workflows CRUD/
  validate/export, agents CRUD + catalogs, builder plan/generate/
  instructions/chat, connectors). Tests: `tests/unit/test_api_*.py`.
- Web app: the `d3bs-web` repo — `app/app/*` routes, `lib/sse.ts`
  (pure SSE parser), `hooks/useRunEvents.ts`, `components/editor/*`
  (fromDoc/toDoc mapping + canvas), `components/editor/inspector/*`
  (typed node forms + workflow settings), `CopilotPanel.tsx`, the
  agents pages under `app/app/agents/`.
- Known v0 gaps, deliberately deferred: no hot connector reload
  (restart applies), single-user auth (no RBAC — see "Auth" above).
  (Trigger inputs became schema-aware with the typed-inspector
  overhaul; run cancel shipped after this list was written — see
  "Cancelling a run" above.)

## Addendum (2026-08-26): agents + AI authoring

The control plane grew three surfaces after the original exit
criterion: the Agents section (backed by `/api/agents`; stored agents
shadow builtins with revert), the AI builder ("Describe it" → plan →
generate → needs-setup; `/api/builder/*`), and the canvas copilot
(`/api/builder/chat`, per-turn revert). All verified live in the
browser against real models; hosted-mode isolation covered by
`tests/integration/test_api_agents_pg.py` and
`tests/integration/test_api_builder_pg.py`. The copilot turn also
streams (`POST /api/builder/chat/stream`: `mutation` frames live, then
one `result` frame identical to the non-streaming body), and
`/api/stats` carries the merged agents-roster count for the Overview
tile.
