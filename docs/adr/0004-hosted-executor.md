# ADR 0004: Keep the hand-rolled executor; name the trigger for a durable-execution framework

- Status: accepted
- Date: 2026-09-04
- Deciders: repo owner (2026-09-02 review, decision #3)

## Context

d3bs hosted mode (`d3bs serve` + `d3bs worker`) drives workflow runs with
an in-house interpreter (`core/workflow/engine.py`) over a hand-rolled
lease/queue/dispatch/notify stack (`hosted/lease.py`, `hosted/queue.py`,
`hosted/dispatch.py`, `hosted/notify.py`, ~1,541 lines): owner-epoch
fencing (`acquire_run`/`StaleOwnerError`), fires-as-rows edge tracking,
`FOR UPDATE SKIP LOCKED` claims with heartbeat-renewed leases, and a
reaper that reclaims work from dead workers. This is the load-bearing
correctness machinery Phase 2 (crash-window closure) and the Phase 5
kill-9 property-test matrix + 45-check exit harness
(`scripts/phase5_exit.py`) exist to prove.

Durable-execution frameworks (Temporal, DBOS, Restate, and similar)
solve a version of this same problem — replay-safe, crash-resumable
workflow execution — as a reusable primitive. The question this ADR
answers: replace the hand-rolled stack with one of them now, later, or
never?

## Decision

Keep the in-house interpreter and the hand-rolled lease/queue/dispatch/
notify primitives. **No spike is done as part of this PR** — decision
#3 of the 2026-09-02 review is explicit that this ADR names the trigger
for revisiting the question, not that the question is settled forever.

**The switch trigger** (any TWO of the following becoming true is the
threshold for spending the engineering budget on a spike):

1. **More than one API pod.** Today's SSE fan-out (`hosted/notify.py`'s
   `NotifyRelay`, Postgres LISTEN/NOTIFY) and the claim/lease machinery
   are built and proven for a small, single-digit pod count. A durable-
   execution framework's built-in worker fleet management earns its
   keep once horizontal API scaling is a real requirement, not a
   hypothetical one.
2. **Cross-region workers.** The lease/heartbeat timers
   (`hosted/lease.py`'s `DEFAULT_LEASE`/`DEFAULT_GRACE`) and the reaper's
   grace window are tuned for same-region Postgres round-trips. Cross-
   region workers would need those constants re-derived per region or a
   framework that already handles WAN-latency-tolerant leasing.
3. **In-flight workflow versioning.** Today a running workflow's
   `doc_json` is a frozen snapshot (`create_run`) — editing the stored
   document never affects a run already in flight. The moment a real
   requirement appears for MIGRATING an in-flight run onto a new
   document version mid-execution (durable-execution frameworks
   typically have first-class support for this; the hand-rolled engine
   does not), that is a strong signal the interpreter has outgrown its
   original scope.
4. **A paying tenant needing SLAs on resume latency.** The current
   claim-due polling interval (`tick_seconds`, default 5s) plus lease
   grace is a THROUGHPUT-oriented design, not a latency SLA. A tenant
   contract requiring bounded resume latency (as opposed to "eventually,
   usually within a few seconds") is the kind of commercial pressure
   that justifies the switch cost.

**The constraint any future spike must honor:** the interpreter stays
behind the `WorkflowStore` Protocol (`core/workflow/store_protocol.py`)
so a spike can run `WorkflowEngine._drive` inside a durable-execution
framework's own workflow abstraction WITHOUT touching the schema, the
row shapes (`RunRow`/`ExecRow`/`JournalRow`/`EdgeFire`), or the SQLite
backend `d3bs web` depends on. PR 3.5 (this ADR's own PR) reinforces
that boundary further: `api/*.py` now reaches Postgres only through
`WorkflowStore` plus the new `TenantDirectory`/`ClaimableStore`
Protocols (`core/workflow/store_protocol.py`), never a raw asyncpg pool
— a durable-execution swap under `hosted/store.py` would change none of
`api/`'s call sites.

## Current evidence bar

The hand-rolled stack's correctness claim rests on:

- The Phase 2.1 owner-epoch fencing invariant (`ARCHITECTURE.md` §4):
  every run-keyed write is rejected once a later `acquire_run` has moved
  the epoch on — verified by kill-9 property tests that SIGKILL a
  worker mid-drive and assert no run is ever driven twice concurrently
  to a bad state.
- `scripts/phase5_exit.py`: a 45-check exit harness running two isolated
  tenants concurrently across `1 d3bs serve + 2 d3bs worker` processes,
  including a webhook-triggered run that outlives its queue lease (C3),
  a SIGKILL'd worker mid-heartbeat (H9 fail-stop), and cross-tenant
  isolation checks under real concurrent load.

Any spike triggered by the above must clear the SAME bar — the kill-9
matrix and the exit harness are the regression suite a durable-execution
migration would have to pass before it could replace this stack, not
just a design sketch.

## Consequences

- No new dependency, no migration risk, no change to `d3bs web` (which
  never touches this machinery at all — the in-process engine has no
  lease/queue/dispatch layer to swap).
- The hand-rolled stack's ~1,541 lines stay a maintenance surface this
  team owns directly; a framework would trade that for a new external
  dependency's learning curve, deployment topology, and failure modes.
- Revisiting this decision is opportunistic, not scheduled: the trigger
  list above is the thing to check when discussing hosted-mode roadmap,
  not a calendar reminder.

## See also

- `ARCHITECTURE.md` §4 (the durable engine), §10 (hosted multi-tenant
  mode).
- `docs/hosted.md` (private-beta status, the worker's lease/heartbeat
  contract).
- `docs/sandbox-decision.md` (a sibling "keep the simpler thing, name
  the trigger" ADR for sandbox isolation — H14).
- `docs/adr/0003-driver-convergence.md` (PR 3.4 — the analogous decision
  for the driver layer).
