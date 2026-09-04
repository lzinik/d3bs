# 0001. Delivery mode: self-host first, hosted stays private beta

**Status:** accepted
**Date:** 2026-09-04

## Context

d3bs ships in three shapes: self-hosted (`d3bs web`, SQLite, one
process), export packs (workflows compiled to run inside the user's
own AI harness via the `d3bs-runtime` MCP sidecar, no d3bs credentials
involved), and hosted multi-tenant (`d3bs serve` + `d3bs worker` on
Postgres). All three exist in code today — Phase 5 (d3bs #78-#85, web
#35) shipped the last of the self-hosted feature set, and hosted mode
has run through the Phase 0-2 security and durability remediation
(owner-epoch fencing, durable cancel, Postgres migrations, a webhook
audit, a serve-mode security matrix test). What hosted does **not**
have yet is per-run compute isolation: workers share one process (and,
for workspace-using workflows, one Docker socket) per host, so a
tenant's workflow code runs alongside other tenants' — see
`docs/threat-model.md` §3.6 and `docs/sandbox-decision.md`. Task-per-run
isolation (a Fargate-style backend, or equivalent) is a real project,
not a flag flip.

Meanwhile the docs and the roadmap have talked about hosted as if it
were an equal, GA-ready peer of self-host: `docs/hosted.md` documents
real mechanics (tenancy, credentials, billing, migrations) without a
"who should actually run this today" framing, and the marketing
pricing page presents self-host and hosted as two co-equal editions.
That overstates hosted's current safety margin for an untrusted or
semi-trusted tenant population.

## Decision

**Self-hosted `d3bs web` plus export packs are the product we sell
and document first.** Hosted (`d3bs serve` + `d3bs worker`) ships as a
**private beta**, scoped to trusted tenants only, with three concrete
constraints until task-per-run isolation lands:

1. **Trusted tenants only.** No public sign-up story; hosted is
   offered to tenants we know, not a self-serve funnel.
2. **Generic OpenAI-compatible driver only.** The Anthropic driver's
   process-wide credential (§"Known limitations" in `docs/hosted.md`)
   already pushed BYO-Anthropic tenants toward a dedicated worker
   process; the private-beta posture makes that the operator's
   explicit choice rather than a documented workaround, until a
   per-tenant-isolated driver story exists.
3. **`needs_workspace` workflows gated behind an explicit operator
   flag.** Workspace-using (sandboxed, code-editing) workflows are the
   case that most needs per-run isolation — they execute arbitrary
   repo content. Until task-per-run isolation exists, an operator must
   opt a hosted deployment into them explicitly rather than have them
   on by default.

This decision does not change any code by itself — items 2 and 3 are
enforcement gates that a follow-up PR (owning `api/workflows.py` and
`tenant_runtime.py`) implements and names by env var; this ADR fixes
the *policy* those gates enforce and is the reason the docs below now
describe hosted the way they do.

## Consequences

- **Roadmap** (`docs/platform-roadmap.md`): Phase 5 ("Hosted
  multi-tenant") is shipped code, not a shipped *product tier* — its
  status table now says so explicitly, and the "next" story for hosted
  is task-per-run isolation, not new features.
- **Docs**: `docs/deployment.md` is rewritten to lead with `d3bs web`
  as the primary path; the `d3bs serve`+`worker` section is present
  and accurate but labeled private beta with this ADR linked.
  `docs/hosted.md`'s status framing is 3.5's to update (it owns that
  file's body); this ADR is the citable source for why.
- **Pricing copy**: the marketing site's pricing page currently
  presents self-host and hosted as two co-equal editions. It needs to
  say hosted is a private beta (trusted tenants, request access rather
  than self-serve sign-up) — that copy change lives in the `d3bs-web`
  repo and is explicitly **not** made by this PR (docs-only, this
  repo); it's a follow-up for whoever next touches that repo's
  `app/(marketing)/pricing` page.
- **What this does not do**: it does not remove or hide hosted mode,
  does not change what code ships, and does not block hosted's own
  feature work (billing, RAG, revisions) from continuing — it constrains
  who it's offered to and which workflow shapes run on it by default.
- **Exit condition**: this ADR is revisited (a new ADR, marking this
  one superseded) once task-per-run isolation ships and hosted no
  longer needs the three constraints above.

## Links

- `docs/threat-model.md` §3.6 (compromised-dependency / shared-host
  attacker analysis) and its "private beta, trusted tenants" note.
- `docs/sandbox-decision.md` (the isolation architecture this decision
  is waiting on).
- `docs/hosted.md` "Known limitations (v0)" (the Anthropic BYO-key
  gap items 2 above formalizes).
- `docs/archive/cloud-saas-roadmap.md` (the superseded "we own the
  model, hosted-only" direction this ADR is not reviving).
- Implementation: PR 3.5 (`core/workflow/store_protocol.py`,
  `hosted/store.py`, `api/workflows.py`, `tenant_runtime.py`) — see
  [`docs/adr/0004-hosted-executor.md`](0004-hosted-executor.md) for the
  executor side of the same PR.
