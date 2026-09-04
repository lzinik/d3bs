# The legacy pipeline (deprecated, removed in v0.3)

d3bs shipped a fixed, 6-stage ticket→MR pipeline before the graph
workflow engine existed: `ticket_reader → context_gatherer →
implementer → diff_capture → validator → mr_author`, driven by
`orchestrator.solve_ticket` / `orchestrator.handle_comments` and a
webhook daemon. It has no branching beyond a single `skip_if` per
stage, no real feedback edges (`retry.feedback_to` re-enters a stage in
Python, not via a graph edge), and one fixed shape for every ticket.

The graph workflow engine (`core.workflow`, driven by `d3bs workflow
...` / `d3bs web`) replaced it: durable checkpoints, real feedback
edges, timers, fan-out, and no fixed shape — see
[`ARCHITECTURE.md`](../ARCHITECTURE.md) §3–§5. The built-in
`ticket_to_mr` workflow is the graph equivalent of `solve_ticket`,
node-for-node (see §"Migrating" below).

**Status (2026-09-04 review, decision #2): FROZEN now, DELETED at
v0.3.** No new features land here — only fixes needed to keep it
working until removal. `core/followup/` (the MR-babysitting background
worker) is already deleted; its use case shipped as the durable
`ci_babysitter` workflow instead.

## The `d3bs legacy` commands

Every command that only drives the fixed pipeline lives under `d3bs
legacy ...`. The pre-Phase-3 top-level names still work this release as
hidden aliases (so existing scripts don't break) — run `d3bs legacy
--help` for the canonical list. Every invocation, either way, prints a
one-line deprecation notice to stderr.

| Command | Old top-level name | Purpose |
|---|---|---|
| `d3bs legacy solve <ticket>` | `d3bs solve` | Run the 6-stage pipeline; open an MR. |
| `d3bs legacy comments <mr>` | `d3bs comments` | Process unresolved review comments on an MR. |
| `d3bs legacy run <preset> <target>` | `d3bs run` | Named mini-pipeline: `analyze`, `explore`, `enrich-mr`. |
| `d3bs legacy agent run <agent>` | `d3bs agent run` | Invoke one built-in agent outside the pipeline. |
| `d3bs legacy pipelines` | `d3bs pipelines` | List built-in pipeline YAMLs. |
| `d3bs legacy daemon start` / `status` | `d3bs daemon start` / `status` | The legacy webhook server + worker pool. |

`d3bs agents` (list built-in agent *definitions*) is NOT legacy — agent
nodes in graph workflows reference the same `BUILTIN_AGENTS` catalog, so
that command stays at the top level.

## Removal at v0.3

At v0.3 the following are deleted outright: `orchestrator.py`,
`daemon.py`, `core/worker.py`, `core/queue.py`, `core/webhooks/`,
`core/pipeline.py`, `core/stage_runner.py`, `agent_runner.py`,
`init_flow.py`'s pipeline-specific steps, `pipelines/`, the `d3bs
legacy` command group and every hidden alias, and this document. The
stage-resolution primitives the graph engine also needs
(`StageSpec`/`StageResult`/`StageRunner`/`PipelineError`/`resolve_ref`)
already live in `core/workflow/stage.py` (moved there in Phase 3, PR
3.1) and are unaffected by the v0.3 deletion.

## Migrating to graph workflows

The built-in `ticket_to_mr` workflow reproduces `solve_ticket` exactly,
plus the infrastructure steps the legacy orchestrator did inline in
Python (workspace setup, git branch/commit/push, MR open, ticket
link-back) as explicit, inspectable nodes:

```bash
# legacy
d3bs legacy solve PROJ-123 --repo team/app

# graph workflow — same outcome, resumable, inspectable mid-run
d3bs workflow run ticket_to_mr \
  --input ticket_id=PROJ-123 \
  --input repo_host=gitlab.example.com \
  --input repo_path=team/app
d3bs workflow status <run-id>
```

Differences worth knowing before you switch:

- **Real feedback edges.** The legacy `validator → implementer` retry
  was schema-only (`retry.feedback_to`, run in Python); the graph has an
  actual edge (`validator --failed--> implementer`, bounded by
  `max_fires`).
- **`--skip-tests` → `$trigger.skip_tests`.** Same effect (bypass the
  validator), expressed as an `edge_mode: first` choice on
  `diff_capture`'s outgoing edges rather than a stage-level `skip_if`.
- **Escalation is a node, not a side effect.** Every failure routes to
  a `needs_human` action node instead of a special-cased Python branch.
- **`d3bs comments`** → post-MR review-comment handling is not yet a
  built-in workflow; file an issue if you need it before v0.3.

For anything not covered here, `d3bs workflow export ticket_to_mr --out
./pack` renders the full node graph as a runbook you can read
top-to-bottom.

## History

The original, detailed design doc (agent/orchestrator responsibility
split, the security boundary, the `$event`/`$stages` data-flow
language, caching tiers, branch/commit conventions) is preserved at
[`docs/archive/legacy-pipeline-2026-08.md`](archive/legacy-pipeline-2026-08.md)
for reference. It describes an already-frozen system — do not use it to
plan new work.
