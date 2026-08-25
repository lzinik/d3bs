# Hosted sandbox decision (Phase 5): Fargate task-per-run, behind the existing seam

*The decision the roadmap deferred to Phase 5 ("made here, not before").
Decision only — no cloud implementation ships this phase.*

## Scope of the problem (narrowed)

The June doc treated cloud sandboxing as the load-bearing center. The
platform pivot shrank it (platform-roadmap.md §10): **only hosted
code-editing workflows need cloud isolation.** Watchers and triage
workflows run no user code; export mode inherits the user's own harness
environment. Phase 5's tenancy work already isolates the remaining
shared surfaces on a worker host: per-tenant `run_root` and
`cache_root` (0700) closed the cross-tenant warm-clone read path.

## The decision

**Fargate task-per-run** for hosted code-editing workflows, behind the
seam that already exists: the injectable `Sandbox` ABC
(`core/sandbox/__init__.py`) + `sandbox_factory` (`build_runtime` /
`tenant_runtime`).

- Each code-editing run launches one ephemeral task that *is* the
  sandbox; the agent loop runs inside it; the worker host needs **no
  Docker socket** (today's `docker exec` Bash rewrite in
  `core/hooks.py` assumes one — effectively root on the node — and is
  the main thing task-per-run removes).
- Task/VM-level isolation per run; scale-to-zero; a task-launch API
  (`RunTask`) replaces container lifecycle management; orphan reaping
  becomes a tag-scoped sweep.
- `DockerSandbox` stays the local/CI reference implementation behind
  the same interface — the soak suite's LocalSandbox precedent shows
  the contract holds across implementations.

## What changes when it's built (not now)

1. The in-task exec model: `hooks.py`'s Bash rewrite and the 1:1
   host-path identity assume the agent process and workspace share a
   filesystem. In task-per-run the agent loop itself moves into the
   task, so the hooks simplify rather than grow (a focused spike, per
   the June doc's own risk note).
2. Pre-baked sandbox image with git included (`_ensure_git`'s
   apt-get-at-runtime is unacceptable with `network none`).
3. The workspace-never-survives-park invariant is preserved by task
   ephemerality — parking tears the task down exactly as `destroy()`
   does today.
4. The residual double-driver lease window (docs/hosted.md) closes
   fully: one task per run is a hard mutual exclusion.

## Rejected

- **CodeBuild as primary** — build-oriented exec model fights the
  edit→test→fix loop (June doc §6).
- **EC2+Docker forever** — host patching burden and process-level
  isolation; acceptable as a private-beta bridge only.
- **Sandboxing every workflow** — watchers don't execute user code;
  taxing them with task startup latency buys nothing.
