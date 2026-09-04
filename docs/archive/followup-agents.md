# Followup agents — babysitting MRs to merge

> **📦 ARCHIVED (2026-09-04):** superseded by the shipped `ci_babysitter`
> workflow and its durable timer/checkpoint primitives; the
> `core/followup/` module this doc designed is deleted as part of the
> legacy-pipeline freeze (Phase 3 decision 2 — see
> [`platform-roadmap.md`](../platform-roadmap.md)). Kept for the
> original problem analysis, not as a description of any code that
> still exists.
>
> **Superseded (2026-08):** this design doc predates the graph-workflow
> engine. Its use case shipped as the durable `ci_babysitter` workflow
> (timer parks, checkpoint/resume, budgets) — see
> [`platform-roadmap.md`](../platform-roadmap.md) and `src/d3bs/workflows/`.
> Kept for the original problem analysis.

## The problem

Today, `solve_ticket` runs the 6-stage pipeline, opens an MR, and stops.
Real production reality: an MR isn't done at "opened". It needs:

1. **CI to go green.** If the project's CI fails, somebody has to fix it.
2. **Stay rebased.** If `main` moves, the branch may need a rebase.
3. **Respond to review comments.** Reviewers ask questions, request
   changes, point out issues. Today this is webhook-driven via
   `handle_comments`, which only fires when GitLab pushes an event.
4. **Land.** Eventually it should merge — possibly with auto-merge,
   possibly with a human's "approve" click.

A human currently watches all four. d3bs leaves the user holding the bag.

The "follow-up agents" are background workers inside the d3bs daemon that
babysit each open MR through to one of these terminal states:

- **merged** ✓ — the goal
- **closed** ✗ — abandoned
- **escalated** ⚠ — needs human; pause polling

They run on intervals, not webhooks, so they work in environments without
webhook configuration AND they catch state changes the webhook system
might miss (e.g. an admin force-merging from another tool).

## Architecture

```
┌─────────────────┐      ┌───────────────────┐      ┌─────────────────┐
│  solve_ticket   │─────►│   FollowupStore   │◄─────│  FollowupRunner │
│ (opens the MR)  │      │   (persistent     │      │  (cron-driven)  │
└─────────────────┘      │    SQLite)        │      └────────┬────────┘
                         └───────────────────┘               │
                                                              ▼
                                  ┌───────────────────────────────────────┐
                                  │   FollowupTask plugins (one per       │
                                  │   concern)                            │
                                  │                                        │
                                  │   • MRCIWatcher       (every 5 min)   │
                                  │   • MRRebaseWatcher   (every 30 min)  │
                                  │   • MRCommentPoller   (every 10 min)  │
                                  │   • MRMergeReadiness  (every 5 min)   │
                                  │                                        │
                                  └───────────────────────────────────────┘
```

### Key types

```python
# src/d3bs/core/followup/store.py

@dataclass
class FollowupRecord:
    mr_id: str
    repo_path: str            # "team/app"
    repo_host: str            # "gitlab.example.com"
    branch_name: str
    ticket_id: str | None
    opened_at: datetime
    last_polled_at: datetime
    status: Literal["watching", "merged", "closed", "escalated"]
    failure_streak: int       # consecutive remediation attempts that failed
    metadata: dict[str, Any]  # task-specific state (last CI status, last commit, etc.)
```

### FollowupTask Protocol

```python
# src/d3bs/core/followup/tasks.py

class FollowupTask(Protocol):
    name: str
    interval_seconds: int
    max_failures_before_escalate: int  # default 3

    async def check(
        self,
        record: FollowupRecord,
        config: DevflowConfig,
        gitlab: GitLabClient,
    ) -> FollowupAction:
        """Return what to do.  No side effects beyond reading."""

@dataclass
class FollowupAction:
    decision: Literal["noop", "remediate", "escalate", "terminate"]
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)
```

The Task does the **detection**. The Runner does the **action**:

- `noop` → update `last_polled_at`, no other action
- `remediate` → trigger a corrective pipeline (e.g. `solve_ticket` with
  task_type="fix_ci", scoped to the failing job)
- `escalate` → post a "needs human" comment, set `status=escalated`,
  stop polling
- `terminate` → set `status=merged|closed`, stop polling

### Why a Task ≠ an LLM agent

Important nuance: most Tasks are deterministic code, NOT LLM calls.

- `MRCIWatcher.check`: hits GitLab's `/projects/:id/merge_requests/:iid/pipelines`
  endpoint, returns the latest pipeline status. No LLM needed.
- `MRRebaseWatcher.check`: counts commits behind main. No LLM needed.
- `MRCommentPoller.check`: lists unresolved discussions. No LLM needed.

Only the **remediation** uses an LLM — and remediation reuses the
existing pipelines (`solve_ticket`, `handle_comments`). The Tasks are
the thin polling layer that decides *when* to invoke the LLM-backed
work.

This is the LLM-decides-orchestrator-acts principle applied recursively.

## Built-in tasks

### `MRCIWatcher` — every 5 min

- Hits `/projects/:id/merge_requests/:iid/pipelines?per_page=1`
- If status `success` → noop (nothing to do)
- If status `running` / `pending` → noop (wait it out)
- If status `failed`:
  - Count consecutive failures
  - If `failures < 3`: trigger a `solve_ticket(ticket_id, repo, task_type="fix_ci_failure", ci_log_url=...)` with the failing job's log URL as context
  - If `failures >= 3`: escalate

### `MRRebaseWatcher` — every 30 min

- Compares `merge_request.diff_refs.base_sha` to current `main` HEAD
- If branch is < 5 commits behind → noop
- If branch is 5–20 commits behind → trigger a `rebase_branch` action (deterministic git rebase, no LLM)
- If branch is > 20 commits behind → escalate (likely a stale ticket; ask human)

### `MRCommentPoller` — every 10 min

- Hits the same endpoint `handle_comments` uses, but on a polling cadence
- For environments without webhooks (corporate firewalls, etc.)
- If new unresolved comments → invoke `handle_comments`
- Idempotent via a `last_seen_comment_id` field on the FollowupRecord

### `MRMergeReadiness` — every 5 min

- Checks `merge_request.has_conflicts`, `merge_request.merge_status`,
  approval state
- If green + approved + auto-merge enabled → trigger `gitlab.merge(mr_id)`
- If green + approved but auto-merge disabled → noop (human will merge)
- If green but unapproved for > 24h → post a polite "ping" comment ONCE

## Scheduling

The `FollowupScheduler` runs as a background task inside the daemon's
event loop. It uses `asyncio.create_task` per registered task; each task
sleeps `interval_seconds` between iterations.

```python
class FollowupScheduler:
    def __init__(self, store: FollowupStore, tasks: list[FollowupTask], ...):
        ...

    async def start(self):
        for task in self._tasks:
            asyncio.create_task(self._run_task_loop(task))

    async def _run_task_loop(self, task: FollowupTask):
        while not self._stopped:
            try:
                records = await self._store.list_active(task.name)
                for record in records:
                    action = await task.check(record, self._config, self._gitlab)
                    await self._dispatch(action, record, task)
            except Exception as e:
                _log.error("Task %s loop failed: %s", task.name, e)
            await asyncio.sleep(task.interval_seconds)
```

## Idempotency + concurrency

- Each MR has a per-record advisory lock (the same pattern as
  `WorkerPool._ticket_locks`). Two tasks can't act on the same MR
  simultaneously.
- Remediation pipelines emit `Devflow-Run-Id` trailers; if a remediation
  was already running we skip a new dispatch.
- A failure-streak counter prevents thrashing: 3 consecutive failed
  remediations on the same concern → escalate, freeze polling.

## Storage

`SQLite` at `<cache_root>/followup.db`. WAL mode. Schema:

```sql
CREATE TABLE followups (
    mr_id TEXT NOT NULL,
    repo_path TEXT NOT NULL,
    repo_host TEXT NOT NULL,
    branch_name TEXT NOT NULL,
    ticket_id TEXT,
    opened_at TEXT NOT NULL,
    last_polled_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'watching',
    failure_streak INTEGER NOT NULL DEFAULT 0,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (repo_host, repo_path, mr_id)
);
CREATE INDEX idx_status ON followups (status);
CREATE INDEX idx_last_polled ON followups (last_polled_at);
```

Same `asyncio.to_thread` access pattern as `IdempotencyStore`.

## Integration with the existing daemon

```python
# In daemon.py:

from d3bs.core.followup import FollowupStore, FollowupScheduler
from d3bs.core.followup.tasks import (
    MRCIWatcher, MRRebaseWatcher, MRCommentPoller, MRMergeReadiness,
)

async def run_daemon(...):
    ...
    followup_store = FollowupStore(db_dir / "followup.db")
    followup_scheduler = FollowupScheduler(
        store=followup_store,
        tasks=[
            MRCIWatcher(interval_seconds=300),
            MRRebaseWatcher(interval_seconds=1800),
            MRCommentPoller(interval_seconds=600),
            MRMergeReadiness(interval_seconds=300),
        ],
        config=config,
    )
    await followup_scheduler.start()
    ...
    # On graceful shutdown, also stop the scheduler.
```

`solve_ticket` registers the new MR with the store after creation:

```python
# Existing code:
mr = await _finalize_mr(...)
# New:
await followup_store.add(FollowupRecord(
    mr_id=str(mr.id),
    repo_path=repo.full_path,
    repo_host=repo.host,
    branch_name=mr.source_branch,
    ticket_id=ticket.id,
    opened_at=datetime.utcnow(),
    last_polled_at=datetime.utcnow(),
    status="watching",
))
```

## Operability

Followup events emit structured logs:

```
event=followup.check       task=MRCIWatcher mr_id=42 repo=team/app status=running
event=followup.remediate   task=MRCIWatcher mr_id=42 repo=team/app reason=ci_failed
event=followup.escalate    task=MRRebaseWatcher mr_id=42 repo=team/app reason=too_far_behind
event=followup.terminate   task=MRMergeReadiness mr_id=42 repo=team/app status=merged
```

`/status` exposes a per-task counter. A new endpoint `GET /followups`
returns the current watch list (gated by `D3BS_DAEMON_API_TOKEN` like
`/status`).

## Adding new tasks (the "future" the user asked about)

Drop a new class implementing `FollowupTask` into
`src/d3bs/core/followup/tasks.py` (or a user-installed plugin), register
it in the daemon config:

```yaml
daemon:
  followup_tasks:
    - MRCIWatcher
    - MRRebaseWatcher
    - MRCommentPoller
    - MRMergeReadiness
    - YourCustomTask     # auto-discovered from a registered plugin
```

Examples of future tasks d3bs could ship:

- **`MRFlakyTestRetrier`** — when CI fails on a test that's known to be
  flaky, retry the pipeline once before assuming a real failure
- **`MRLabelSweeper`** — auto-add labels based on changed files
  (`backend`, `frontend`, `db-migration`)
- **`MRCommitSquasher`** — pre-merge, squash any noisy "fix typo" /
  "address review" commits into the original commit per Conventional
  Commits convention
- **`MRDescriptionEnricher`** — periodically improve the MR description
  based on review comments and current diff state
- **`MRAgeNotifier`** — ping the assignee on Slack if the MR has been
  open > 7 days without merge

Each is a 50–200 LOC plugin against the FollowupTask protocol.

## What's NOT in scope here

- **Cross-MR coordination.** Each task acts on one MR at a time. No "if
  these 3 MRs all need rebase, do them in this order" logic.
- **Auto-merge with passing tests but no human approval.** That's a
  policy decision per organization. We ship the building blocks but
  default to "wait for human approval before merge".
- **GitHub support.** Initial implementation is GitLab-only. The
  `RepoProvider` ABC is the extension point.

## Verification

1. Unit: each task's `check()` exhaustively tested with mocked GitLab responses.
2. Integration: full scheduler cycle with a mocked store + 1 fixture MR.
3. Soak: nightly runs against a real fixture repo with simulated CI
   failures, rebase pressure, and review comments. Validate that all
   four built-in tasks converge to the right action.
