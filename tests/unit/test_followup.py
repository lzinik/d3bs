"""Tests for the followup-agents subsystem (store, tasks, scheduler).

Strategy:
  - Store: in-memory SQLite, exercise CRUD + status transitions.
  - Tasks: mocked GitLabClient — verify the decision matrix is right.
  - Scheduler: NoopDispatcher + a hand-rolled fake task — verify the
    locking, advisory-lock-per-MR, and the action dispatch logic.

Tasks themselves are deterministic (no LLM call), so this whole file
runs in well under a second.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from d3bs.core.config import DevflowConfig
from d3bs.core.followup import (
    FollowupAction,
    FollowupRecord,
    FollowupScheduler,
    FollowupStore,
    MRCIWatcher,
    MRMergeReadiness,
    MRRebaseWatcher,
)
from d3bs.core.followup.scheduler import NoopDispatcher


# ===========================================================================
#  FollowupStore — persistence
# ===========================================================================


@pytest.fixture
def store() -> FollowupStore:
    """Fresh in-memory SQLite store per test."""
    return FollowupStore(":memory:")


def _record(**overrides: Any) -> FollowupRecord:
    base = dict(
        mr_id="42",
        repo_path="team/app",
        repo_host="gitlab.example.com",
        branch_name="d3bs/PROJ-1-thing",
        ticket_id="PROJ-1",
    )
    base.update(overrides)
    return FollowupRecord(**base)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_store_init_idempotent(store: FollowupStore) -> None:
    await store.init()
    await store.init()  # second call is a no-op


@pytest.mark.asyncio
async def test_store_add_and_get(store: FollowupStore) -> None:
    rec = _record()
    await store.add(rec)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.mr_id == "42"
    assert fetched.branch_name == "d3bs/PROJ-1-thing"
    assert fetched.status == "watching"


@pytest.mark.asyncio
async def test_store_get_missing_returns_none(store: FollowupStore) -> None:
    f = await store.get(repo_host="x", repo_path="y/z", mr_id="999")
    assert f is None


@pytest.mark.asyncio
async def test_store_replace_via_add(store: FollowupStore) -> None:
    """add() with the same composite key replaces (INSERT OR REPLACE)."""
    await store.add(_record(branch_name="old-name"))
    await store.add(_record(branch_name="new-name"))
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.branch_name == "new-name"


@pytest.mark.asyncio
async def test_store_update_persists_status(store: FollowupStore) -> None:
    rec = _record()
    await store.add(rec)
    rec.status = "merged"
    rec.failure_streak = 7
    rec.metadata = {"foo": "bar"}
    await store.update(rec)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.status == "merged"
    assert fetched.failure_streak == 7
    assert fetched.metadata == {"foo": "bar"}


@pytest.mark.asyncio
async def test_store_list_active_excludes_terminal_statuses(
    store: FollowupStore,
) -> None:
    await store.add(_record(mr_id="1"))
    rec_merged = _record(mr_id="2")
    rec_merged.status = "merged"
    await store.add(rec_merged)
    rec_closed = _record(mr_id="3")
    rec_closed.status = "closed"
    await store.add(rec_closed)
    rec_escalated = _record(mr_id="4")
    rec_escalated.status = "escalated"
    await store.add(rec_escalated)

    active = await store.list_active()
    assert {r.mr_id for r in active} == {"1"}


@pytest.mark.asyncio
async def test_store_list_active_oldest_polled_first(store: FollowupStore) -> None:
    now = datetime.now(timezone.utc)
    await store.add(_record(mr_id="1", last_polled_at=now))
    await store.add(_record(mr_id="2", last_polled_at=now - timedelta(hours=1)))
    await store.add(_record(mr_id="3", last_polled_at=now - timedelta(hours=2)))

    active = await store.list_active()
    assert [r.mr_id for r in active] == ["3", "2", "1"]


@pytest.mark.asyncio
async def test_store_count_by_status(store: FollowupStore) -> None:
    await store.add(_record(mr_id="1"))
    rec = _record(mr_id="2")
    rec.status = "merged"
    await store.add(rec)
    counts = await store.count_by_status()
    assert counts == {"watching": 1, "merged": 1}


# ===========================================================================
#  MRCIWatcher
# ===========================================================================


def _gitlab_with(**methods: Any) -> Any:
    """MagicMock with each name → an AsyncMock returning the given value/side_effect."""
    m = MagicMock()
    for name, val in methods.items():
        if isinstance(val, BaseException):
            setattr(m, name, AsyncMock(side_effect=val))
        else:
            setattr(m, name, AsyncMock(return_value=val))
    return m


_DUMMY_CONFIG = DevflowConfig(providers={})


@pytest.mark.asyncio
async def test_ci_watcher_success_is_noop() -> None:
    task = MRCIWatcher()
    gitlab = _gitlab_with(latest_pipeline_status="success")
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason == "ci_green"


@pytest.mark.asyncio
async def test_ci_watcher_running_is_noop() -> None:
    task = MRCIWatcher()
    for state in ("running", "pending", "created", "preparing", "waiting_for_resource"):
        gitlab = _gitlab_with(latest_pipeline_status=state)
        action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
        assert action.decision == "noop", f"state={state}"
        assert action.reason == "ci_in_progress"


@pytest.mark.asyncio
async def test_ci_watcher_first_failure_remediates() -> None:
    task = MRCIWatcher()
    gitlab = _gitlab_with(latest_pipeline_status="failed")
    rec = _record(failure_streak=0)
    action = await task.check(rec, _DUMMY_CONFIG, gitlab)
    assert action.decision == "remediate"
    assert action.metadata.get("remediation") == "fix_ci"


@pytest.mark.asyncio
async def test_ci_watcher_repeated_failure_escalates() -> None:
    task = MRCIWatcher(max_failures_before_escalate=3)
    gitlab = _gitlab_with(latest_pipeline_status="failed")
    rec = _record(failure_streak=2)  # next failure makes 3
    action = await task.check(rec, _DUMMY_CONFIG, gitlab)
    assert action.decision == "escalate"
    assert action.reason == "ci_failed_repeatedly"


@pytest.mark.asyncio
async def test_ci_watcher_no_pipeline_yet_is_noop() -> None:
    task = MRCIWatcher()
    gitlab = _gitlab_with(latest_pipeline_status=None)
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason == "no_pipeline_yet"


@pytest.mark.asyncio
async def test_ci_watcher_gitlab_error_is_noop_not_failure() -> None:
    """Transient GitLab errors should NOT count as a CI failure."""
    task = MRCIWatcher()
    gitlab = _gitlab_with(latest_pipeline_status=ConnectionError("boom"))
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason == "gitlab_error_transient"


@pytest.mark.asyncio
async def test_ci_watcher_unknown_status_is_noop() -> None:
    task = MRCIWatcher()
    gitlab = _gitlab_with(latest_pipeline_status="some_new_state_we_dont_know")
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason.startswith("unknown_status:")


# ===========================================================================
#  MRRebaseWatcher
# ===========================================================================


@pytest.mark.asyncio
async def test_rebase_watcher_fresh_branch_is_noop() -> None:
    task = MRRebaseWatcher(rebase_threshold=5, escalate_threshold=20)
    gitlab = _gitlab_with(commits_behind_target=2)
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason == "branch_fresh"


@pytest.mark.asyncio
async def test_rebase_watcher_moderate_drift_remediates() -> None:
    task = MRRebaseWatcher(rebase_threshold=5, escalate_threshold=20)
    gitlab = _gitlab_with(commits_behind_target=10)
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "remediate"
    assert action.metadata.get("remediation") == "rebase"


@pytest.mark.asyncio
async def test_rebase_watcher_severe_drift_escalates() -> None:
    task = MRRebaseWatcher(rebase_threshold=5, escalate_threshold=20)
    gitlab = _gitlab_with(commits_behind_target=42)
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "escalate"
    assert action.reason == "branch_too_far_behind"


@pytest.mark.asyncio
async def test_rebase_watcher_gitlab_error_is_noop() -> None:
    task = MRRebaseWatcher()
    gitlab = _gitlab_with(commits_behind_target=ConnectionError("boom"))
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"


# ===========================================================================
#  MRMergeReadiness
# ===========================================================================


@pytest.mark.asyncio
async def test_merge_readiness_merged_terminates() -> None:
    task = MRMergeReadiness()
    gitlab = _gitlab_with(fetch_mr_state={"state": "merged"})
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "terminate"
    assert action.metadata.get("terminal_status") == "merged"


@pytest.mark.asyncio
async def test_merge_readiness_closed_terminates() -> None:
    task = MRMergeReadiness()
    gitlab = _gitlab_with(fetch_mr_state={"state": "closed"})
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "terminate"
    assert action.metadata.get("terminal_status") == "closed"


@pytest.mark.asyncio
async def test_merge_readiness_conflicts_defer_to_rebase_watcher() -> None:
    task = MRMergeReadiness()
    gitlab = _gitlab_with(
        fetch_mr_state={"state": "opened", "has_conflicts": True}
    )
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"


@pytest.mark.asyncio
async def test_merge_readiness_auto_merge_when_enabled() -> None:
    task = MRMergeReadiness(auto_merge_when_approved=True)
    gitlab = _gitlab_with(
        fetch_mr_state={
            "state": "opened",
            "has_conflicts": False,
            "merge_status": "can_be_merged",
            "approved": True,
        }
    )
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "remediate"
    assert action.metadata.get("remediation") == "auto_merge"


@pytest.mark.asyncio
async def test_merge_readiness_auto_merge_disabled_by_default() -> None:
    task = MRMergeReadiness()  # auto_merge_when_approved defaults to False
    gitlab = _gitlab_with(
        fetch_mr_state={
            "state": "opened",
            "has_conflicts": False,
            "merge_status": "can_be_merged",
            "approved": True,
        }
    )
    action = await task.check(_record(), _DUMMY_CONFIG, gitlab)
    assert action.decision == "noop"
    assert action.reason == "awaiting_merge"


# ===========================================================================
#  Scheduler — locking, dispatch, lifecycle
# ===========================================================================


class _FakeTask:
    """Custom task whose decision is set per-call by the test."""

    name = "FakeTask"
    interval_seconds = 60
    max_failures_before_escalate = 3

    def __init__(self, decisions: list[FollowupAction]) -> None:
        # Each call pops one from the queue (so successive ticks can vary).
        self._decisions = list(decisions)
        self.calls: list[FollowupRecord] = []

    async def check(
        self, record: FollowupRecord, config: Any, gitlab: Any
    ) -> FollowupAction:
        self.calls.append(record)
        if not self._decisions:
            return FollowupAction(decision="noop", reason="exhausted")
        return self._decisions.pop(0)


@pytest.mark.asyncio
async def test_scheduler_noop_updates_last_polled() -> None:
    store = FollowupStore(":memory:")
    rec = _record()
    await store.add(rec)

    task = _FakeTask([FollowupAction(decision="noop", reason="testing")])
    scheduler = FollowupScheduler(
        store=store,
        tasks=[task],
        config=_DUMMY_CONFIG,
        gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host=rec.repo_host, repo_path=rec.repo_path, mr_id=rec.mr_id
    )
    assert fetched is not None
    assert fetched.status == "watching"
    assert fetched.last_polled_at >= rec.last_polled_at


@pytest.mark.asyncio
async def test_scheduler_terminate_marks_record() -> None:
    store = FollowupStore(":memory:")
    await store.add(_record())

    task = _FakeTask([
        FollowupAction(
            decision="terminate",
            reason="merged",
            metadata={"terminal_status": "merged"},
        )
    ])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.status == "merged"


@pytest.mark.asyncio
async def test_scheduler_escalate_marks_record() -> None:
    store = FollowupStore(":memory:")
    await store.add(_record())

    task = _FakeTask([FollowupAction(decision="escalate", reason="fail")])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.status == "escalated"


@pytest.mark.asyncio
async def test_scheduler_remediate_calls_dispatcher() -> None:
    store = FollowupStore(":memory:")
    await store.add(_record())

    task = _FakeTask([
        FollowupAction(
            decision="remediate",
            reason="ci_fail",
            metadata={"remediation": "fix_ci"},
        )
    ])
    dispatcher = NoopDispatcher()
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=dispatcher,
    )
    await scheduler._tick(task)
    assert len(dispatcher.calls) == 1
    kind, mr_id, action = dispatcher.calls[0]
    assert kind == "fix_ci"
    assert mr_id == "42"


@pytest.mark.asyncio
async def test_scheduler_remediate_failure_increments_streak() -> None:
    """A dispatcher returning False bumps failure_streak."""
    store = FollowupStore(":memory:")
    await store.add(_record())

    task = _FakeTask([
        FollowupAction(
            decision="remediate", reason="fail",
            metadata={"remediation": "fix_ci"},
        )
    ])

    class _FailingDispatcher:
        async def dispatch(self, kind: str, record: FollowupRecord, action: Any) -> bool:
            return False

    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=_FailingDispatcher(),
    )
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.failure_streak == 1


@pytest.mark.asyncio
async def test_scheduler_remediate_success_resets_streak() -> None:
    store = FollowupStore(":memory:")
    rec = _record()
    rec.failure_streak = 2
    await store.add(rec)

    task = _FakeTask([
        FollowupAction(
            decision="remediate", reason="ok",
            metadata={"remediation": "fix_ci"},
        )
    ])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    assert fetched.failure_streak == 0


@pytest.mark.asyncio
async def test_scheduler_per_mr_lock_serialises() -> None:
    """Two concurrent ticks on the same MR run sequentially, not in parallel."""
    store = FollowupStore(":memory:")
    await store.add(_record())

    call_order: list[str] = []

    class _BlockingTask:
        name = "Blocker"
        interval_seconds = 60
        max_failures_before_escalate = 3

        async def check(self, record: FollowupRecord, *_a: Any) -> FollowupAction:
            call_order.append(f"start-{len(call_order)}")
            await asyncio.sleep(0.05)
            call_order.append(f"end-{len(call_order)}")
            return FollowupAction(decision="noop", reason="x")

    task = _BlockingTask()
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    # Drive two ticks concurrently. Per-MR lock should keep them ordered.
    await asyncio.gather(scheduler._tick(task), scheduler._tick(task))
    assert call_order[0].startswith("start-")
    assert call_order[1].startswith("end-")  # first must end before second starts
    assert call_order[2].startswith("start-")
    assert call_order[3].startswith("end-")


@pytest.mark.asyncio
async def test_scheduler_skips_terminated_records() -> None:
    """If a record went to merged between list_active() and the lock, we skip."""
    store = FollowupStore(":memory:")
    rec = _record()
    rec.status = "merged"  # already terminal
    # Force-add as 'merged' — list_active() won't return it, but if we call
    # _process_record directly with a stale 'watching' copy, the re-fetch
    # inside _tick should observe 'merged' and skip.
    await store.add(rec)

    task = _FakeTask([FollowupAction(decision="escalate", reason="should-not-fire")])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    # _tick reads list_active() (which excludes merged), so task.check
    # is never called.
    await scheduler._tick(task)
    assert task.calls == []


@pytest.mark.asyncio
async def test_scheduler_start_stop_lifecycle() -> None:
    store = FollowupStore(":memory:")
    task = _FakeTask([])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler.start()
    assert scheduler.live_loops() == 1
    await scheduler.stop()
    assert scheduler.live_loops() == 0
    assert scheduler.stopped


@pytest.mark.asyncio
async def test_scheduler_double_start_raises() -> None:
    store = FollowupStore(":memory:")
    scheduler = FollowupScheduler(
        store=store, tasks=[_FakeTask([])],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=NoopDispatcher(),
    )
    await scheduler.start()
    try:
        with pytest.raises(RuntimeError, match="already started"):
            await scheduler.start()
    finally:
        await scheduler.stop()


@pytest.mark.asyncio
async def test_scheduler_dispatcher_exception_does_not_crash_loop() -> None:
    store = FollowupStore(":memory:")
    await store.add(_record())

    class _CrashingDispatcher:
        async def dispatch(self, kind: str, record: FollowupRecord, action: Any) -> bool:
            raise RuntimeError("dispatcher exploded")

    task = _FakeTask([
        FollowupAction(
            decision="remediate", reason="x",
            metadata={"remediation": "fix_ci"},
        )
    ])
    scheduler = FollowupScheduler(
        store=store, tasks=[task],
        config=_DUMMY_CONFIG, gitlab=MagicMock(),
        dispatcher=_CrashingDispatcher(),
    )
    # Must not raise.
    await scheduler._tick(task)
    fetched = await store.get(
        repo_host="gitlab.example.com", repo_path="team/app", mr_id="42"
    )
    assert fetched is not None
    # Crash counts as a failure → streak should bump.
    assert fetched.failure_streak == 1
