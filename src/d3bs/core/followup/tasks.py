"""Followup tasks — one per concern (CI, rebase, comments, mergeability).

Each task is a thin polling layer:
  - ``check()`` reads state from GitLab and returns a structured action.
  - The Runner (``scheduler.py``) does the actual side-effect dispatch.

This separation keeps tasks testable with mocked GitLab clients and
keeps remediation logic centralized in the Scheduler / Orchestrator.

Most tasks are deterministic (no LLM call). Remediation, when needed,
re-uses the existing pipelines (``solve_ticket``, ``handle_comments``).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Protocol

if TYPE_CHECKING:
    from ..config import DevflowConfig
    from ..providers.gitlab import GitLabClient
    from .store import FollowupRecord

_log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
#  Action protocol
# ---------------------------------------------------------------------------


FollowupDecision = Literal["noop", "remediate", "escalate", "terminate"]


@dataclass
class FollowupAction:
    """What the Scheduler should do next on this MR.

    The Task only DECIDES; it never mutates anything. The Runner
    interprets the decision:

      - ``noop``: just bump ``last_polled_at``.
      - ``remediate``: dispatch a corrective pipeline. The kind is in
        ``metadata["remediation"]`` (e.g. ``"fix_ci"``, ``"rebase"``,
        ``"handle_comments"``).
      - ``escalate``: post a "needs human" comment, set status=escalated,
        stop polling.
      - ``terminate``: set status=merged|closed, stop polling. The
        ``metadata["terminal_status"]`` says which.
    """

    decision: FollowupDecision
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
#  Task protocol
# ---------------------------------------------------------------------------


class FollowupTask(Protocol):
    """Contract every followup task implements.

    Concrete classes are NOT subclasses of this Protocol — typing.Protocol
    is structural. Any class with the right attribute + method shape
    satisfies it.
    """

    name: str
    interval_seconds: int
    max_failures_before_escalate: int

    async def check(
        self,
        record: FollowupRecord,
        config: DevflowConfig,
        gitlab: GitLabClient,
    ) -> FollowupAction: ...


# ---------------------------------------------------------------------------
#  Built-in: MRCIWatcher
# ---------------------------------------------------------------------------


@dataclass
class MRCIWatcher:
    """Polls the latest pipeline status on the MR.

    Decision matrix:

      - ``success`` → ``noop`` (nothing to do).
      - ``running`` / ``pending`` / ``created`` → ``noop`` (wait it out).
      - ``canceled`` / ``skipped`` → ``noop`` (operator-driven).
      - ``failed`` (first or second time): ``remediate`` (kind=``fix_ci``).
      - ``failed`` (>= ``max_failures_before_escalate`` consecutive): ``escalate``.

    Consecutive-failure counting is done by the Runner via
    ``record.failure_streak`` — Tasks are stateless.
    """

    name: str = "MRCIWatcher"
    interval_seconds: int = 300  # 5 min
    max_failures_before_escalate: int = 3

    async def check(
        self,
        record: FollowupRecord,
        config: DevflowConfig,  # noqa: ARG002 — interface compatibility
        gitlab: GitLabClient,
    ) -> FollowupAction:
        # Build the RepoRef from the record. We don't import RepoRef at
        # module scope to avoid circular imports.
        from ..providers import RepoRef

        repo = RepoRef(
            host=record.repo_host,
            namespace="/".join(record.repo_path.split("/")[:-1]),
            name=record.repo_path.split("/")[-1],
        )
        try:
            status = await gitlab.latest_pipeline_status(repo, mr_id=record.mr_id)
        except Exception as e:  # noqa: BLE001 — never crash the loop on transient failures
            _log.warning(
                "MRCIWatcher: GitLab error on %s !%s: %s",
                record.repo_path,
                record.mr_id,
                e,
            )
            return FollowupAction(
                decision="noop",
                reason="gitlab_error_transient",
                metadata={"error": str(e)[:200]},
            )

        if status is None:
            # No pipeline yet — common right after MR creation.
            return FollowupAction(decision="noop", reason="no_pipeline_yet")

        if status in ("success",):
            return FollowupAction(
                decision="noop",
                reason="ci_green",
                metadata={"pipeline_status": status},
            )

        if status in ("running", "pending", "created", "preparing", "waiting_for_resource"):
            return FollowupAction(
                decision="noop",
                reason="ci_in_progress",
                metadata={"pipeline_status": status},
            )

        if status in ("canceled", "skipped", "manual"):
            # Operator-driven states — we don't react.
            return FollowupAction(
                decision="noop",
                reason="ci_operator_state",
                metadata={"pipeline_status": status},
            )

        if status == "failed":
            if record.failure_streak + 1 >= self.max_failures_before_escalate:
                return FollowupAction(
                    decision="escalate",
                    reason="ci_failed_repeatedly",
                    metadata={
                        "pipeline_status": status,
                        "failure_streak": record.failure_streak + 1,
                    },
                )
            return FollowupAction(
                decision="remediate",
                reason="ci_failed",
                metadata={
                    "remediation": "fix_ci",
                    "pipeline_status": status,
                    "failure_streak": record.failure_streak + 1,
                },
            )

        # Unknown status — treat conservatively, just noop and log.
        _log.info("MRCIWatcher: unknown pipeline status %r", status)
        return FollowupAction(
            decision="noop",
            reason=f"unknown_status:{status}",
            metadata={"pipeline_status": status},
        )


# ---------------------------------------------------------------------------
#  Built-in: MRRebaseWatcher
# ---------------------------------------------------------------------------


@dataclass
class MRRebaseWatcher:
    """Detects branches that have drifted behind main.

    Counts commits in main-not-in-branch.

      - 0–4 commits behind: noop (no need to rebase yet).
      - 5–19 commits behind: remediate (kind=``rebase``, deterministic — no LLM).
      - >= 20 commits behind: escalate (likely a stale ticket; ask human).

    Threshold values are fields, so they're easy to tune per-deployment.
    """

    name: str = "MRRebaseWatcher"
    interval_seconds: int = 1800  # 30 min
    max_failures_before_escalate: int = 3
    rebase_threshold: int = 5
    escalate_threshold: int = 20

    async def check(
        self,
        record: FollowupRecord,
        config: DevflowConfig,  # noqa: ARG002
        gitlab: GitLabClient,
    ) -> FollowupAction:
        from ..providers import RepoRef

        repo = RepoRef(
            host=record.repo_host,
            namespace="/".join(record.repo_path.split("/")[:-1]),
            name=record.repo_path.split("/")[-1],
        )
        try:
            behind = await gitlab.commits_behind_target(
                repo, mr_id=record.mr_id
            )
        except Exception as e:  # noqa: BLE001
            _log.warning(
                "MRRebaseWatcher: GitLab error on %s !%s: %s",
                record.repo_path,
                record.mr_id,
                e,
            )
            return FollowupAction(
                decision="noop",
                reason="gitlab_error_transient",
                metadata={"error": str(e)[:200]},
            )

        if behind < self.rebase_threshold:
            return FollowupAction(
                decision="noop",
                reason="branch_fresh",
                metadata={"commits_behind": behind},
            )
        if behind >= self.escalate_threshold:
            return FollowupAction(
                decision="escalate",
                reason="branch_too_far_behind",
                metadata={
                    "commits_behind": behind,
                    "escalate_threshold": self.escalate_threshold,
                },
            )
        return FollowupAction(
            decision="remediate",
            reason="rebase_needed",
            metadata={"remediation": "rebase", "commits_behind": behind},
        )


# ---------------------------------------------------------------------------
#  Built-in: MRMergeReadiness
# ---------------------------------------------------------------------------


@dataclass
class MRMergeReadiness:
    """Watches for terminal states + ready-to-auto-merge.

    Decision matrix:

      - MR.state == "merged" → terminate (status=merged).
      - MR.state == "closed" → terminate (status=closed).
      - MR.has_conflicts → noop (the rebase watcher will handle it).
      - MR.merge_status == "can_be_merged" + approved + auto_merge enabled
        → remediate (kind=``auto_merge``).
      - Otherwise → noop.

    We deliberately do NOT auto-merge without an explicit policy flag —
    that's the kind of action that needs an organization-level decision.
    """

    name: str = "MRMergeReadiness"
    interval_seconds: int = 300  # 5 min
    max_failures_before_escalate: int = 3
    auto_merge_when_approved: bool = False

    async def check(
        self,
        record: FollowupRecord,
        config: DevflowConfig,  # noqa: ARG002
        gitlab: GitLabClient,
    ) -> FollowupAction:
        from ..providers import RepoRef

        repo = RepoRef(
            host=record.repo_host,
            namespace="/".join(record.repo_path.split("/")[:-1]),
            name=record.repo_path.split("/")[-1],
        )
        try:
            mr_state = await gitlab.fetch_mr_state(repo, mr_id=record.mr_id)
        except Exception as e:  # noqa: BLE001
            _log.warning(
                "MRMergeReadiness: GitLab error on %s !%s: %s",
                record.repo_path,
                record.mr_id,
                e,
            )
            return FollowupAction(
                decision="noop",
                reason="gitlab_error_transient",
                metadata={"error": str(e)[:200]},
            )

        state = mr_state.get("state")
        if state == "merged":
            return FollowupAction(
                decision="terminate",
                reason="mr_merged",
                metadata={"terminal_status": "merged"},
            )
        if state == "closed":
            return FollowupAction(
                decision="terminate",
                reason="mr_closed",
                metadata={"terminal_status": "closed"},
            )

        if mr_state.get("has_conflicts"):
            return FollowupAction(
                decision="noop",
                reason="has_conflicts_rebase_watcher_will_handle",
            )

        merge_status = mr_state.get("merge_status")
        approved = mr_state.get("approved", False)
        if (
            self.auto_merge_when_approved
            and merge_status == "can_be_merged"
            and approved
        ):
            return FollowupAction(
                decision="remediate",
                reason="ready_to_merge",
                metadata={"remediation": "auto_merge"},
            )
        return FollowupAction(decision="noop", reason="awaiting_merge")


__all__ = [
    "FollowupAction",
    "FollowupDecision",
    "FollowupTask",
    "MRCIWatcher",
    "MRMergeReadiness",
    "MRRebaseWatcher",
]
