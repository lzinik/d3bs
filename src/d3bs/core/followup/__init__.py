"""Follow-up agents — keep watching MRs after the pipeline opens them.

The 6-stage `solve_ticket` pipeline ends when an MR is opened. In real
life, the MR isn't done at "opened":

  - It needs CI to go green.
  - It might need a rebase if main moves.
  - It needs to handle review comments.
  - It needs to actually land (merge).

This package provides the scheduler + store + task plugins that watch
each open MR through to merge / close / human-escalation.

See :doc:`/followup-agents` for the full architecture.
"""

from .scheduler import FollowupScheduler
from .store import FollowupRecord, FollowupStatus, FollowupStore
from .tasks import (
    FollowupAction,
    FollowupTask,
    MRCIWatcher,
    MRMergeReadiness,
    MRRebaseWatcher,
)

__all__ = [
    "FollowupAction",
    "FollowupRecord",
    "FollowupScheduler",
    "FollowupStatus",
    "FollowupStore",
    "FollowupTask",
    "MRCIWatcher",
    "MRMergeReadiness",
    "MRRebaseWatcher",
]
