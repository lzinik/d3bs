"""Tests for ``d3bs.core.cache.locks.flock_ctx``.

Concurrency contract (verified here):

  * An exclusive lock in one coroutine blocks another exclusive acquisition
    in a concurrent coroutine until released.
  * Shared locks don't block each other — two readers coexist.
  * A shared lock held by one coroutine prevents an exclusive lock from
    acquiring until the shared lock is released.
  * Timeout fires cleanly and raises ``LockTimeoutError`` with the path
    and the timeout value on the exception.
  * The kernel-level lock is released when the process that opened the
    descriptor exits (not asserted here — trivially true via ``flock``
    semantics; see the module docstring).
  * Lock-file creation is idempotent — re-entering ``flock_ctx`` on the
    same path doesn't touch file contents or leave new artefacts.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest

from d3bs.core.cache.locks import LockTimeoutError, flock_ctx


pytestmark = pytest.mark.asyncio


# ----------------------------------------------------------------------------
#  Basic lifecycle
# ----------------------------------------------------------------------------


async def test_exclusive_lock_acquires_and_releases(tmp_path: Path) -> None:
    """Single owner, no contention — should succeed immediately."""
    lock_file = tmp_path / ".lock"
    async with flock_ctx(lock_file, exclusive=True, timeout_seconds=1.0):
        # Critical section. Lock file should exist and be empty.
        assert lock_file.is_file()
        assert lock_file.stat().st_size == 0

    # After release: the file is still there (by design) but any re-entry
    # should succeed immediately.
    async with flock_ctx(lock_file, exclusive=True, timeout_seconds=1.0):
        pass


async def test_lock_file_created_with_mode_600(tmp_path: Path) -> None:
    lock_file = tmp_path / ".lock"
    async with flock_ctx(lock_file, exclusive=True):
        pass
    # On macOS ``os.umask`` may strip mode bits; the test uses the
    # intersection to be portable across CI environments.
    mode = lock_file.stat().st_mode & 0o777
    # At minimum the file should not be world-readable.
    assert (mode & 0o077) == 0, (
        f"lock file mode {oct(mode)} allows non-owner access"
    )


async def test_parent_dir_auto_created(tmp_path: Path) -> None:
    deep = tmp_path / "a" / "b" / "c" / ".lock"
    async with flock_ctx(deep):
        assert deep.exists()
        assert deep.parent.is_dir()


# ----------------------------------------------------------------------------
#  Exclusive contention
# ----------------------------------------------------------------------------


async def test_exclusive_blocks_exclusive_in_another_coroutine(tmp_path: Path) -> None:
    """Two coroutines; second must wait for first to release before acquiring."""
    lock_file = tmp_path / ".lock"
    ordering: list[str] = []

    async def holder(label: str, hold_for: float) -> None:
        async with flock_ctx(lock_file, exclusive=True, timeout_seconds=5.0):
            ordering.append(f"{label}-enter")
            await asyncio.sleep(hold_for)
            ordering.append(f"{label}-exit")

    # Start both nearly simultaneously. The first to acquire wins; the
    # second waits. We pin order deterministically by starting first with a
    # tiny head start.
    task_a = asyncio.create_task(holder("A", 0.1))
    await asyncio.sleep(0.01)  # ensure A enters first
    task_b = asyncio.create_task(holder("B", 0.05))
    await asyncio.gather(task_a, task_b)

    # A must have entered + exited before B entered.
    assert ordering == ["A-enter", "A-exit", "B-enter", "B-exit"], ordering


async def test_exclusive_timeout_raises(tmp_path: Path) -> None:
    """If the lock is held, the second acquisition raises LockTimeoutError."""
    lock_file = tmp_path / ".lock"
    held = asyncio.Event()

    async def hold_forever() -> None:
        async with flock_ctx(lock_file, exclusive=True, timeout_seconds=5.0):
            held.set()
            try:
                await asyncio.sleep(10.0)
            except asyncio.CancelledError:
                pass

    holder_task = asyncio.create_task(hold_forever())
    await held.wait()

    start = time.monotonic()
    with pytest.raises(LockTimeoutError) as excinfo:
        async with flock_ctx(lock_file, exclusive=True, timeout_seconds=0.2):
            pass  # pragma: no cover — we never get here
    elapsed = time.monotonic() - start

    # Timed out close to the requested window (within a generous 2x tolerance
    # for slow CI, but not instant — if it fires immediately something's off).
    assert 0.15 <= elapsed <= 1.0, f"unexpected elapsed={elapsed}"

    # Exception carries structured diagnostics.
    assert excinfo.value.path == lock_file
    assert excinfo.value.timeout_seconds == 0.2

    holder_task.cancel()
    try:
        await holder_task
    except asyncio.CancelledError:
        pass


# ----------------------------------------------------------------------------
#  Shared semantics
# ----------------------------------------------------------------------------


async def test_two_shared_locks_coexist(tmp_path: Path) -> None:
    """Shared locks must not block each other — multiple readers allowed."""
    lock_file = tmp_path / ".lock"

    entered_a = asyncio.Event()
    entered_b = asyncio.Event()
    release = asyncio.Event()

    async def reader(name: str, entered: asyncio.Event) -> None:
        async with flock_ctx(lock_file, exclusive=False, timeout_seconds=2.0):
            entered.set()
            await release.wait()

    task_a = asyncio.create_task(reader("A", entered_a))
    task_b = asyncio.create_task(reader("B", entered_b))

    # Both should enter within a reasonable window — if shared locks
    # blocked each other, one would be stuck until the other released.
    await asyncio.wait_for(entered_a.wait(), timeout=1.0)
    await asyncio.wait_for(entered_b.wait(), timeout=1.0)

    release.set()
    await asyncio.gather(task_a, task_b)


async def test_shared_blocks_exclusive(tmp_path: Path) -> None:
    """A held shared lock must delay an exclusive acquisition."""
    lock_file = tmp_path / ".lock"

    shared_entered = asyncio.Event()
    release_shared = asyncio.Event()
    exclusive_entered = asyncio.Event()

    async def hold_shared() -> None:
        async with flock_ctx(lock_file, exclusive=False, timeout_seconds=2.0):
            shared_entered.set()
            await release_shared.wait()

    async def wait_exclusive() -> None:
        async with flock_ctx(lock_file, exclusive=True, timeout_seconds=2.0):
            exclusive_entered.set()

    shared_task = asyncio.create_task(hold_shared())
    await shared_entered.wait()

    exclusive_task = asyncio.create_task(wait_exclusive())

    # Give the exclusive task a moment — it should NOT enter while shared
    # is still held. 50 ms is well above the polling floor (5 ms) so an
    # unintentional acquire would show up.
    await asyncio.sleep(0.05)
    assert not exclusive_entered.is_set(), (
        "exclusive lock acquired while shared lock was held — bug!"
    )

    release_shared.set()
    await asyncio.gather(shared_task, exclusive_task)
    assert exclusive_entered.is_set()


# ----------------------------------------------------------------------------
#  Error passthrough
# ----------------------------------------------------------------------------


async def test_unreadable_parent_raises_oserror(tmp_path: Path) -> None:
    """A lock path whose parent can't be created should surface ``OSError``,
    not silently succeed or timeout. Tests the ``lock_path.parent.mkdir``
    line in ``flock_ctx``.
    """
    # Put the "parent" at a path owned by a file (not a directory) — mkdir
    # with parents=True on that should raise.
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory")
    bad_path = blocker / "child" / ".lock"

    with pytest.raises(OSError):
        async with flock_ctx(bad_path):
            pass  # pragma: no cover


# ----------------------------------------------------------------------------
#  Release guarantees across process boundaries (sanity only — full cross-
#  process tests would need fork/spawn which is overkill for unit scope).
# ----------------------------------------------------------------------------


async def test_lock_released_after_contextmanager_body_raises(tmp_path: Path) -> None:
    """If the critical section raises, the lock must still be released so
    subsequent acquirers don't deadlock.
    """
    lock_file = tmp_path / ".lock"

    with pytest.raises(ValueError):
        async with flock_ctx(lock_file, exclusive=True):
            raise ValueError("simulated critical-section failure")

    # Must acquire immediately — if the lock leaked, this would time out.
    async with flock_ctx(lock_file, exclusive=True, timeout_seconds=0.5):
        pass


# ----------------------------------------------------------------------------
#  Sanity: lock file descriptor doesn't leak (check via /dev/fd/* count)
# ----------------------------------------------------------------------------


async def test_repeated_acquire_release_does_not_leak_fds(tmp_path: Path) -> None:
    """N round-trips should not linearly grow the open-fd count. A cheap
    smoke check — not a production-grade leak detector — but catches the
    obvious ``open fd, forget close`` bug.
    """
    lock_file = tmp_path / ".lock"
    fd_dir = Path(f"/dev/fd")
    if not fd_dir.is_dir():
        pytest.skip("/dev/fd not available on this platform")

    def count_fds() -> int:
        return sum(1 for _ in os.listdir(fd_dir))

    baseline = count_fds()
    for _ in range(50):
        async with flock_ctx(lock_file):
            pass
    after = count_fds()
    # Allow a tiny slack for unrelated file handles opened by the test
    # framework / logging — +/-5 is fine, +50 means we leaked.
    assert after - baseline < 10, (
        f"fd count grew from {baseline} to {after} over 50 acquire/release "
        f"cycles — possible fd leak in flock_ctx"
    )
