"""File-lock primitives for the cache tiers.

Why ``fcntl.flock`` and not ``fasteners`` / ``filelock`` / a custom lockfile?
----------------------------------------------------------------------------
Zero dependencies — the stdlib ``fcntl`` module is available on every POSIX
platform we support (Linux, macOS). Windows is not a target for the daemon /
cache combination (sandbox runs in Docker; daemon runs on Linux), so the
POSIX-only API is acceptable.

``flock`` gives us:
  * Advisory locking — processes that don't ask for the lock can still
    write to the file. That's fine for us: only d3bs touches the cache
    dir, and we never want to lock out a human doing ``rm -rf`` to recover.
  * Shared vs exclusive modes — so two ``d3bs solve`` invocations can
    both *read* a cached profile concurrently but ``git fetch`` is
    serialised.
  * Automatic release on process exit — the kernel releases ``flock``s when
    the last file descriptor referring to the lock file is closed. No
    stale-lockfile recovery needed even if a process is SIGKILLed.

Why not ``fcntl.lockf`` / POSIX fcntl locks? Those locks are released by
ANY ``close()`` on ANY file descriptor pointing at the file, which makes
them near-unusable in programs that ``open`` the lock file more than once.
``flock`` is per-open-file-description and behaves sanely here.

API shape
---------

``flock_ctx(path, *, exclusive, timeout_seconds)`` — async context manager.
Acquires the lock on entry, releases on exit. Raises ``LockTimeoutError`` if
the lock can't be acquired within ``timeout_seconds``.

We poll in ``asyncio.sleep`` steps rather than use blocking ``flock``
because the caller runs inside an asyncio event loop — blocking on a
kernel-level lock would freeze every other coroutine in the process. The
polling interval uses small exponential backoff capped at 100 ms so a
freshly-released lock is picked up within a few polls.

Concurrency model
-----------------

The cache uses one lock file per subdirectory (e.g. ``<cache>/profiles/<repo>.lock``).
Scoping locks tightly — not a single global ``~/.cache/d3bs/.lock`` — keeps
unrelated writes (two different repos) concurrent. The cost is slightly more
lock files; gain is daemon-mode scalability.

The file descriptors for lock files are held open for the duration of the
``async with`` block. We don't bother caching them across calls — the setup
cost is microseconds and keeping them open indefinitely would leak fds in
long-running daemons.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import fcntl
import logging
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path

_log = logging.getLogger(__name__)


class LockTimeoutError(RuntimeError):
    """Raised when ``flock_ctx`` cannot acquire the lock in time.

    Callers catch this to fall back to an un-cached code path — e.g. if two
    ``d3bs solve`` processes race on the same repo's clone cache and one
    can't get in, the second should skip the cache and clone directly to
    ``/tmp`` rather than block the user indefinitely.
    """

    def __init__(self, path: Path, timeout_seconds: float) -> None:
        super().__init__(
            f"Could not acquire {'exclusive' if True else 'shared'} lock on "
            f"{path} within {timeout_seconds:.1f}s"
        )
        self.path = path
        self.timeout_seconds = timeout_seconds


# Polling constants. Chosen empirically:
#   * 5 ms initial — a freshly-released lock is picked up almost immediately.
#   * Exponential backoff × 1.5 — balances CPU use (tight polls) against
#     latency (long polls miss quick windows).
#   * 100 ms cap — prevents the backoff from growing unboundedly; we'd
#     rather wake up 10× / sec than wait multiple seconds between checks.
_POLL_INITIAL_SECONDS = 0.005
_POLL_BACKOFF_FACTOR = 1.5
_POLL_MAX_SECONDS = 0.1


@contextlib.asynccontextmanager
async def flock_ctx(
    path: str | os.PathLike[str],
    *,
    exclusive: bool = True,
    timeout_seconds: float = 30.0,
) -> AsyncIterator[None]:
    """Acquire an ``fcntl.flock`` on ``path`` for the duration of the block.

    Parameters
    ----------
    path:
        Filesystem path to the lock file. The file is created with mode
        ``0o600`` on first access (owner-only — matches the rest of the
        cache directory's permissions). It's never deleted — a leftover
        zero-byte ``.lock`` file next to the cached data is expected and
        harmless.
    exclusive:
        ``True`` for an exclusive (writer) lock; ``False`` for a shared
        (reader) lock. Multiple shared locks may be held simultaneously; an
        exclusive lock blocks all other locks.
    timeout_seconds:
        How long to keep polling before giving up and raising
        ``LockTimeoutError``. Default 30 s is generous enough for a
        ``git fetch`` in another process to finish.

    Raises
    ------
    LockTimeoutError:
        Lock unavailable for the full timeout window.
    OSError:
        A kernel error other than ``EWOULDBLOCK`` (disk full, permission
        denied, etc.). These are not retried — they're not transient.

    Usage
    -----

    >>> async with flock_ctx(cache_dir / ".lock", exclusive=True):  # doctest: +SKIP
    ...     # critical section: safe to mutate files under cache_dir
    ...     ...
    """
    lock_path = Path(path)
    # Ensure the parent exists — callers usually pre-create the cache dir,
    # but a test path like ``tmp_path / "subdir" / ".lock"`` might not.
    lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

    # Open with ``os.O_CREAT | os.O_RDWR`` so the file exists for flock to
    # latch onto. Mode 0o600 matches the cache's 0o700 directories.
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        # Poll with non-blocking flock, sleeping with exponential backoff
        # between attempts. This is the cooperative async-friendly way to
        # bound the wait without pinning a thread.
        deadline = time.monotonic() + timeout_seconds
        sleep_for = _POLL_INITIAL_SECONDS
        while True:
            try:
                fcntl.flock(fd, mode | fcntl.LOCK_NB)
                break  # acquired
            except OSError as e:
                # EWOULDBLOCK / EAGAIN = held elsewhere; any other errno
                # is a real problem and should propagate.
                if e.errno not in (errno.EWOULDBLOCK, errno.EAGAIN):
                    raise
                if time.monotonic() >= deadline:
                    raise LockTimeoutError(lock_path, timeout_seconds) from None
                await asyncio.sleep(sleep_for)
                sleep_for = min(sleep_for * _POLL_BACKOFF_FACTOR, _POLL_MAX_SECONDS)

        try:
            yield
        finally:
            # LOCK_UN is best-effort — if the process is about to exit
            # anyway, the kernel releases on close. We still call it so a
            # long-lived daemon releases promptly.
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError as e:
                # Logging only — unlocking rarely fails and the fd close
                # below will clean up regardless.
                _log.debug("flock LOCK_UN on %s raised: %s", lock_path, e)
    finally:
        os.close(fd)


__all__ = ["flock_ctx", "LockTimeoutError"]
