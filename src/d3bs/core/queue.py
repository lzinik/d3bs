"""Thin asyncio queue abstraction for pipeline events.

Defined as a Protocol so callers can swap in a Redis-backed implementation
without touching worker code.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from .webhooks import PipelineEvent


@runtime_checkable
class EventQueue(Protocol):
    """Interface for the event queue used by the daemon worker pool."""

    async def put(self, event: "PipelineEvent") -> None: ...

    async def get(self) -> "PipelineEvent": ...

    def qsize(self) -> int: ...


class AsyncioEventQueue:
    """In-process asyncio queue implementation of EventQueue."""

    def __init__(self, maxsize: int = 1000) -> None:
        self._q: asyncio.Queue["PipelineEvent"] = asyncio.Queue(maxsize=maxsize)

    async def put(self, event: "PipelineEvent") -> None:
        await self._q.put(event)

    async def get(self) -> "PipelineEvent":
        return await self._q.get()

    def qsize(self) -> int:
        return self._q.qsize()

    def task_done(self) -> None:
        """Signal that a previously get()ted item has been processed."""
        self._q.task_done()

    async def join(self) -> None:
        """Block until all items have been processed (task_done called for each)."""
        await self._q.join()
