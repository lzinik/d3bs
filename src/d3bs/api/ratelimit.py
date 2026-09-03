"""Token-bucket rate limiting for ``/api/*`` (plan §5 Phase 4, §3 item 10
"rate limiting ... on serve").

Shape reused deliberately from ``api/webhooks_tenant.py``'s
``_TokenRateLimiter`` (M7): per-process, in-memory, keyed by a hash of
the caller's own credential rather than a verified ``Principal`` — ASGI
middleware runs BEFORE FastAPI's dependency injection resolves
``require_token``, so re-verifying the bearer token here (a Postgres
round-trip in serve mode) would double-authenticate every single
request just to pick a bucket. Keying by ``sha256(Authorization header)``
gets the same practical effect for the common case (one tenant, one
active API key) without that cost, and — like the webhook limiter —
is documented as an approximation, not a tenant-identity guarantee: a
tenant rotating between two keys gets two buckets, and an unauthenticated
request (missing/malformed header) shares one "anonymous" bucket rather
than being unlimited. In ``d3bs web`` there is exactly one credential
(the file token), so the whole mechanism is effectively off — a solo
user cannot rate-limit themselves out of their own single-process
sustained/burst allowance under any realistic use.

Two buckets per key: the default (``/api/*``) and a tighter one for
LLM-backed / side-effecting routes (``/api/builder/*``,
``/api/workflows/*/trigger``) — mirrors the "builder calls an LLM,
trigger starts a run" cost asymmetry the rest of the API doesn't have.

Per-process, NOT shared across pods/workers — like the webhook limiter,
a fleet of API pods each enforce their own ceiling independently, so
the effective ceiling under ``serve`` scales with pod count. Closing
that needs a shared counter (Postgres/Redis); out of scope here.
"""

from __future__ import annotations

import hashlib
import math
import re
import threading
import time
from typing import Any

from ..core import telemetry
from ..core.config import RateLimitConfig, resolve_rate_limit_config

_BUILDER_PREFIX = "/api/builder/"
_TRIGGER_RE = re.compile(r"^/api/workflows/[^/]+/trigger$")


def _is_builder_path(path: str) -> bool:
    return path.startswith(_BUILDER_PREFIX) or bool(_TRIGGER_RE.match(path))


class TokenBucket:
    """Textbook token bucket: ``capacity`` tokens max, refilling at
    ``refill_per_second``. ``allow()`` is synchronous and cheap — no
    lock needed under asyncio's single-threaded event loop (no ``await``
    happens between reading and mutating ``self.tokens``)."""

    __slots__ = ("capacity", "refill_per_second", "tokens", "_updated")

    def __init__(self, *, capacity: float, refill_per_second: float) -> None:
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self.tokens = capacity
        self._updated = time.monotonic()

    def allow(self, cost: float = 1.0) -> tuple[bool, float]:
        """Returns ``(allowed, retry_after_seconds)`` — ``retry_after``
        is 0 when allowed, else the wait until enough tokens refill."""
        now = time.monotonic()
        elapsed = now - self._updated
        self._updated = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_second)
        if self.tokens >= cost:
            self.tokens -= cost
            return True, 0.0
        deficit = cost - self.tokens
        retry_after = deficit / self.refill_per_second if self.refill_per_second > 0 else 1.0
        return False, retry_after


def _bucket_key(headers: list[tuple[bytes, bytes]]) -> str:
    for name, value in headers:
        if name.lower() == b"authorization":
            return hashlib.sha256(value).hexdigest()
    return "anonymous"


class RateLimitMiddleware:
    """Raw ASGI middleware (not ``BaseHTTPMiddleware``) — the app also
    serves SSE (``/api/runs/{id}/events``); wrapping those in Starlette's
    higher-level middleware risks buffering/background-task oddities the
    plain ``_PathAwareBodyLimitMiddleware`` next to this one in
    ``app.py`` already avoids by staying at the raw ASGI layer, so this
    follows the same shape."""

    def __init__(self, app: Any, *, config: RateLimitConfig | None = None) -> None:
        self._app = app
        self._config = config or resolve_rate_limit_config()
        self._buckets: dict[str, TokenBucket] = {}
        self._builder_buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()

    def _get_bucket(self, key: str, *, builder: bool) -> TokenBucket:
        store = self._builder_buckets if builder else self._buckets
        bucket = store.get(key)
        if bucket is not None:
            return bucket
        with self._lock:
            bucket = store.get(key)
            if bucket is None:
                if builder:
                    capacity = self._config.builder_burst
                    refill = self._config.builder_rpm / 60.0
                else:
                    capacity = self._config.burst
                    refill = self._config.rpm / 60.0
                bucket = TokenBucket(capacity=capacity, refill_per_second=refill)
                store[key] = bucket
            return bucket

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or not self._config.enabled:
            await self._app(scope, receive, send)
            return
        path: str = scope.get("path", "")
        if not path.startswith("/api/"):
            await self._app(scope, receive, send)
            return
        builder = _is_builder_path(path)
        key = _bucket_key(scope.get("headers") or [])
        bucket = self._get_bucket(key, builder=builder)
        allowed, retry_after = bucket.allow()
        if allowed:
            await self._app(scope, receive, send)
            return
        telemetry.counter("d3bs_rate_limited_total").add(
            1, scope="builder" if builder else "api"
        )
        await _reject(send, retry_after)


async def _reject(send: Any, retry_after: float) -> None:
    body = b'{"detail":"rate limit exceeded"}'
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode()),
        (b"retry-after", str(max(1, math.ceil(retry_after))).encode()),
    ]
    await send({"type": "http.response.start", "status": 429, "headers": headers})
    await send({"type": "http.response.body", "body": body})


__all__ = ["RateLimitMiddleware", "TokenBucket"]
