"""API authentication.

Web mode (self-hosted `d3bs web`): two credential shapes now, checked in
order. First the Phase-4 bootstrap file token, verified by
constant-time compare — always maps to ``WEB_PRINCIPAL`` (``key_id ==
"local"``). Then, PR 5.6's named tokens (`api/tokens.py`'s
``TokenStore``, a separate 0600 sqlite file) — ``key_id`` is the
token's own label, so a mutating request's `api.request` log line
(``api/app.py``) tells named callers apart. Either way the caller
becomes tenant ``"default"``.

Serve mode (hosted): ``d3bs_<key_id>_<secret>`` tenant API keys
verified against Postgres (sha256 + constant-time compare, revocation
and suspension fail closed), with a short in-process cache so SSE/poll
traffic doesn't hammer the keys table.

Either way, ``require_token`` returns a ``Principal`` and stashes it on
``request.state.principal`` for the store-scoping helper.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import secrets
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ..core.workflow.store import DEFAULT_TENANT, default_db_path

_CACHE_TTL_SECONDS = 30.0


@dataclass(frozen=True)
class Principal:
    tenant_id: str
    tenant_name: str
    key_id: str


WEB_PRINCIPAL = Principal(
    tenant_id=DEFAULT_TENANT, tenant_name=DEFAULT_TENANT, key_id="local"
)


def token_path() -> Path:
    return default_db_path().parent / "web_token"


def load_or_create_token() -> str:
    path = token_path()  # default_db_path() creates the parent dir
    if path.is_file():
        existing = path.read_text().strip()
        if existing:
            return existing
    token = secrets.token_urlsafe(32)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(token + "\n")
    return token


def web_token_known_secrets(token: str) -> list[str]:
    """The web-mode bearer token is itself a process credential (M8) —
    feed it to the process-wide ``SecretRedactor`` so it's caught if it
    ever gets echoed back through tool output, an error message, or a
    log line, exactly like any provider token."""
    return [token]


_bearer = HTTPBearer(auto_error=False)


def _unauthorized() -> HTTPException:
    return HTTPException(status_code=401, detail="invalid or missing bearer token")


def _cache_key(token: str) -> str:
    # L6: the cache used to be keyed by the plaintext bearer token —
    # anything with process memory access (a core dump, a debugger
    # attached by a co-tenant on shared infra) read live secrets
    # straight out of it. sha256 is fine here for the same reason it's
    # fine for the stored `tenant_api_keys.key_hash`: these are
    # high-entropy machine secrets, not human passwords needing a KDF.
    return hashlib.sha256(token.encode()).hexdigest()


async def _verify_serve_token(request: Request, token: str) -> Principal:
    cache: dict[str, tuple[Principal, float]] = request.app.state.principal_cache
    cache_key = _cache_key(token)
    hit = cache.get(cache_key)
    now = time.monotonic()
    if hit is not None and hit[1] > now:
        return hit[0]

    from ..hosted.tenants import verify_token

    pool = await request.app.state.base_store._pool()
    verified = await verify_token(pool, token)
    if verified is None:
        # A stale cache entry for a token that just failed verification
        # (revoked between requests, in-process) must not resurrect a
        # cached hit on the next call.
        cache.pop(cache_key, None)
        raise _unauthorized()
    principal = Principal(
        tenant_id=verified.tenant_id,
        tenant_name=verified.tenant_name,
        key_id=verified.key_id,
    )
    if len(cache) > 256:  # bound the cache; entries expire anyway
        cache.clear()
    cache[cache_key] = (principal, now + _CACHE_TTL_SECONDS)
    return principal


def invalidate_principal_cache(app_state: Any, token: str) -> None:
    """Drop a cached principal for ``token`` immediately.

    In-process only: any code path that revokes a key or suspends a
    tenant *and* has the plaintext token on hand (e.g. a same-process
    "revoke my own session" endpoint) should call this so the next
    request re-verifies instead of riding out the TTL. ``d3bs tenant
    key-revoke``/``suspend`` run out-of-process (the CLI, against a
    separate ``d3bs serve``) and never see the plaintext token again —
    for that path the existing ``_CACHE_TTL_SECONDS`` (~30s) is the
    revocation SLA, not a bug; see docs/hosted.md.
    """
    cache: dict[str, tuple[Principal, float]] | None = getattr(
        app_state, "principal_cache", None
    )
    if cache is not None:
        cache.pop(_cache_key(token), None)


async def _verify_web_token(request: Request, token: str) -> Principal:
    """Bootstrap file token first (unchanged Phase-4 behaviour), then
    PR 5.6's named tokens. Both compares are constant-time; neither the
    file token nor a named-token plaintext/hash ever appears in the
    ``401`` this raises."""
    expected: str = request.app.state.token
    if hmac.compare_digest(token.encode(), expected.encode()):
        return WEB_PRINCIPAL
    store = getattr(request.app.state, "token_store", None)
    if store is not None:
        row = await asyncio.to_thread(store.verify, token)
        if row is not None:
            return Principal(
                tenant_id=DEFAULT_TENANT, tenant_name=DEFAULT_TENANT, key_id=row.label
            )
    raise _unauthorized()


async def require_token(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> Principal:
    if credentials is None:
        raise _unauthorized()
    token = credentials.credentials
    mode = getattr(request.app.state, "mode", "web")
    if mode == "serve":
        principal = await _verify_serve_token(request, token)
    else:
        principal = await _verify_web_token(request, token)
    request.state.principal = principal
    return principal
