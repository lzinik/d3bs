"""API authentication.

Web mode (self-hosted `d3bs web`): the Phase-4 single file token,
verified by constant-time compare — the caller becomes tenant
``"default"``. Serve mode (hosted): ``d3bs_<key_id>_<secret>`` tenant
API keys verified against Postgres (sha256 + constant-time compare,
revocation and suspension fail closed), with a short in-process cache
so SSE/poll traffic doesn't hammer the keys table.

Either way, ``require_token`` returns a ``Principal`` and stashes it on
``request.state.principal`` for the store-scoping helper.
"""

from __future__ import annotations

import hmac
import os
import secrets
import time
from dataclasses import dataclass
from pathlib import Path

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


_bearer = HTTPBearer(auto_error=False)


def _unauthorized() -> HTTPException:
    return HTTPException(status_code=401, detail="invalid or missing bearer token")


async def _verify_serve_token(request: Request, token: str) -> Principal:
    cache: dict[str, tuple[Principal, float]] = request.app.state.principal_cache
    hit = cache.get(token)
    now = time.monotonic()
    if hit is not None and hit[1] > now:
        return hit[0]

    from ..hosted.tenants import verify_token

    pool = await request.app.state.base_store._pool()
    verified = await verify_token(pool, token)
    if verified is None:
        raise _unauthorized()
    principal = Principal(
        tenant_id=verified.tenant_id,
        tenant_name=verified.tenant_name,
        key_id=verified.key_id,
    )
    if len(cache) > 256:  # bound the cache; entries expire anyway
        cache.clear()
    cache[token] = (principal, now + _CACHE_TTL_SECONDS)
    return principal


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
        expected: str = request.app.state.token
        if not hmac.compare_digest(token.encode(), expected.encode()):
            raise _unauthorized()
        principal = WEB_PRINCIPAL
    request.state.principal = principal
    return principal
