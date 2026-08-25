"""Single-user bearer-token auth for the web API (Phase 4 v0).

One token, generated on first start, stored 0600 next to the workflow
DB (so ``D3BS_STATE_DIR`` relocates both together). Phase 5 replaces
this wholesale with real multi-tenant auth — nothing here pre-builds
for that.
"""

from __future__ import annotations

import hmac
import os
import secrets
from pathlib import Path

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ..core.workflow.store import default_db_path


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


async def require_token(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> None:
    expected: str = request.app.state.token
    if credentials is None or not hmac.compare_digest(
        credentials.credentials.encode(), expected.encode()
    ):
        raise HTTPException(status_code=401, detail="invalid or missing bearer token")
