"""Named, revocable bearer tokens for `d3bs web` (plan §3 item 14).

The Phase-4 bootstrap file token (`api/auth.py::load_or_create_token`) is
a single, unlabelled, unrevocable credential — fine to get started, not
fine once more than one caller (a CI job, a second machine, a script)
shares it: there is no way to tell them apart in a log line, and no way
to kick one out without rotating for everyone. This module adds named
tokens on top, without touching the bootstrap token's own semantics —
it still works exactly as before, and is still the only way to recover
if the tokens database itself is somehow lost (delete `web_token` to
rotate it; see docs/web.md).

Storage: a SEPARATE sqlite3 file, `web_tokens.sqlite3`, next to
`workflows.db` and `web_token` in the state dir — deliberately not a
table in the workflow database. The workflow store is owned by other
Phase 5 PRs (schema/DDL, migrations); tokens are an auth concern with a
totally different lifecycle (created/revoked by an operator, never
touched by the engine), so a separate file avoids any migration-number
contention and keeps `TokenStore` completely independent of
`core.workflow.store`.

Token shape: ``d3bsw_<id>_<secret>`` — the ``w`` (vs. hosted's
``d3bs_<key_id>_<secret>``) distinguishes a self-hosted named token from
a hosted tenant API key at a glance, including to secret-scanning rules
that pattern-match on the prefix.

``tests/unit`` must not import `d3bs.hosted` — this module doesn't, and
never should; it reimplements the tiny hash/parse helpers
`hosted/tenants.py` already has rather than importing them.

Every `TokenStore` method is synchronous plain `sqlite3` (autocommit,
one connection, `check_same_thread=False` — the same shape
`core/workflow/store.py`'s sqlite backend uses); async callers (the API
router below, and nothing else) run each call via `asyncio.to_thread`.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel

from .auth import require_token

_TOKEN_PREFIX = "d3bsw_"
_LABEL_RE = re.compile(r"^[A-Za-z0-9._ -]{1,64}$")
#: Bump `last_used_at` at most this often per token — a hot-path write on
#: every single authenticated request would be needless I/O for a field
#: that's purely informational (docs/web.md, `d3bs token list`).
_LAST_USED_THROTTLE_SECONDS = 60.0
#: Name of the partial unique index enforcing "unique among non-revoked
#: labels" (see `TokenStore` docstring for why this isn't a plain
#: column-level UNIQUE) — used to recognise the corresponding
#: `sqlite3.IntegrityError` in `create()`.
_LABEL_UNIQUE_INDEX = "idx_tokens_label_active"


class TokenError(Exception):
    """Base class for `TokenStore` errors the API/CLI translate to a
    user-facing status (422/409)."""


class InvalidLabelError(TokenError):
    def __init__(self, label: str) -> None:
        super().__init__(
            f"invalid label {label!r}: must match {_LABEL_RE.pattern!r}"
        )
        self.label = label


class DuplicateLabelError(TokenError):
    def __init__(self, label: str) -> None:
        super().__init__(f"a token labelled {label!r} already exists")
        self.label = label


@dataclass(frozen=True)
class TokenRow:
    id: str
    label: str
    created_at: str
    last_used_at: str | None
    revoked_at: str | None

    @property
    def revoked(self) -> bool:
        return self.revoked_at is not None


def _now() -> str:
    return datetime.now(UTC).isoformat()


def hash_secret(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def parse_token(token: str) -> tuple[str, str] | None:
    """Split ``d3bsw_<id>_<secret>`` → ``(id, secret)``, or ``None`` if
    ``token`` isn't shaped like a named token at all (e.g. it's the
    bootstrap file token, or garbage)."""
    if not token.startswith(_TOKEN_PREFIX):
        return None
    rest = token[len(_TOKEN_PREFIX):]
    token_id, sep, secret = rest.partition("_")
    if not sep or not token_id or not secret:
        return None
    return token_id, secret


def default_tokens_db_path() -> Path:
    """``<state dir>/web_tokens.sqlite3`` — the same directory
    `api.auth.token_path()` and `core.workflow.store.default_db_path()`
    use, so `D3BS_STATE_DIR` relocates all three together."""
    from ..core.workflow.store import default_db_path

    return default_db_path().parent / "web_tokens.sqlite3"


class TokenStore:
    """Sync sqlite3 store for named web tokens, over its own 0600 file.

    Schema deviates from a literal ``label TEXT NOT NULL UNIQUE`` column
    constraint on purpose: labels must be unique *among non-revoked
    tokens*, not globally forever — an operator revoking "ci" and
    minting a fresh token also labelled "ci" (key rotation, the common
    case) must not be permanently blocked by a dead row. A plain column
    UNIQUE would enforce global uniqueness across all time; a partial
    unique index (``WHERE revoked_at IS NULL``) enforces exactly the
    stated semantics, atomically, without deleting revoked rows (kept
    for `list()`/audit history).
    """

    def __init__(self, path: Path | None = None) -> None:
        self._path = path or default_tokens_db_path()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if not self._path.exists():
            fd = os.open(self._path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
        else:
            with contextlib.suppress(OSError):
                os.chmod(self._path, 0o600)
        conn = sqlite3.connect(
            str(self._path), isolation_level=None, check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        with contextlib.suppress(sqlite3.OperationalError):
            conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS tokens ("
            "id TEXT PRIMARY KEY, "
            "label TEXT NOT NULL, "
            "token_hash TEXT NOT NULL, "
            "created_at TEXT NOT NULL, "
            "last_used_at TEXT, "
            "revoked_at TEXT)"
        )
        conn.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {_LABEL_UNIQUE_INDEX} "
            "ON tokens(label) WHERE revoked_at IS NULL"
        )
        self._conn = conn
        #: Per-process, per-token last-bump monotonic clock — see
        #: `_LAST_USED_THROTTLE_SECONDS`. Not durable and not shared
        #: across processes (the CLI and `d3bs web` each have their
        #: own); that's fine, the throttle is a write-amplification
        #: guard, not a security or correctness control.
        self._last_bump: dict[str, float] = {}

    def close(self) -> None:
        self._conn.close()

    @staticmethod
    def _row(row: sqlite3.Row) -> TokenRow:
        return TokenRow(
            id=row["id"],
            label=row["label"],
            created_at=row["created_at"],
            last_used_at=row["last_used_at"],
            revoked_at=row["revoked_at"],
        )

    def create(self, label: str) -> tuple[TokenRow, str]:
        """Mint a new token. Returns ``(row, plaintext)`` — the
        plaintext is never stored and this is the only time it's ever
        available; callers must show it to the operator now."""
        if not _LABEL_RE.match(label):
            raise InvalidLabelError(label)
        token_id = secrets.token_hex(4)  # 8 hex chars
        secret = secrets.token_urlsafe(32)
        plaintext = f"{_TOKEN_PREFIX}{token_id}_{secret}"
        created_at = _now()
        try:
            self._conn.execute(
                "INSERT INTO tokens (id, label, token_hash, created_at) "
                "VALUES (?, ?, ?, ?)",
                (token_id, label, hash_secret(secret), created_at),
            )
        except sqlite3.IntegrityError as exc:
            if _LABEL_UNIQUE_INDEX in str(exc) or "label" in str(exc).lower():
                raise DuplicateLabelError(label) from exc
            raise  # pragma: no cover — id PK collision, astronomically unlikely
        row = TokenRow(
            id=token_id,
            label=label,
            created_at=created_at,
            last_used_at=None,
            revoked_at=None,
        )
        return row, plaintext

    def list(self) -> list[TokenRow]:
        rows = self._conn.execute(
            "SELECT id, label, created_at, last_used_at, revoked_at "
            "FROM tokens ORDER BY created_at"
        ).fetchall()
        return [self._row(r) for r in rows]

    def get(self, token_id: str) -> TokenRow | None:
        row = self._conn.execute(
            "SELECT id, label, created_at, last_used_at, revoked_at "
            "FROM tokens WHERE id = ?",
            (token_id,),
        ).fetchone()
        return self._row(row) if row is not None else None

    def verify(self, token: str) -> TokenRow | None:
        """Parse → lookup by id → constant-time hash compare → revoked
        fails closed. Bumps `last_used_at` (throttled) on success."""
        parsed = parse_token(token)
        if parsed is None:
            return None
        token_id, secret = parsed
        row = self._conn.execute(
            "SELECT id, label, token_hash, created_at, last_used_at, revoked_at "
            "FROM tokens WHERE id = ?",
            (token_id,),
        ).fetchone()
        if row is None:
            return None
        if not hmac.compare_digest(hash_secret(secret), row["token_hash"]):
            return None
        if row["revoked_at"] is not None:
            return None
        self._maybe_bump_last_used(token_id)
        return self._row(row)

    def _maybe_bump_last_used(self, token_id: str) -> None:
        now = time.monotonic()
        last = self._last_bump.get(token_id, 0.0)
        if now - last < _LAST_USED_THROTTLE_SECONDS:
            return
        self._last_bump[token_id] = now
        self._conn.execute(
            "UPDATE tokens SET last_used_at = ? WHERE id = ?", (_now(), token_id)
        )

    def revoke(self, id_or_label: str) -> bool:
        """Revoke by id first, then by label. Returns False if nothing
        active matched (unknown id/label, or already revoked) — the API
        turns that into 404, the CLI into a clean error exit."""
        now = _now()
        cur = self._conn.execute(
            "UPDATE tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL",
            (now, id_or_label),
        )
        if cur.rowcount > 0:
            return True
        cur = self._conn.execute(
            "UPDATE tokens SET revoked_at = ? WHERE label = ? AND revoked_at IS NULL",
            (now, id_or_label),
        )
        return cur.rowcount > 0

    def count_active(self) -> int:
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM tokens WHERE revoked_at IS NULL"
        ).fetchone()
        return int(row["n"])


# ---------------------------------------------------------------------------
#  API — GET/POST /api/tokens, DELETE /api/tokens/{id}
#
#  Web mode only: named tokens are a `d3bs web` self-hosted concept
#  (serve mode has its own `d3bs tenant key-issue/key-revoke` over
#  Postgres — see hosted/tenants.py). Unlike a route that exists in both
#  modes and 403/501s in the wrong one, this router is simply never
#  `include_router`-ed in serve mode (`api/app.py`) — the SAME pattern
#  `create_app` already uses for `/docs`/`/openapi.json` (`docs_kwargs`
#  there). Two reasons to match that precedent instead of a
#  mode-checking dependency: it doesn't reveal "this exists but you're
#  in the wrong mode" via a 403/501, and it's what
#  `test_serve_security_matrix.py::test_unauthenticated_401_on_every_route`
#  already assumes — that test enumerates every route carrying
#  `Depends(require_token)` and asserts unauthenticated ⇒ 401 across the
#  WHOLE app; a route that's merely mode-gated behind auth would 404
#  there instead and fail that invariant. A route that was never
#  registered isn't discovered at all, so the invariant holds trivially
#  — and `GET/POST /api/tokens`, `DELETE /api/tokens/{id}` still 404 in
#  serve mode (FastAPI's own default for an unmatched path), which is
#  all this PR's own acceptance criteria need.
#
#  v0, no RBAC (plan §3 item 14 / decision #21): any authenticated
#  principal — the bootstrap file token or any other named token — may
#  list, create, or revoke tokens, itself included. Documented in
#  docs/threat-model.md, not a gap specific to this PR.
# ---------------------------------------------------------------------------

router = APIRouter(dependencies=[Depends(require_token)])


class CreateTokenRequest(BaseModel):
    label: str


class CreateTokenResponse(BaseModel):
    id: str
    label: str
    token: str


def _store(request: Request) -> TokenStore:
    return request.app.state.token_store


def _public(row: TokenRow) -> dict[str, Any]:
    return {
        "id": row.id,
        "label": row.label,
        "created_at": row.created_at,
        "last_used_at": row.last_used_at,
        "revoked_at": row.revoked_at,
    }


def _register_new_token_secret(request: Request, plaintext: str) -> None:
    """Feed a freshly-minted plaintext token to the SAME two redaction
    seams `create_app` feeds the bootstrap file token to at startup
    (`api/app.py`'s ``known`` list): the process-wide logging scrubber
    (mutable — safe to add to after startup) and `app.state.redactor`
    (immutable by construction, so this rebuilds it from its own
    `known_secrets` plus the new token — the same merge pattern
    `core.log.ScrubbingFilter.add_known_secrets` uses)."""
    from ..core.log import register_known_secrets
    from ..core.secret_scrubber import SecretRedactor

    register_known_secrets([plaintext])
    redactor = getattr(request.app.state, "redactor", None)
    if redactor is not None:
        request.app.state.redactor = SecretRedactor(redactor.known_secrets + [plaintext])


@router.get("/tokens")
async def list_tokens(request: Request) -> dict[str, Any]:
    rows = await asyncio.to_thread(_store(request).list)
    return {"tokens": [_public(r) for r in rows]}


@router.post("/tokens", status_code=201)
async def create_token(request: Request, body: CreateTokenRequest) -> CreateTokenResponse:
    try:
        row, plaintext = await asyncio.to_thread(_store(request).create, body.label)
    except InvalidLabelError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except DuplicateLabelError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _register_new_token_secret(request, plaintext)
    return CreateTokenResponse(id=row.id, label=row.label, token=plaintext)


@router.delete("/tokens/{token_id}", status_code=204)
async def revoke_token(request: Request, token_id: str) -> Response:
    ok = await asyncio.to_thread(_store(request).revoke, token_id)
    if not ok:
        raise HTTPException(
            status_code=404,
            detail=f"no active token matching {token_id!r}",
        )
    return Response(status_code=204)


__all__ = [
    "TokenStore",
    "TokenRow",
    "TokenError",
    "InvalidLabelError",
    "DuplicateLabelError",
    "parse_token",
    "hash_secret",
    "default_tokens_db_path",
    "router",
]
