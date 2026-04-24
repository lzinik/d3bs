"""Verify provider credentials by making a real API call.

Used by `d3bs auth login` to confirm tokens work BEFORE storing them
in the keyring. Gives immediate feedback: "✓ Connected as @username" or
"✗ 401 Unauthorized — check your token".
"""

from __future__ import annotations

import httpx


class AuthVerifyError(RuntimeError):
    """Credential verification failed."""


async def verify_jira(
    url: str,
    auth_type: str,
    token: str,
    email: str | None = None,
    *,
    _transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    """Verify Jira credentials.

    Returns a display string like "you@company.com (3 projects)" on success.
    Raises `AuthVerifyError` with a user-friendly message on failure.

    `_transport` is for testing only (pass `httpx.MockTransport`).
    """
    base = url.rstrip("/")
    if auth_type == "basic":
        if not email:
            raise AuthVerifyError("Basic auth requires an email address.")
        auth: httpx.Auth | None = httpx.BasicAuth(email, token)
        extra_headers: dict[str, str] = {}
    else:
        auth = None
        extra_headers = {"Authorization": f"Bearer {token}"}

    kw: dict = dict(
        base_url=base,
        auth=auth,
        timeout=15.0,
        headers={"Accept": "application/json", **extra_headers},
    )
    if _transport is not None:
        kw["transport"] = _transport

    async with httpx.AsyncClient(**kw) as client:
        try:
            resp = await client.get("/rest/api/3/myself")
        except httpx.TransportError as e:
            raise AuthVerifyError(f"Could not reach {base}: {e}") from e

        if resp.status_code == 401:
            raise AuthVerifyError(
                "401 Unauthorized — check your API token "
                "(and email if using basic auth)."
            )
        if resp.status_code == 403:
            raise AuthVerifyError(
                "403 Forbidden — your token may lack permissions, "
                "or the URL may be wrong."
            )
        if resp.status_code != 200:
            raise AuthVerifyError(
                f"Unexpected response {resp.status_code}: {resp.text[:200]}"
            )

        data = resp.json()
        display = data.get("displayName") or data.get("emailAddress") or "unknown"
        return display


async def verify_gitlab(
    url: str,
    token: str,
    *,
    _transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    """Verify GitLab credentials.

    Returns a display string like "@yourusername" on success.
    Raises `AuthVerifyError` with a user-friendly message on failure.

    `_transport` is for testing only (pass `httpx.MockTransport`).
    """
    base = url.rstrip("/")
    kw: dict = dict(
        base_url=base,
        timeout=15.0,
        headers={"Accept": "application/json", "PRIVATE-TOKEN": token},
    )
    if _transport is not None:
        kw["transport"] = _transport

    async with httpx.AsyncClient(**kw) as client:
        try:
            resp = await client.get("/api/v4/user")
        except httpx.TransportError as e:
            raise AuthVerifyError(f"Could not reach {base}: {e}") from e

        if resp.status_code == 401:
            raise AuthVerifyError(
                "401 Unauthorized — check your Personal Access Token."
            )
        if resp.status_code == 403:
            raise AuthVerifyError(
                "403 Forbidden — your token may need the `api` scope."
            )
        if resp.status_code != 200:
            raise AuthVerifyError(
                f"Unexpected response {resp.status_code}: {resp.text[:200]}"
            )

        data = resp.json()
        username = data.get("username", "unknown")
        return f"@{username}"


__all__ = ["verify_jira", "verify_gitlab", "AuthVerifyError"]
