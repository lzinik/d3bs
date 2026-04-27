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


async def verify_anthropic(
    api_key: str,
    *,
    _transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    """Verify an Anthropic API key by fetching the models list.

    Returns a display string like "12 model(s) accessible" on success.
    Raises `AuthVerifyError` with a user-friendly message on failure.

    `_transport` is for testing only.
    """
    kw: dict = dict(
        base_url="https://api.anthropic.com",
        timeout=15.0,
        headers={
            "x-api-key": api_key,
            "anthropic-version": "2023-06-01",
            "Accept": "application/json",
        },
    )
    if _transport is not None:
        kw["transport"] = _transport

    async with httpx.AsyncClient(**kw) as client:
        try:
            resp = await client.get("/v1/models")
        except httpx.TransportError as e:
            raise AuthVerifyError(
                f"Could not reach api.anthropic.com: {e}"
            ) from e

        if resp.status_code == 401:
            raise AuthVerifyError(
                "401 Unauthorized — check your API key "
                "(create one at https://console.anthropic.com/settings/keys)."
            )
        if resp.status_code == 403:
            raise AuthVerifyError(
                "403 Forbidden — the key may be restricted or revoked."
            )
        if resp.status_code != 200:
            raise AuthVerifyError(
                f"Unexpected response {resp.status_code}: {resp.text[:200]}"
            )

        data = resp.json()
        # Anthropic returns {"data": [...models...], "has_more": bool}
        n = len(data.get("data", []))
        return f"{n} model(s) accessible"


async def verify_llm_key(
    provider: str,
    api_key: str,
    base_url: str | None = None,
    *,
    _transport: httpx.AsyncBaseTransport | None = None,
) -> str:
    """Verify an LLM API key for the given provider.

    Dispatches to the provider-specific verification function.  Currently
    only ``"anthropic"`` is supported; future providers (``"azure-openai"``,
    ``"openai-compatible"``) will be added here.

    Returns a display string on success, raises ``AuthVerifyError`` on failure.
    """
    if provider == "anthropic":
        return await verify_anthropic(api_key, _transport=_transport)
    raise AuthVerifyError(
        f"Unknown LLM provider {provider!r}. Supported: anthropic."
    )


__all__ = [
    "verify_jira",
    "verify_gitlab",
    "verify_llm_key",
    # Legacy alias.
    "verify_anthropic",
    "AuthVerifyError",
]
