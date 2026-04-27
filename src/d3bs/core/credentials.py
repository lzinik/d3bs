"""OS keyring credential storage for d3bs.

Stores provider URLs + tokens in the OS-native secure store (macOS
Keychain, GNOME Keyring, Windows Credential Manager) via the `keyring`
package. No plaintext on disk.

All keys live under the service name `d3bs` so they're namespaced and
easy to enumerate / clear.
"""

from __future__ import annotations

import logging
from typing import Any

import keyring
import keyring.errors

from .config import AuthConfig, ProviderConfig

_log = logging.getLogger(__name__)

SERVICE = "d3bs"

# Every key we may store. Used by `clear_all` and `status`.
ALL_KEYS = (
    "jira_url",
    "jira_auth_type",
    "jira_email",
    "jira_token",
    "gitlab_url",
    "gitlab_token",
    "anthropic_api_key",
)


def store(key: str, value: str) -> None:
    """Write a credential to the OS keyring."""
    keyring.set_password(SERVICE, key, value)


def load(key: str) -> str | None:
    """Read a credential. Returns None if not found."""
    try:
        return keyring.get_password(SERVICE, key)
    except keyring.errors.KeyringError:
        return None


def delete(key: str) -> None:
    """Remove a credential. Silent if it doesn't exist."""
    try:
        keyring.delete_password(SERVICE, key)
    except (keyring.errors.PasswordDeleteError, keyring.errors.KeyringError):
        pass


def clear_provider(provider: str) -> None:
    """Remove all keys for one provider."""
    prefix = f"{provider}_"
    for key in ALL_KEYS:
        if key.startswith(prefix):
            delete(key)


def clear_all() -> None:
    """Remove every d3bs credential from the keyring."""
    for key in ALL_KEYS:
        delete(key)


def store_jira(
    url: str,
    auth_type: str,
    token: str,
    email: str | None = None,
) -> None:
    """Persist Jira credentials."""
    store("jira_url", url)
    store("jira_auth_type", auth_type)
    store("jira_token", token)
    if email:
        store("jira_email", email)
    else:
        delete("jira_email")  # clear stale email if switching to bearer


def store_gitlab(url: str, token: str) -> None:
    """Persist GitLab credentials."""
    store("gitlab_url", url)
    store("gitlab_token", token)


def store_anthropic(api_key: str) -> None:
    """Persist the Anthropic API key."""
    store("anthropic_api_key", api_key)


def load_anthropic_key() -> str | None:
    """Return the stored Anthropic API key, or None if absent."""
    return load("anthropic_api_key")


def load_provider_config(provider: str) -> ProviderConfig | None:
    """Build a `ProviderConfig` from stored keyring values.

    Returns None if the minimum required keys aren't present (so the
    caller can fall back or error).
    """
    if provider == "jira":
        url = load("jira_url")
        token = load("jira_token")
        if not url or not token:
            return None
        auth_type = load("jira_auth_type") or "bearer"
        email = load("jira_email")
        if auth_type == "basic":
            auth = AuthConfig(type="basic", username=email, password=token)
        else:
            auth = AuthConfig(type="bearer", token=token)
        return ProviderConfig(url=url, auth=auth)

    if provider == "gitlab":
        url = load("gitlab_url")
        token = load("gitlab_token")
        if not url or not token:
            return None
        return ProviderConfig(url=url, auth=AuthConfig(type="token", token=token))

    return None


def get_stored_status() -> dict[str, dict[str, Any]]:
    """Return a summary of what's stored, without exposing tokens."""
    result: dict[str, dict[str, Any]] = {}

    jira_url = load("jira_url")
    if jira_url:
        result["jira"] = {
            "url": jira_url,
            "auth_type": load("jira_auth_type") or "bearer",
            "email": load("jira_email"),
            "has_token": bool(load("jira_token")),
        }

    gitlab_url = load("gitlab_url")
    if gitlab_url:
        result["gitlab"] = {
            "url": gitlab_url,
            "has_token": bool(load("gitlab_token")),
        }

    anthropic_key = load("anthropic_api_key")
    if anthropic_key:
        result["anthropic"] = {
            "url": "api.anthropic.com",
            "has_token": True,
        }

    return result


__all__ = [
    "store_jira",
    "store_gitlab",
    "store_anthropic",
    "load_anthropic_key",
    "load_provider_config",
    "clear_provider",
    "clear_all",
    "get_stored_status",
]
