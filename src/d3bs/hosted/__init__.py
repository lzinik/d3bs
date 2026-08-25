"""Hosted multi-tenant backends (Phase 5): Postgres store, queue,
tenants, credentials. Requires the optional ``postgres`` extra."""

from __future__ import annotations

try:
    import asyncpg  # noqa: F401
except ImportError as exc:  # pragma: no cover - exercised in no-extra installs
    raise ImportError(
        "d3bs hosted mode needs the postgres extra: "
        "pip install 'd3bs[postgres]'"
    ) from exc
