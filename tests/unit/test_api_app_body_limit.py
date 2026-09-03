"""M7: request body-size caps (``api/app.py``'s
``_PathAwareBodyLimitMiddleware``) — a global default plus a tighter
``/webhooks/*`` override, enforced before any route handler reads the
body.

Exercised against a minimal standalone app carrying the same
middleware rather than through ``create_app`` in serve mode, so these
stay independent of Postgres/lifespan — see ``test_api_auth.py`` for
why serve-mode tests avoid entering the lifespan, and
``tests/integration`` for the end-to-end webhook-route path.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import httpx
from fastapi import FastAPI, Request
from httpx import ASGITransport

from d3bs.api.app import _PathAwareBodyLimitMiddleware


def _build_app(*, default_limit: int, webhook_limit: int) -> FastAPI:
    app = FastAPI()

    @app.post("/api/echo")
    async def echo(request: Request) -> dict[str, int]:
        body = await request.body()
        return {"len": len(body)}

    @app.post("/webhooks/{provider}/{token}")
    async def webhook(request: Request, provider: str, token: str) -> dict[str, int]:
        body = await request.body()
        return {"len": len(body)}

    app.add_middleware(
        _PathAwareBodyLimitMiddleware,
        default_limit=default_limit,
        path_limits=(("/webhooks/", webhook_limit),),
    )
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


async def test_under_limit_passes_through() -> None:
    app = _build_app(default_limit=100, webhook_limit=50)
    async with _client(app) as client:
        resp = await client.post("/api/echo", content=b"x" * 10)
    assert resp.status_code == 200
    assert resp.json() == {"len": 10}


async def test_oversized_content_length_rejected_413() -> None:
    app = _build_app(default_limit=100, webhook_limit=50)
    async with _client(app) as client:
        resp = await client.post("/api/echo", content=b"x" * 200)
    assert resp.status_code == 413


async def test_chunked_body_without_content_length_still_capped() -> None:
    """A client that streams without ``Content-Length`` (or lies about
    it) can't bypass the cap — bytes are counted as they arrive."""
    app = _build_app(default_limit=100, webhook_limit=50)

    async def _oversized_stream() -> AsyncIterator[bytes]:
        for _ in range(5):
            yield b"x" * 40  # 200 bytes total, sent chunked

    async with _client(app) as client:
        resp = await client.post("/api/echo", content=_oversized_stream())
    assert resp.status_code == 413


async def test_webhook_path_uses_tighter_limit() -> None:
    app = _build_app(default_limit=1000, webhook_limit=50)
    async with _client(app) as client:
        # Over the webhook-specific cap but well under the default.
        over_webhook_cap = await client.post(
            "/webhooks/github/tok", content=b"x" * 80
        )
        under_default = await client.post("/api/echo", content=b"x" * 80)
    assert over_webhook_cap.status_code == 413
    assert under_default.status_code == 200


async def test_webhook_path_under_its_own_limit_passes() -> None:
    app = _build_app(default_limit=1000, webhook_limit=50)
    async with _client(app) as client:
        resp = await client.post("/webhooks/github/tok", content=b"x" * 10)
    assert resp.status_code == 200
    assert resp.json() == {"len": 10}
