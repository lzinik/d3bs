"""TenantEmbeddings client + resolver: request shape, failure → None,
retry, truncation, BYO/platform/unconfigured resolution.

Lives in integration/ (not unit/) because ``d3bs.hosted`` refuses to
import without the postgres extra, which only this CI leg installs —
no database is actually used here.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from d3bs.hosted.embeddings import (
    EMBED_MAX_CHARS,
    TenantEmbeddings,
    resolve_tenant_embeddings,
)

pytestmark = pytest.mark.requires_postgres


def _client_with(
    responses: list[dict[str, Any] | httpx.Response],
) -> tuple[httpx.AsyncClient, list[httpx.Request]]:
    requests: list[httpx.Request] = []
    queue = list(responses)

    async def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        item = queue.pop(0)
        if isinstance(item, httpx.Response):
            return item
        return httpx.Response(200, json=item)

    return httpx.AsyncClient(transport=httpx.MockTransport(handler)), requests


def _resp(vec: tuple[float, ...] = (0.1, 0.2), tokens: int = 7) -> dict[str, Any]:
    return {"data": [{"embedding": list(vec)}], "usage": {"prompt_tokens": tokens}}


async def test_embed_happy_path_and_request_shape() -> None:
    client, requests = _client_with([_resp()])
    emb = TenantEmbeddings(
        base_url="http://e/v1/",
        model="m",
        api_key="fake-key-0123456789",
        client=client,
    )
    assert await emb.embed("hello", purpose="put") == [0.1, 0.2]
    req = requests[0]
    assert str(req.url) == "http://e/v1/embeddings"  # trailing slash stripped
    assert req.headers["Authorization"] == "Bearer fake-key-0123456789"
    assert json.loads(req.content) == {"model": "m", "input": ["hello"]}


async def test_embed_keyless_omits_authorization() -> None:
    client, requests = _client_with([_resp()])
    emb = TenantEmbeddings(base_url="http://e/v1", model="m", client=client)
    assert await emb.embed("x", purpose="search") is not None
    assert "authorization" not in requests[0].headers


async def test_embed_failure_returns_none_and_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    client, _ = _client_with([httpx.Response(404, text="no such model")])
    emb = TenantEmbeddings(base_url="http://e/v1", model="m", client=client)
    with caplog.at_level("WARNING"):
        assert await emb.embed("x", purpose="put") is None
    assert any("embedding request failed" in r.message for r in caplog.records)


async def test_embed_retries_transient_503() -> None:
    client, requests = _client_with([httpx.Response(503, text="busy"), _resp()])
    emb = TenantEmbeddings(base_url="http://e/v1", model="m", client=client)
    assert await emb.embed("x", purpose="put") == [0.1, 0.2]
    assert len(requests) == 2


async def test_embed_truncates_input() -> None:
    client, requests = _client_with([_resp()])
    emb = TenantEmbeddings(base_url="http://e/v1", model="m", client=client)
    await emb.embed("z" * (EMBED_MAX_CHARS + 500), purpose="put")
    assert len(json.loads(requests[0].content)["input"][0]) == EMBED_MAX_CHARS


class FakeCreds:
    """cred_store.resolve stand-in recording every audited read."""

    def __init__(self, values: dict[str, str]) -> None:
        self.values = values
        self.calls: list[tuple[str, str, str, str | None]] = []

    async def resolve(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> str | None:
        self.calls.append((tenant_id, key, accessor, run_id))
        return self.values.get(key)


async def test_resolver_byo_requires_base_url_and_model(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("D3BS_PLATFORM_EMBED_BASE_URL", raising=False)
    creds = FakeCreds({"embeddings.base_url": "http://e/v1"})
    with caplog.at_level("WARNING"):
        assert (
            await resolve_tenant_embeddings("t1", creds, accessor="serve:context")  # type: ignore[arg-type]
            is None
        )
    assert any("no embeddings.model" in r.message for r in caplog.records)

    creds2 = FakeCreds(
        {
            "embeddings.base_url": "http://e/v1",
            "embeddings.model": "m",
            "embeddings.api_key": "fake-t1-0123456789",
        }
    )
    # H4: a tenant BYO base_url is validated by the outbound URL policy
    # (strict/untrusted) — allowlist this synthetic test host so the
    # happy path doesn't depend on "e" resolving over real DNS.
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "e")
    emb = await resolve_tenant_embeddings(
        "t1", creds2, accessor="serve:context", run_id="r-9"  # type: ignore[arg-type]
    )
    assert emb is not None and emb.model == "m" and emb.llm_managed is False
    # every key read is audited with accessor + run id
    assert ("t1", "embeddings.base_url", "serve:context", "r-9") in creds2.calls


async def test_resolver_platform_fallback_and_exfiltration_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("D3BS_PLATFORM_EMBED_BASE_URL", "http://platform/v1")
    monkeypatch.setenv("D3BS_PLATFORM_EMBED_MODEL", "pm")
    monkeypatch.setenv("D3BS_PLATFORM_EMBED_API_KEY", "fake-platform-0123456789")
    emb = await resolve_tenant_embeddings(
        "t1", FakeCreds({}), accessor="serve:context"  # type: ignore[arg-type]
    )
    assert emb is not None and emb.llm_managed is True and emb.model == "pm"

    # guard: a tenant-controlled base_url never pairs with the platform key
    # (H4: allowlist this synthetic host — see the BYO test above)
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "tenant")
    creds = FakeCreds(
        {"embeddings.base_url": "http://tenant/v1", "embeddings.model": "tm"}
    )
    emb2 = await resolve_tenant_embeddings(
        "t1", creds, accessor="serve:context"  # type: ignore[arg-type]
    )
    assert emb2 is not None and emb2.llm_managed is False
    assert emb2._api_key is None


async def test_resolver_unconfigured_is_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("D3BS_PLATFORM_EMBED_BASE_URL", raising=False)
    assert (
        await resolve_tenant_embeddings("t1", FakeCreds({}), accessor="serve:context")  # type: ignore[arg-type]
        is None
    )


async def test_resolver_rejects_tenant_ssrf_base_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """H4: a tenant embeddings.base_url pointed at the pod's own cloud
    metadata endpoint is rejected by the outbound URL policy — the
    resolver treats it as unconfigured (context search falls back to
    lexical) rather than constructing a client against it."""
    creds = FakeCreds(
        {
            "embeddings.base_url": "https://169.254.169.254/latest/meta-data/",
            "embeddings.model": "m",
        }
    )
    with caplog.at_level("WARNING"):
        emb = await resolve_tenant_embeddings(
            "t1", creds, accessor="serve:context"  # type: ignore[arg-type]
        )
    assert emb is None
    assert any("outbound URL policy" in r.message for r in caplog.records)


async def test_resolver_rejects_tenant_loopback_base_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """H4: loopback is exactly as disallowed as the metadata IP for a
    tenant-supplied base_url — it would point the worker's outbound
    request at itself, not at anything the tenant controls."""
    monkeypatch.delenv("D3BS_EGRESS_ALLOW_HOSTS", raising=False)
    creds = FakeCreds(
        {"embeddings.base_url": "http://127.0.0.1:9999/v1", "embeddings.model": "m"}
    )
    emb = await resolve_tenant_embeddings(
        "t1", creds, accessor="serve:context"  # type: ignore[arg-type]
    )
    assert emb is None
