"""Per-tenant embedding client for the context store (RAG v1).

BYO OpenAI-compatible ``/embeddings`` endpoint via the ``embeddings.*``
credential keys (``base_url`` + ``model`` required, ``api_key``
optional — keyless self-hosted endpoints like Ollama are legitimate),
with a platform-env fallback (``D3BS_PLATFORM_EMBED_BASE_URL`` /
``_API_KEY`` / ``_MODEL``) mirroring the LLM one — and the same
exfiltration guard: the platform key is never combined with a
tenant-controlled base_url.

Metering follows the builder precedent: one ``context.embed_complete``
log event per call (purpose, llm_managed, prompt tokens); no usage
rows — embedding calls have no run execution.
"""

from __future__ import annotations

import logging
import os
import uuid
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING
from urllib.parse import urljoin

import httpx

from ..core.http_retry import request_with_retry
from ..core.log import log_event
from ..core.urlpolicy import OutboundURLError, validate_outbound_url

if TYPE_CHECKING:
    from .secrets import TenantCredentialStore

_log = logging.getLogger(__name__)

#: Embedding inputs are truncated here — comfortably under the common
#: 8k-token model limits while keeping most documents whole.
EMBED_MAX_CHARS = 12_000


class TenantEmbeddings:
    """One tenant's embedding endpoint; ``embed`` never raises."""

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        api_key: str | None = None,
        llm_managed: bool = False,
        client: httpx.AsyncClient | None = None,
        request_timeout: float = 60.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self.model = model
        self._api_key = api_key
        self.llm_managed = llm_managed
        # Injected client = caller-owned test seam (openai_compat pattern).
        self._client = client
        self._request_timeout = request_timeout
        self._on_usage: Callable[[str, int], Awaitable[None]] | None = None

    def set_usage_sink(self, sink: Callable[[str, int], Awaitable[None]]) -> None:
        """Register a (purpose, prompt_tokens) callback — the billing
        ledger writer in serve mode. Sink failures never fail embeds."""
        self._on_usage = sink

    async def embed(self, text: str, *, purpose: str) -> list[float] | None:
        """One embedding vector, or None on any failure (logged)."""
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        body = {"model": self.model, "input": [text[:EMBED_MAX_CHARS]]}
        owned = self._client is None
        client = self._client or httpx.AsyncClient(timeout=self._request_timeout)
        try:
            resp = await request_with_retry(
                lambda: client.post(
                    urljoin(f"{self._base_url}/", "embeddings"), json=body, headers=headers
                ),
                label="embeddings",
            )
            resp.raise_for_status()
            data = resp.json()
            vector = data["data"][0]["embedding"]
            usage = data.get("usage") or {}
            log_event(
                _log,
                logging.INFO,
                "context.embed_complete",
                purpose=purpose,
                llm_managed=self.llm_managed,
                model=self.model,
                token_input=int(usage.get("prompt_tokens") or 0),
            )
            if self._on_usage is not None:
                try:
                    await self._on_usage(purpose, int(usage.get("prompt_tokens") or 0))
                except Exception:
                    _log.exception("embedding usage sink failed")
            return [float(v) for v in vector]
        except httpx.HTTPStatusError as e:
            # H4: never surface the upstream body — it is attacker-
            # controlled when base_url is tenant-supplied (SSRF).
            correlation_id = uuid.uuid4().hex[:12]
            _log.warning(
                "embedding request failed: HTTP %s correlation_id=%s body=%r",
                e.response.status_code,
                correlation_id,
                e.response.text[:300],
            )
            return None
        except Exception as e:
            _log.warning("embedding request failed: %s", e)
            return None
        finally:
            if owned:
                await client.aclose()


async def resolve_tenant_embeddings(
    tenant_id: str,
    cred_store: TenantCredentialStore,
    *,
    accessor: str,
    run_id: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> TenantEmbeddings | None:
    """The tenant's embedding source, or None when unconfigured.

    Every credential read is audited (accessor/run_id), matching
    ``resolve_tenant_config``. BYO needs ``embeddings.base_url`` AND
    ``embeddings.model``; a base_url without a model is logged and
    treated as unconfigured rather than guessing a model name.
    """

    async def get(key: str) -> str | None:
        return await cred_store.resolve(
            tenant_id, key, accessor=accessor, run_id=run_id
        )

    base_url = await get("embeddings.base_url")
    model = await get("embeddings.model")
    if base_url:
        if not model:
            _log.warning(
                "tenant %s has embeddings.base_url but no embeddings.model — "
                "context search stays lexical",
                tenant_id,
            )
            return None
        # H4: tenant-supplied — strict, untrusted validation. Same
        # treatment as a missing model: log and fall back to lexical
        # search rather than raising, since this runs per-request deep
        # inside context retrieval, not at a place with a client to
        # return a 422 to. The credential was already re-checked at
        # write time (api/connectors.py, `d3bs tenant cred-set`); this
        # is defense in depth against a value written before that check
        # existed, or a store mutated out of band.
        try:
            base_url = validate_outbound_url(
                base_url, purpose="embeddings.base_url", trusted_operator_config=False
            )
        except OutboundURLError as exc:
            _log.warning(
                "tenant %s embeddings.base_url rejected by outbound URL policy: %s",
                tenant_id,
                exc,
            )
            return None
        return TenantEmbeddings(
            base_url=base_url,
            model=model,
            api_key=await get("embeddings.api_key"),
            client=client,
        )
    platform_url = os.environ.get("D3BS_PLATFORM_EMBED_BASE_URL")
    if platform_url:
        # Managed fallback. The platform key is NEVER combined with a
        # tenant base_url (exfiltration guard, same as the LLM path);
        # the tenant may still pick its own model name. This URL is a
        # deployment env var, not tenant input — trusted.
        platform_model = model or os.environ.get("D3BS_PLATFORM_EMBED_MODEL")
        if not platform_model:
            _log.warning(
                "D3BS_PLATFORM_EMBED_BASE_URL set without a model "
                "(D3BS_PLATFORM_EMBED_MODEL) — context search stays lexical"
            )
            return None
        try:
            platform_url = validate_outbound_url(
                platform_url, purpose="embeddings.base_url", trusted_operator_config=True
            )
        except OutboundURLError as exc:
            _log.error(
                "D3BS_PLATFORM_EMBED_BASE_URL rejected by outbound URL policy: %s", exc
            )
            return None
        return TenantEmbeddings(
            base_url=platform_url,
            model=platform_model,
            api_key=os.environ.get("D3BS_PLATFORM_EMBED_API_KEY"),
            llm_managed=True,
            client=client,
        )
    return None
