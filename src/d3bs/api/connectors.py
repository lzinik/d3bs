"""Connector setup — catalog-driven, mode-aware.

The client renders blindly from ``GET /api/connectors/catalog``
(descriptors with typed fields), lists what's configured from
``GET /api/connectors``, and writes through the generic
``PUT /api/connectors/{id}`` with ``{"values": {...}}``.

Two backends, selected by ``app.state.mode``:

- **web** (self-hosted): the OS keyring via ``core.credentials`` —
  unchanged semantics, including ``restart_required: true`` (provider
  clients are built once per process).
- **serve** (hosted): the authenticated tenant's encrypted credential
  store (``app.state.cred_store`` + ``request.state.principal``) —
  every write audited, ``restart_required: false`` (runtimes are built
  per run, so changes apply from the next run). Status is derived from
  ``list_keys`` only: zero decrypts, zero audit noise, and secret
  values never travel back over HTTP by construction.

No ``d3bs.hosted`` imports here: the no-SDK leg and the import gate
subprocess-import this module without the postgres extra.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from ..core import credentials
from ..core.urlpolicy import OutboundURLError, validate_outbound_url
from .auth import require_token

router = APIRouter(dependencies=[Depends(require_token)])

FieldType = Literal["text", "password", "email", "url"]


class CatalogField(BaseModel):
    key: str
    label: str
    type: FieldType = "text"
    required: bool = False
    placeholder: str | None = None


class CatalogEntry(BaseModel):
    id: str
    title: str
    description: str
    fields: list[CatalogField] = Field(default_factory=list)
    available: bool = True
    notes: str | None = None


def _field(key: str, label: str, type_: FieldType = "text", *, required: bool = False,
           placeholder: str | None = None) -> CatalogField:
    return CatalogField(
        key=key, label=label, type=type_, required=required, placeholder=placeholder
    )


def _catalog(mode: str) -> list[CatalogEntry]:
    serve = mode == "serve"
    entries = [
        CatalogEntry(
            id="github",
            title="GitHub",
            description="Pull requests, checks, and comments on github.com "
            "or GitHub Enterprise.",
            fields=(
                [
                    _field("token", "Access token", "password", required=True,
                           placeholder="a fine-grained or classic PAT"),
                    _field("url", "API URL", "url",
                           placeholder="https://api.github.com"),
                ]
                if serve
                else []
            ),
            available=serve,
            notes=None if serve else
            "In self-hosted mode GitHub is configured via the GITHUB_TOKEN "
            "environment variable of the `d3bs web` process.",
        ),
        CatalogEntry(
            id="gitlab",
            title="GitLab",
            description="Merge requests and pipelines on gitlab.com or "
            "self-managed GitLab.",
            fields=[
                _field("url", "URL", "url", required=True,
                       placeholder="https://gitlab.com"),
                _field("token", "Access token", "password", required=True),
            ],
        ),
        CatalogEntry(
            id="jira",
            title="Jira",
            description="Ticket source. Cloud instances use email + API "
            "token; server instances a bearer token.",
            fields=[
                _field("url", "URL", "url", required=True,
                       placeholder="https://yourteam.atlassian.net"),
                _field("email", "Email (Jira Cloud only)", "email"),
                _field("token", "API token", "password", required=True),
            ],
        ),
        CatalogEntry(
            id="llm",
            title="LLM provider",
            description="The model that powers agent nodes.",
            fields=(
                [
                    _field("provider", "Provider",
                           placeholder="openai-compatible"),
                    _field("model", "Model", placeholder="gpt-4o-mini"),
                    _field("api_key", "API key", "password"),
                    _field("base_url", "Base URL", "url",
                           placeholder="https://api.openai.com/v1 or a local endpoint"),
                ]
                if serve
                else [_field("api_key", "API key", "password", required=True)]
            ),
            notes=None if serve else
            "Provider, model, and base URL are configured on the server "
            "(config file or D3BS_LLM_* environment); only the key is stored here.",
        ),
    ]
    if serve:
        entries.append(
            CatalogEntry(
                id="embeddings",
                title="Embeddings",
                description="Semantic search for the context store — an "
                "OpenAI-compatible /embeddings endpoint.",
                fields=[
                    _field("base_url", "Base URL", "url", required=True,
                           placeholder="https://api.openai.com/v1 or a local endpoint"),
                    _field("model", "Model", required=True,
                           placeholder="text-embedding-3-small or nomic-embed-text"),
                    _field("api_key", "API key", "password"),
                ],
                notes="Optional — without it (or without the pgvector "
                "extension in the database) context search stays lexical.",
            )
        )
        for provider in ("github", "gitlab", "jira"):
            entries.append(
                CatalogEntry(
                    id=f"webhook.{provider}",
                    title=f"{provider.title()} webhook secret",
                    description=f"Verifies {provider} deliveries to your "
                    "tenant webhook endpoint. Required before saving a "
                    f"workflow with a {provider} webhook trigger.",
                    fields=[_field("secret", "Webhook secret", "password",
                                   required=True)],
                )
            )
    return entries


def _entry(mode: str, connector_id: str) -> CatalogEntry:
    for entry in _catalog(mode):
        if entry.id == connector_id:
            return entry
    raise HTTPException(status_code=404, detail=f"unknown connector {connector_id!r}")


class PutConnectorRequest(BaseModel):
    values: dict[str, str] = Field(default_factory=dict)


def _mode(request: Request) -> str:
    return str(request.app.state.mode)


# ---------------------------------------------------------------------------
#  Catalog + status
# ---------------------------------------------------------------------------


@router.get("/connectors/catalog")
async def get_catalog(request: Request) -> dict[str, Any]:
    mode = _mode(request)
    return {
        "mode": mode,
        "connectors": [e.model_dump() for e in _catalog(mode)],
    }


@router.get("/connectors")
async def get_connectors(request: Request) -> dict[str, Any]:
    mode = _mode(request)
    if mode == "serve":
        principal = request.state.principal
        keys = await request.app.state.cred_store.list_keys(principal.tenant_id)
        configured = []
        for entry in _catalog("serve"):
            mine = sorted(k for k in keys if k.startswith(entry.id + "."))
            if mine:
                configured.append(
                    {
                        "id": entry.id,
                        "title": entry.title,
                        "configured": True,
                        "details": {"keys": mine},
                    }
                )
        return {"mode": "serve", "restart_required": False, "configured": configured}

    stored = await asyncio.to_thread(credentials.get_stored_status)
    configured = []
    if "jira" in stored:
        configured.append(
            {
                "id": "jira",
                "title": "Jira",
                "configured": True,
                "details": {
                    "url": stored["jira"].get("url"),
                    "auth_type": stored["jira"].get("auth_type"),
                    "email": stored["jira"].get("email"),
                },
            }
        )
    if "gitlab" in stored:
        configured.append(
            {
                "id": "gitlab",
                "title": "GitLab",
                "configured": True,
                "details": {"url": stored["gitlab"].get("url")},
            }
        )
    if os.environ.get("GITHUB_TOKEN"):
        configured.append(
            {
                "id": "github",
                "title": "GitHub",
                "configured": True,
                "details": {"source": "environment"},
            }
        )
    llm = request.app.state.runtime.config.llm
    configured.append(
        {
            "id": "llm",
            "title": "LLM provider",
            "configured": bool(llm.api_key) or "llm" in stored,
            "details": {
                "provider": llm.provider,
                "model": llm.model,
                "base_url": llm.base_url,
                "key_configured": bool(llm.api_key) or "llm" in stored,
            },
        }
    )
    return {"mode": "web", "restart_required": True, "configured": configured}


# ---------------------------------------------------------------------------
#  Writes
# ---------------------------------------------------------------------------


def _validate_values(entry: CatalogEntry, values: dict[str, str], *, mode: str) -> None:
    known = {f.key for f in entry.fields}
    unknown = sorted(set(values) - known)
    if unknown:
        raise HTTPException(
            status_code=422, detail=f"unknown fields for {entry.id!r}: {unknown}"
        )
    missing = [f.key for f in entry.fields if f.required and not values.get(f.key, "").strip()]
    if missing:
        raise HTTPException(
            status_code=422, detail=f"missing required fields: {missing}"
        )

    # H4: every FieldType "url" value is validated against the outbound
    # URL policy before it is ever stored — the SSRF fix has to live at
    # write time because both the keyring (web mode) and the tenant
    # credential store (serve mode) are read back verbatim by code that
    # makes outbound requests with no validation of its own on the read
    # side (see build_driver / TenantEmbeddings / the provider clients).
    #
    # Trust tier: "serve" mode writes are the authenticated tenant's own
    # input over the hosted API — always strict/untrusted. "web" mode
    # writes are the single self-hosted operator's own keyring entry
    # (equivalent to hand-editing a local config file, e.g. pointing
    # GitLab/Jira at an internal address on their own network) — treated
    # as operator-trusted, same tier as `D3BS_LLM_BASE_URL` and an
    # explicit `--config` YAML file (core/config.py).
    trusted = mode != "serve"
    for field_def in entry.fields:
        if field_def.type != "url":
            continue
        raw = values.get(field_def.key, "").strip()
        if not raw:
            continue
        try:
            values[field_def.key] = validate_outbound_url(
                raw,
                purpose=f"{entry.id}.{field_def.key}",
                trusted_operator_config=trusted,
            )
        except OutboundURLError as exc:
            raise HTTPException(
                status_code=422, detail=f"{entry.id}.{field_def.key}: {exc}"
            ) from exc


@router.put("/connectors/{connector_id}")
async def put_connector(
    request: Request, connector_id: str, body: PutConnectorRequest
) -> dict[str, Any]:
    mode = _mode(request)
    entry = _entry(mode, connector_id)
    if not entry.available:
        raise HTTPException(
            status_code=422, detail=entry.notes or "not settable in this mode"
        )
    _validate_values(entry, body.values, mode=mode)

    if mode == "serve":
        if connector_id == "llm" and body.values.get("provider") == "anthropic":
            raise HTTPException(
                status_code=422,
                detail="llm.provider=anthropic is not supported in hosted mode "
                "(process-global key injection); use openai-compatible — see "
                "docs/hosted.md",
            )
        principal = request.state.principal
        cred_store = request.app.state.cred_store
        for key, value in body.values.items():
            if value.strip():
                await cred_store.set(
                    principal.tenant_id,
                    f"{connector_id}.{key}",
                    value,
                    accessor="serve:connectors",
                )
        return {"restart_required": False, "applies": "next_run"}

    # web mode: the keyring, exactly as before
    values = body.values
    if connector_id == "jira":
        auth_type = "basic" if values.get("email") else "bearer"
        await asyncio.to_thread(
            credentials.store_jira,
            values["url"],
            auth_type,
            values["token"],
            values.get("email") or None,
        )
    elif connector_id == "gitlab":
        await asyncio.to_thread(credentials.store_gitlab, values["url"], values["token"])
    elif connector_id == "llm":
        await asyncio.to_thread(credentials.store_llm_key, values["api_key"])
    else:  # github (available=False handled above); defensive
        raise HTTPException(status_code=422, detail="not settable in web mode")
    return {"restart_required": True}


@router.delete("/connectors/{connector_id}")
async def delete_connector(request: Request, connector_id: str) -> dict[str, Any]:
    mode = _mode(request)
    _entry(mode, connector_id)  # 404 on unknown
    if mode == "serve":
        principal = request.state.principal
        cred_store = request.app.state.cred_store
        keys = await cred_store.list_keys(principal.tenant_id)
        removed = sorted(k for k in keys if k.startswith(connector_id + "."))
        for key in removed:
            await cred_store.delete(
                principal.tenant_id, key, accessor="serve:connectors"
            )
        return {"restart_required": False, "removed": removed}
    if connector_id not in ("jira", "gitlab", "llm"):
        raise HTTPException(
            status_code=422, detail="not removable in web mode"
        )
    await asyncio.to_thread(credentials.clear_provider, connector_id)
    return {"restart_required": True}
