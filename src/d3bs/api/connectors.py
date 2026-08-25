"""Connector setup endpoints — status without secrets, keyring writes.

GETs return booleans and non-secret metadata only; token/key values
never travel back over HTTP. Provider clients are built once at
lifespan startup, so writes answer ``restart_required: true`` — the UI
shows a banner rather than pretending a hot reload happened.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from ..core import credentials
from .auth import require_token

router = APIRouter(dependencies=[Depends(require_token)])

RESTART = {"restart_required": True}


class JiraConnectorRequest(BaseModel):
    url: str
    token: str
    email: str | None = None


class GitlabConnectorRequest(BaseModel):
    url: str
    token: str


class LlmConnectorRequest(BaseModel):
    api_key: str


@router.get("/connectors")
async def get_connectors(request: Request) -> dict[str, Any]:
    stored = await asyncio.to_thread(credentials.get_stored_status)
    llm = request.app.state.runtime.config.llm
    return {
        "providers": stored,
        "github": {
            "configured": bool(os.environ.get("GITHUB_TOKEN")),
            "source": "environment",  # no keyring slot for GitHub today
        },
        "llm": {
            "provider": llm.provider,
            "model": llm.model,
            "base_url": llm.base_url,
            "key_configured": bool(llm.api_key) or "llm" in stored,
        },
    }


@router.put("/connectors/jira")
async def put_jira(body: JiraConnectorRequest) -> dict[str, bool]:
    auth_type = "basic" if body.email else "bearer"
    await asyncio.to_thread(
        credentials.store_jira, body.url, auth_type, body.token, body.email
    )
    return RESTART


@router.put("/connectors/gitlab")
async def put_gitlab(body: GitlabConnectorRequest) -> dict[str, bool]:
    await asyncio.to_thread(credentials.store_gitlab, body.url, body.token)
    return RESTART


@router.put("/connectors/llm")
async def put_llm(body: LlmConnectorRequest) -> dict[str, bool]:
    await asyncio.to_thread(credentials.store_llm_key, body.api_key)
    return RESTART


@router.delete("/connectors/{provider}")
async def delete_connector(provider: str) -> dict[str, bool]:
    if provider not in ("jira", "gitlab", "llm"):
        raise HTTPException(status_code=404, detail=f"unknown connector {provider!r}")
    await asyncio.to_thread(credentials.clear_provider, provider)
    return RESTART
