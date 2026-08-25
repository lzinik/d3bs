"""Recording provider fakes — the exit-harness seam.

Enabled by ``D3BS_FAKE_PROVIDERS=1`` (see ``tenant_runtime``): every
provider method call appends a JSONL row to
``$D3BS_FAKE_PROVIDERS_LOG`` carrying the tenant the runtime was built
for and the credential value it resolved — the cross-process record the
Phase 5 exit harness asserts on ("each run used exactly its tenant's
sentinel token"). Canned return values keep ci_babysitter-shaped
workflows moving: MR merged, CI success.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from ..core.config import DevflowConfig


class RecordingProviderClient:
    def __init__(self, tenant_id: str, provider: str, token: str | None) -> None:
        self._tenant = tenant_id
        self._provider = provider
        self._token = token

    def _record(self, method: str, **kwargs: Any) -> None:
        path = os.environ.get("D3BS_FAKE_PROVIDERS_LOG")
        if not path:
            return
        row = {
            "ts": time.time(),
            "tenant": self._tenant,
            "provider": self._provider,
            "token": self._token,
            "method": method,
            **{k: str(v) for k, v in kwargs.items()},
        }
        with open(path, "a") as fh:
            fh.write(json.dumps(row) + "\n")

    async def fetch_mr_state(self, repo: Any, *, mr_id: str) -> dict[str, Any]:
        self._record("fetch_mr_state", repo=repo, mr_id=mr_id)
        return {"state": "merged", "has_conflicts": False, "approved": True,
                "behind_count": 0}

    async def latest_pipeline_status(self, repo: Any, *, mr_id: str) -> str:
        self._record("latest_pipeline_status", repo=repo, mr_id=mr_id)
        return "success"

    async def post_mr_comment(self, repo: Any, mr_id: str, body: str) -> None:
        self._record("post_mr_comment", repo=repo, mr_id=mr_id, body=body[:80])

    async def fetch_ticket(self, ticket_id: str) -> dict[str, Any]:
        self._record("fetch_ticket", ticket_id=ticket_id)
        return {"key": ticket_id, "summary": "fake", "description": "fake",
                "status": "To Do", "in_scope": [], "acceptance_criteria": []}

    async def post_comment(self, ticket_id: str, body: str) -> None:
        self._record("post_comment", ticket_id=ticket_id, body=body[:80])

    async def aclose(self) -> None:
        return None


def build_recording_providers(
    tenant_id: str, config: DevflowConfig
) -> dict[str, Any]:
    providers: dict[str, Any] = {}
    for name, pc in config.providers.items():
        token = pc.auth.token or pc.auth.password
        providers[name] = RecordingProviderClient(tenant_id, name, token)
    return providers
