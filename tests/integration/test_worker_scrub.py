"""M8, DB-free: the worker's write-time scrub hook + redactor registration.

``HostedWorker._register_redactor`` builds the run's known-literal
redactor AND installs `_scrub_store_writes` on the runtime's store, so
node outputs/errors, journal results, and run status_reason are
scrubbed BEFORE they reach Postgres — the serve read path is then safe
regardless of its own redactor. Exercised here against fake store/
runtime objects; no database needed (mirrors test_worker_heartbeat.py).
"""

from __future__ import annotations

from typing import Any

import pytest
from cryptography.fernet import Fernet

from d3bs.core.config import AuthConfig, DevflowConfig, LLMConfig, ProviderConfig
from d3bs.core.secret_scrubber import SecretRedactor
from d3bs.hosted.worker import HostedWorker, _scrub_store_writes


class _FakeStore:
    """Just enough of the store_protocol surface `_scrub_store_writes`
    wraps — records every call so assertions can inspect what actually
    reached "Postgres" after scrubbing."""

    def __init__(self) -> None:
        self.completed: list[dict[str, Any]] = []
        self.statuses: list[dict[str, Any]] = []
        self.journals: list[dict[str, Any]] = []

    async def complete_execution(
        self,
        run_id: str,
        seq: int,
        *,
        status: str,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        token_usage: dict[str, Any] | None = None,
        fires: Any = None,
        epoch: int = 0,
    ) -> None:
        self.completed.append(
            {"run_id": run_id, "seq": seq, "status": status, "outputs": outputs, "error": error}
        )

    async def set_run_status(
        self, run_id: str, status: str, *, reason: str | None = None, epoch: int = 0
    ) -> None:
        self.statuses.append({"run_id": run_id, "status": status, "reason": reason})

    async def journal_complete(
        self,
        *,
        run_id: str,
        idem_key: str,
        status: str,
        result: dict[str, Any] | None = None,
        epoch: int = 0,
    ) -> None:
        self.journals.append(
            {"run_id": run_id, "idem_key": idem_key, "status": status, "result": result}
        )


class _FakeRuntime:
    """Stands in for `tenant_runtime.TenantRuntime` — `_register_redactor`
    only ever touches `.config` and `.store`."""

    def __init__(self) -> None:
        self.config = DevflowConfig(
            providers={
                "jira": ProviderConfig(
                    url="https://jira.example.com",
                    auth=AuthConfig(type="bearer", token="fake-jira-token-0123456789"),
                )
            },
            llm=LLMConfig(provider="openai-compatible", api_key="fake-llm-key-0123456789"),
        )
        self.store = _FakeStore()


def _worker(monkeypatch: pytest.MonkeyPatch) -> HostedWorker:
    monkeypatch.setenv("D3BS_MASTER_KEY", Fernet.generate_key().decode())
    return HostedWorker("postgresql://unused/db")


async def test_scrub_store_writes_redacts_outputs_error_status_reason_and_journal() -> None:
    store = _FakeStore()
    redactor = SecretRedactor(["super-secret-value-0123456789"])
    _scrub_store_writes(store, redactor)

    await store.complete_execution(
        "r1",
        1,
        status="failed",
        outputs={"text": "value is super-secret-value-0123456789"},
        error="leaked super-secret-value-0123456789 in error",
        epoch=0,
    )
    assert "super-secret-value-0123456789" not in str(store.completed[0]["outputs"])
    assert "super-secret-value-0123456789" not in store.completed[0]["error"]

    await store.set_run_status(
        "r1", "failed", reason="quota exceeded for super-secret-value-0123456789",
        epoch=0,
    )
    assert "super-secret-value-0123456789" not in store.statuses[0]["reason"]

    await store.journal_complete(
        run_id="r1",
        idem_key="k1",
        status="done",
        result={"body": "super-secret-value-0123456789"},
        epoch=0,
    )
    assert "super-secret-value-0123456789" not in str(store.journals[0]["result"])


async def test_scrub_store_writes_passes_through_clean_values() -> None:
    """No secrets → nothing rewritten, no crash on None outputs/error."""
    store = _FakeStore()
    _scrub_store_writes(store, SecretRedactor(["unrelated-secret-0123456789"]))
    await store.complete_execution("r1", 1, status="ok", outputs=None, error=None, epoch=0)
    assert store.completed[0] == {
        "run_id": "r1", "seq": 1, "status": "ok", "outputs": None, "error": None
    }


async def test_register_redactor_wraps_store_and_includes_extra_resolved_literals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _worker(monkeypatch)
    runtime = _FakeRuntime()
    worker._register_redactor(
        "acme", runtime, extra=["fake-embeddings-key-abcdef0123456789"]
    )

    # The redactor knows the provider token, the LLM key, AND the extra
    # (resolved-during-build — e.g. embeddings) literal, with no need
    # to keep this file's known-secret list in sync with every
    # credential kind by hand.
    redactor = worker._tenant_redactors["acme"]
    for secret in (
        "fake-jira-token-0123456789",
        "fake-llm-key-0123456789",
        "fake-embeddings-key-abcdef0123456789",
    ):
        out = redactor.scrub(f"leaked {secret} here")
        assert secret not in out.text

    # The runtime's store is now wrapped — a write scrubs before it
    # "reaches" the store, regardless of what the caller passed in.
    await runtime.store.complete_execution(
        "r1", 1, status="failed", error="token fake-jira-token-0123456789 rejected",
        epoch=0,
    )
    assert "fake-jira-token-0123456789" not in runtime.store.completed[0]["error"]
