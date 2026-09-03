"""`d3bs tenant cred-set`: the outbound URL policy on the other write
path into the tenant credential store (H4, alongside PUT
/api/connectors/{id} in test_api_connectors.py).

Only the rejection path is exercised here — a value that passes
validation falls through into ``PostgresCredentialStore`` (a
``d3bs.hosted`` import + a real Postgres connection), which belongs in
tests/integration, not here.
"""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from d3bs.cli import app

runner = CliRunner()


@pytest.fixture(autouse=True)
def _master_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_MASTER_KEY", "fake-master-key-not-a-real-fernet-key")


def _set(monkeypatch: pytest.MonkeyPatch, key: str, value: str) -> object:
    monkeypatch.setenv("CRED_VALUE", value)
    return runner.invoke(
        app, ["tenant", "cred-set", "acme", key, "--value-env", "CRED_VALUE"]
    )


def test_cred_set_rejects_ssrf_url(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _set(
        monkeypatch, "llm.base_url", "https://169.254.169.254/latest/meta-data/"
    )
    assert result.exit_code == 2
    assert "rejected" in result.output


def test_cred_set_rejects_http_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _set(monkeypatch, "gitlab.url", "http://gitlab.tenant-internal.example")
    assert result.exit_code == 2
    assert "rejected" in result.output


def test_cred_set_rejects_loopback_embeddings_url(monkeypatch: pytest.MonkeyPatch) -> None:
    result = _set(monkeypatch, "embeddings.base_url", "http://127.0.0.1:9999/v1")
    assert result.exit_code == 2
    assert "rejected" in result.output
