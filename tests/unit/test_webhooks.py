"""Tests for webhook handlers and the FastAPI webhook server."""

from __future__ import annotations

import hashlib
import hmac
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from d3bs.core.idempotency import IdempotencyStore
from d3bs.core.queue import AsyncioEventQueue
from d3bs.core.webhooks.gitlab_handler import (
    GitLabTokenError,
    GitLabWebhookError,
    parse_gitlab_webhook,
)
from d3bs.core.webhooks.jira_handler import (
    JiraSignatureError,
    JiraWebhookError,
    parse_jira_webhook,
)
from d3bs.core.webhooks.server import DaemonStartupError, create_webhook_app

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _jira_sig(body: bytes, secret: str) -> str:
    mac = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return f"sha256={mac}"


def _make_jira_payload(labels: list[str] | None = None) -> dict:
    return {
        "webhookEvent": "jira:issue_created",
        "issue": {
            "key": "PROJ-42",
            "fields": {
                "labels": labels if labels is not None else ["d3bs"],
            },
        },
    }


def _make_gitlab_note_payload(note: str = "@d3bs please fix this") -> dict:
    return {
        "object_kind": "note",
        "event_type": "note",
        "object_attributes": {"note": note},
        "merge_request": {
            "iid": 7,
            "labels": [],
        },
        "project": {
            "path_with_namespace": "team/app",
            "web_url": "https://gitlab.example.com/team/app",
        },
    }


# ---------------------------------------------------------------------------
# Jira handler unit tests
# ---------------------------------------------------------------------------

class TestJiraHandler:
    def test_valid_payload_parses(self):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        secret = "my-secret"
        event = parse_jira_webhook(
            payload,
            webhook_secret=secret,
            signature_header=_jira_sig(body, secret),
            payload_bytes=body,
            event_id_header="uuid-abc",
        )
        assert event.event_id == "uuid-abc"
        assert event.event_type == "jira.ticket_triggered"
        assert event.ticket_id == "PROJ-42"
        assert event.mr_id is None

    def test_bad_signature_raises(self):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        with pytest.raises(JiraSignatureError):
            parse_jira_webhook(
                payload,
                webhook_secret="correct-secret",
                signature_header="sha256=wronghex",
                payload_bytes=body,
            )

    def test_missing_signature_header_raises(self):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        with pytest.raises(JiraSignatureError, match="Missing"):
            parse_jira_webhook(
                payload,
                webhook_secret="secret",
                signature_header="",
                payload_bytes=body,
            )

    def test_wrong_event_type_raises(self):
        payload = {"webhookEvent": "sprint_started", "issue": {"key": "X"}}
        body = json.dumps(payload).encode()
        secret = "s"
        with pytest.raises(JiraWebhookError, match="Unhandled"):
            parse_jira_webhook(
                payload,
                webhook_secret=secret,
                signature_header=_jira_sig(body, secret),
                payload_bytes=body,
            )

    def test_missing_label_raises(self):
        payload = _make_jira_payload(labels=["other-label"])
        body = json.dumps(payload).encode()
        secret = "s"
        with pytest.raises(JiraWebhookError, match="label"):
            parse_jira_webhook(
                payload,
                webhook_secret=secret,
                signature_header=_jira_sig(body, secret),
                payload_bytes=body,
            )

    def test_fallback_event_id_generated(self):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        secret = "s"
        event = parse_jira_webhook(
            payload,
            webhook_secret=secret,
            signature_header=_jira_sig(body, secret),
            payload_bytes=body,
            event_id_header=None,
        )
        assert event.event_id  # some UUID generated


# ---------------------------------------------------------------------------
# GitLab handler unit tests
# ---------------------------------------------------------------------------

class TestGitLabHandler:
    def test_valid_note_with_mention(self):
        payload = _make_gitlab_note_payload("@d3bs please fix this")
        event = parse_gitlab_webhook(
            payload,
            webhook_secret="secret",
            token_header="secret",
            event_id_header="gl-uuid-1",
        )
        assert event.event_id == "gl-uuid-1"
        assert event.event_type == "gitlab.note_added"
        assert event.mr_id == "7"
        assert event.repo_host == "gitlab.example.com"

    def test_wrong_token_raises(self):
        payload = _make_gitlab_note_payload()
        with pytest.raises(GitLabTokenError):
            parse_gitlab_webhook(
                payload,
                webhook_secret="correct",
                token_header="wrong",
            )

    def test_missing_token_raises(self):
        payload = _make_gitlab_note_payload()
        with pytest.raises(GitLabTokenError, match="Missing"):
            parse_gitlab_webhook(
                payload,
                webhook_secret="secret",
                token_header="",
            )

    def test_non_note_event_raises(self):
        payload = {"event_type": "push", "merge_request": {"iid": 1}}
        with pytest.raises(GitLabWebhookError, match="note"):
            parse_gitlab_webhook(
                payload,
                webhook_secret="s",
                token_header="s",
            )

    def test_note_without_mention_no_label_raises(self):
        payload = _make_gitlab_note_payload("just a comment, nothing special")
        with pytest.raises(GitLabWebhookError):
            parse_gitlab_webhook(
                payload,
                webhook_secret="s",
                token_header="s",
            )

    def test_note_triggers_by_mr_label(self):
        payload = _make_gitlab_note_payload("just a comment")
        payload["merge_request"]["labels"] = [{"title": "d3bs"}]
        event = parse_gitlab_webhook(
            payload,
            webhook_secret="s",
            token_header="s",
        )
        assert event.event_type == "gitlab.note_added"

    def test_fallback_event_id(self):
        payload = _make_gitlab_note_payload()
        event = parse_gitlab_webhook(
            payload,
            webhook_secret="s",
            token_header="s",
            event_id_header=None,
        )
        assert event.event_id  # generated UUID


# ---------------------------------------------------------------------------
# FastAPI server integration tests (TestClient, no real network)
# ---------------------------------------------------------------------------

def _make_config(tmp_path: Path):
    """Build a minimal DevflowConfig for testing."""
    from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig, SandboxConfig
    return DevflowConfig(
        default_model="claude-3-5-sonnet-20241022",
        log_level="INFO",
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="tok"),
                webhook_secret="jira-secret",
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="tok"),
                webhook_secret="gl-secret",
            ),
        },
    )


@pytest.fixture
def client(tmp_path):
    config = _make_config(tmp_path)
    queue = AsyncioEventQueue()
    idempotency = IdempotencyStore(tmp_path / "idem.db")
    app = create_webhook_app(config, queue, idempotency)
    return TestClient(app)


class TestWebhookServer:
    def test_health(self, client):
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        # Health now also reports worker-pool liveness; only enforce status==ok
        # (the worker counts depend on whether a pool is wired in, which the
        # webhook server tests don't necessarily do).
        assert body["status"] == "ok"

    def test_status(self, client):
        resp = client.get("/status")
        assert resp.status_code == 200
        data = resp.json()
        assert "queue_size" in data
        assert "workers" in data

    def test_jira_webhook_queued(self, client, tmp_path):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        secret = "jira-secret"
        resp = client.post(
            "/webhooks/jira",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Hub-Signature-256": _jira_sig(body, secret),
                "X-Atlassian-Webhook-Identifier": "test-uuid-001",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "queued"
        assert data["event_id"] == "test-uuid-001"

    def test_jira_bad_signature_401(self, client):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        resp = client.post(
            "/webhooks/jira",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Hub-Signature-256": "sha256=badhex",
                "X-Atlassian-Webhook-Identifier": "test-uuid-002",
            },
        )
        assert resp.status_code == 401

    def test_jira_duplicate_409(self, client):
        payload = _make_jira_payload()
        body = json.dumps(payload).encode()
        secret = "jira-secret"
        headers = {
            "Content-Type": "application/json",
            "X-Hub-Signature-256": _jira_sig(body, secret),
            "X-Atlassian-Webhook-Identifier": "dup-uuid-999",
        }
        resp1 = client.post("/webhooks/jira", content=body, headers=headers)
        assert resp1.status_code == 200
        resp2 = client.post("/webhooks/jira", content=body, headers=headers)
        assert resp2.status_code == 409

    def test_gitlab_webhook_queued(self, client):
        payload = _make_gitlab_note_payload()
        body = json.dumps(payload).encode()
        resp = client.post(
            "/webhooks/gitlab",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Gitlab-Token": "gl-secret",
                "X-Gitlab-Event-UUID": "gl-test-uuid-001",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "queued"

    def test_gitlab_bad_token_401(self, client):
        payload = _make_gitlab_note_payload()
        body = json.dumps(payload).encode()
        resp = client.post(
            "/webhooks/gitlab",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Gitlab-Token": "wrong-token",
                "X-Gitlab-Event-UUID": "gl-test-uuid-002",
            },
        )
        assert resp.status_code == 401

    def test_jira_invalid_json_400(self, client):
        """Invalid JSON is still surfaced as 400 — but only once the
        signature has already checked out (L4: verify-before-parse)."""
        body = b"not json {{{"
        secret = "jira-secret"
        resp = client.post(
            "/webhooks/jira",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Hub-Signature-256": _jira_sig(body, secret),
            },
        )
        assert resp.status_code == 400

    def test_jira_unsigned_invalid_json_401_not_400(self, client):
        """L4: verify BEFORE parse — an unsigned/unauthenticated
        request must 401 even when its body isn't valid JSON. No JSON
        parse ever happens for a caller that can't produce a valid
        signature."""
        resp = client.post(
            "/webhooks/jira",
            content=b"not json {{{",
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 401

    def test_gitlab_unsigned_invalid_json_401_not_400(self, client):
        resp = client.post(
            "/webhooks/gitlab",
            content=b"not json {{{",
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 401


# ===========================================================================
#  Daemon: fail-secure on missing webhook_secret + Bearer gate on /status +
#  /health degradation signalling from the worker pool
#  (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


def _config_with(provider_name: str, secret: str | None):
    """Build a minimal DevflowConfig with one provider and a given secret."""
    from d3bs.core.config import DevflowConfig, ProviderConfig

    auth = {"type": "bearer", "token": "tok"}
    return DevflowConfig(
        providers={
            provider_name: ProviderConfig(
                url="https://example.com",
                auth=auth,
                webhook_secret=secret,
            )
        },
    )


class TestDaemonSecurity:
    def test_refuses_to_start_without_jira_webhook_secret(self) -> None:
        cfg = _config_with("jira", "")
        with pytest.raises(DaemonStartupError, match="webhook_secret is empty"):
            create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))

    def test_refuses_to_start_without_gitlab_webhook_secret(self) -> None:
        cfg = _config_with("gitlab", None)
        with pytest.raises(DaemonStartupError, match="webhook_secret is empty"):
            create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))

    def test_starts_when_secrets_are_set(self) -> None:
        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))
        assert app is not None

    def test_status_requires_bearer_when_api_token_is_set(self, monkeypatch) -> None:
        monkeypatch.setenv("D3BS_DAEMON_API_TOKEN", "shhh")
        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))
        client = TestClient(app)

        # No header → 401
        r = client.get("/status")
        assert r.status_code == 401

        # Wrong token → 401
        r = client.get("/status", headers={"Authorization": "Bearer wrong"})
        assert r.status_code == 401

        # Correct token → 200
        r = client.get("/status", headers={"Authorization": "Bearer shhh"})
        assert r.status_code == 200

    def test_status_open_when_no_api_token_set(self, monkeypatch) -> None:
        monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)
        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))
        client = TestClient(app)
        r = client.get("/status")
        assert r.status_code == 200

    def test_health_is_public_even_with_api_token(self, monkeypatch) -> None:
        monkeypatch.setenv("D3BS_DAEMON_API_TOKEN", "shhh")
        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"))
        client = TestClient(app)
        r = client.get("/health")
        assert r.status_code == 200

    def test_health_reports_degraded_when_workers_dead(self, monkeypatch) -> None:
        monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)

        class _FakePool:
            expected_workers = 3
            stopped = False

            def live_workers(self) -> int:
                return 1  # 2 of 3 dead

        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(
            cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"), worker_pool=_FakePool()
        )
        client = TestClient(app)
        r = client.get("/health")
        assert r.status_code == 503
        body = r.json()
        assert body["status"] == "degraded"
        assert body["workers_live"] == 1
        assert body["workers_expected"] == 3

    def test_health_ok_when_all_workers_alive(self, monkeypatch) -> None:
        monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)

        class _FakePool:
            expected_workers = 3
            stopped = False

            def live_workers(self) -> int:
                return 3

        cfg = _config_with("jira", "topsecret")
        app = create_webhook_app(
            cfg, AsyncioEventQueue(), IdempotencyStore(":memory:"), worker_pool=_FakePool()
        )
        client = TestClient(app)
        r = client.get("/health")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"
