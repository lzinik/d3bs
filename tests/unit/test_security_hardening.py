"""Tests for security & operability hardening:

  - SandboxConfig.network_mode validation + plumbing through DockerSandbox
  - Glob/Grep workspace-relative resolution in guard_file_tools_to_workspace
  - Extended secret scrubber patterns (anthropic, atlassian, slack, etc.)
  - Daemon: webhook_secret fail-secure + Bearer token gate on /status
  - WorkerPool.live_workers() + /health degradation signalling
  - cache.gc.parse_duration + measure_cache + clean_cache
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from d3bs.core.cache.gc import (
    clean_cache,
    measure_cache,
    parse_duration,
)
from d3bs.core.config import DevflowConfig, ProviderConfig, SandboxConfig
from d3bs.core.hooks import guard_file_tools_to_workspace
from d3bs.core.idempotency import IdempotencyStore
from d3bs.core.queue import AsyncioEventQueue
from d3bs.core.sandbox.docker import DockerSandbox
from d3bs.core.secret_scrubber import SecretRedactor
from d3bs.core.webhooks.server import DaemonStartupError, create_webhook_app

# ===========================================================================
#  SandboxConfig.network_mode
# ===========================================================================


class TestNetworkMode:
    def test_default_is_none(self) -> None:
        # H14: default flipped from "bridge" to "none" — no host network
        # unless explicitly opted in.
        cfg = SandboxConfig()
        assert cfg.network_mode == "none"

    def test_none_accepted(self) -> None:
        cfg = SandboxConfig(network_mode="none")
        assert cfg.network_mode == "none"

    def test_named_network_accepted(self) -> None:
        cfg = SandboxConfig(network_mode="my-isolated-net")
        assert cfg.network_mode == "my-isolated-net"

    def test_rejects_leading_dash(self) -> None:
        with pytest.raises(ValidationError):
            SandboxConfig(network_mode="-rm")

    def test_rejects_whitespace(self) -> None:
        with pytest.raises(ValidationError):
            SandboxConfig(network_mode="bridge attacker")

    def test_rejects_empty(self) -> None:
        with pytest.raises(ValidationError):
            SandboxConfig(network_mode="")

    def test_dockersandbox_threads_network_mode(self) -> None:
        # Just verify the attribute makes it into the instance — we don't
        # actually start a container in unit tests.
        sb = DockerSandbox(network_mode="none")
        assert sb._network_mode == "none"


# ===========================================================================
#  Workspace guard — relative-path resolution
# ===========================================================================


class _FakeSandbox:
    def __init__(self, workspace: str) -> None:
        self._workspace = workspace

    def workspace_path(self) -> str:
        return self._workspace


@pytest.mark.asyncio
async def test_glob_with_absolute_outside_path_denied(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Glob", "tool_input": {"path": "/etc"}},
        "tool-id",
        None,
    )
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


@pytest.mark.asyncio
async def test_grep_with_relative_dot_dot_path_denied(tmp_path: Path) -> None:
    workspace = tmp_path / "wks"
    workspace.mkdir()
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Grep", "tool_input": {"path": "../escape"}},
        "tool-id",
        None,
    )
    # '../escape' relative to workspace resolves to tmp_path/escape — outside
    assert out["hookSpecificOutput"]["permissionDecision"] == "deny"


@pytest.mark.asyncio
async def test_grep_with_relative_inside_path_allowed(tmp_path: Path) -> None:
    workspace = tmp_path / "wks"
    (workspace / "src").mkdir(parents=True)
    sb = _FakeSandbox(str(workspace))
    hook = guard_file_tools_to_workspace(sb)

    out = await hook(
        {"tool_name": "Grep", "tool_input": {"path": "src"}},
        "tool-id",
        None,
    )
    assert out == {}


# ===========================================================================
#  Secret scrubber — extended patterns
# ===========================================================================


class TestExtendedScrubber:
    def setup_method(self) -> None:
        self.r = SecretRedactor()

    def test_anthropic_key(self) -> None:
        text = "config: ANTHROPIC_API_KEY=sk-ant-api03-AAAA-BBBB-CCCC-" + "x" * 80
        out = self.r.scrub(text)
        assert "anthropic_key" in out.detections
        assert "<redacted:anthropic_key>" in out.text

    def test_openai_key(self) -> None:
        text = "OPENAI=sk-proj-" + "A" * 60
        out = self.r.scrub(text)
        assert "openai_key" in out.detections
        assert "sk-proj-" not in out.text

    def test_atlassian_token(self) -> None:
        text = "JIRA_TOKEN=ATATT3xFfGF0" + "B" * 60
        out = self.r.scrub(text)
        assert "atlassian_token" in out.detections

    def test_slack_token(self) -> None:
        text = "xoxb-1234567890-abcdef-XYZ"
        out = self.r.scrub(text)
        assert "slack_token" in out.detections

    def test_npm_token(self) -> None:
        text = "//registry.npmjs.org/:_authToken=npm_" + "X" * 36
        out = self.r.scrub(text)
        assert "npm_token" in out.detections

    def test_google_api_key(self) -> None:
        text = "GOOGLE_API_KEY=AIza" + "X" * 35
        out = self.r.scrub(text)
        assert "google_api_key" in out.detections

    def test_stripe_live_key_redacted(self) -> None:
        text = "sk_live_" + "A" * 30
        out = self.r.scrub(text)
        assert "stripe_live_key" in out.detections

    def test_github_other_tokens(self) -> None:
        for prefix in ("gho_", "ghu_", "ghs_", "ghr_"):
            t = prefix + "X" * 40
            out = self.r.scrub(t)
            assert "github_other" in out.detections, f"missed {prefix}"


# ===========================================================================
#  Daemon: fail-secure on missing webhook_secret + Bearer gate on /status
# ===========================================================================


def _config_with(provider_name: str, secret: str | None) -> DevflowConfig:
    """Build a minimal DevflowConfig with one provider and a given secret."""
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


def test_daemon_refuses_to_start_without_jira_webhook_secret() -> None:
    cfg = _config_with("jira", "")
    with pytest.raises(DaemonStartupError, match="webhook_secret is empty"):
        create_webhook_app(
            cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
        )


def test_daemon_refuses_to_start_without_gitlab_webhook_secret() -> None:
    cfg = _config_with("gitlab", None)
    with pytest.raises(DaemonStartupError, match="webhook_secret is empty"):
        create_webhook_app(
            cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
        )


def test_daemon_starts_when_secrets_are_set() -> None:
    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
    )
    assert app is not None


def test_status_requires_bearer_when_api_token_is_set(monkeypatch) -> None:
    monkeypatch.setenv("D3BS_DAEMON_API_TOKEN", "shhh")
    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
    )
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


def test_status_open_when_no_api_token_set(monkeypatch) -> None:
    monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)
    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
    )
    client = TestClient(app)
    r = client.get("/status")
    assert r.status_code == 200


def test_health_is_public_even_with_api_token(monkeypatch) -> None:
    monkeypatch.setenv("D3BS_DAEMON_API_TOKEN", "shhh")
    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg, AsyncioEventQueue(), IdempotencyStore(":memory:")
    )
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 200


def test_health_reports_degraded_when_workers_dead(monkeypatch) -> None:
    monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)

    class _FakePool:
        expected_workers = 3
        stopped = False

        def live_workers(self) -> int:
            return 1  # 2 of 3 dead

    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg,
        AsyncioEventQueue(),
        IdempotencyStore(":memory:"),
        worker_pool=_FakePool(),
    )
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 503
    body = r.json()
    assert body["status"] == "degraded"
    assert body["workers_live"] == 1
    assert body["workers_expected"] == 3


def test_health_ok_when_all_workers_alive(monkeypatch) -> None:
    monkeypatch.delenv("D3BS_DAEMON_API_TOKEN", raising=False)

    class _FakePool:
        expected_workers = 3
        stopped = False

        def live_workers(self) -> int:
            return 3

    cfg = _config_with("jira", "topsecret")
    app = create_webhook_app(
        cfg,
        AsyncioEventQueue(),
        IdempotencyStore(":memory:"),
        worker_pool=_FakePool(),
    )
    client = TestClient(app)
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


# ===========================================================================
#  Cache GC
# ===========================================================================


class TestParseDuration:
    def test_seconds(self) -> None:
        assert parse_duration("90s") == 90.0

    def test_minutes(self) -> None:
        assert parse_duration("5m") == 300.0

    def test_hours(self) -> None:
        assert parse_duration("2h") == 7200.0

    def test_days(self) -> None:
        assert parse_duration("30d") == 30 * 86400.0

    def test_weeks(self) -> None:
        assert parse_duration("1w") == 604800.0

    def test_rejects_unitless(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("30")

    def test_rejects_negative(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("-3d")

    def test_rejects_unknown_unit(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("3y")

    def test_rejects_empty(self) -> None:
        with pytest.raises(ValueError):
            parse_duration("")


@pytest.mark.asyncio
async def test_measure_cache_empty(tmp_path: Path) -> None:
    stats = measure_cache(cache_root_override=tmp_path)
    assert stats.total_bytes == 0
    assert stats.total_entries == 0


@pytest.mark.asyncio
async def test_clean_cache_all(tmp_path: Path) -> None:
    # Lay down a fake cache layout
    profiles = tmp_path / "profiles" / "host" / "ns"
    profiles.mkdir(parents=True)
    (profiles / "repo.json").write_text('{"v": 1}')

    contexts = tmp_path / "contexts" / "host" / "ns" / "repo"
    contexts.mkdir(parents=True)
    (contexts / "TICK-1.json").write_text('{"v": 1}')

    report = await clean_cache(policy="all", cache_root_override=tmp_path)
    assert report.entries_removed == 2
    assert report.bytes_freed > 0
    assert not (profiles / "repo.json").exists()
    assert not (contexts / "TICK-1.json").exists()


@pytest.mark.asyncio
async def test_clean_cache_dry_run_does_not_delete(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles" / "host"
    profiles.mkdir(parents=True)
    f = profiles / "x.json"
    f.write_text('{"v": 1}')

    report = await clean_cache(
        policy="all", cache_root_override=tmp_path, dry_run=True
    )
    assert report.entries_removed == 1
    assert f.exists()  # untouched


@pytest.mark.asyncio
async def test_clean_cache_older_than(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)

    fresh = profiles / "fresh.json"
    fresh.write_text("{}")

    old = profiles / "old.json"
    old.write_text("{}")
    # Backdate "old" by 10 days
    ten_days_ago = time.time() - 10 * 86400
    os.utime(old, (ten_days_ago, ten_days_ago))

    # Cutoff: 5 days. Only "old" should go.
    report = await clean_cache(
        policy="older-than",
        older_than_seconds=5 * 86400,
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert fresh.exists()
    assert not old.exists()


@pytest.mark.asyncio
async def test_clean_cache_tier_filter(tmp_path: Path) -> None:
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)
    (profiles / "p.json").write_text("{}")

    contexts = tmp_path / "contexts"
    contexts.mkdir(parents=True)
    (contexts / "c.json").write_text("{}")

    # Only clean profiles
    report = await clean_cache(
        policy="all",
        tiers=["profiles"],
        cache_root_override=tmp_path,
    )
    assert report.entries_removed == 1
    assert not (profiles / "p.json").exists()
    assert (contexts / "c.json").exists()


@pytest.mark.asyncio
async def test_clean_cache_refuses_to_escape_root(tmp_path: Path) -> None:
    # Even if a symlink in the cache points outside, we should not follow it
    # and delete the target. This is the safety property.
    profiles = tmp_path / "profiles"
    profiles.mkdir(parents=True)

    outside = tmp_path.parent / "should_survive.txt"
    outside.write_text("important")

    sneaky = profiles / "sneaky.json"
    try:
        sneaky.symlink_to(outside)
    except OSError:
        pytest.skip("symlinks not supported on this filesystem")

    await clean_cache(policy="all", cache_root_override=tmp_path)
    # The symlink can be removed; the actual outside file must stay.
    assert outside.exists()
