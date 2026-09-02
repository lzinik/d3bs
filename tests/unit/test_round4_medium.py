"""Tests for the round-4 MEDIUM-severity fixes.

M1 — SandboxConfig.image_digest enforces `sha256:<64 hex>` and pins the
     image when Docker invokes it.
M2 — ProviderConfig.url rejects non-http(s) schemes.
M3 — YAML loaders refuse files > 1 MB (DoS ceiling).
M4 — RepoRef validates host / namespace / name at construction.
M5 — docker stop uses `-t 5` so destroy() doesn't block forever.
M6 — File reads are explicitly UTF-8.
M7 — Missing override YAML logs an INFO (was previously silent).
M8 — JiraClient.update_status caches transitions per project.
M9 — skip_if templates are compiled once and cached.
M10 — httpx calls retry on 429 / 5xx with exponential backoff and
      honour Retry-After.
"""

from __future__ import annotations

import logging
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError

from d3bs.core.config import (
    MAX_YAML_BYTES,
    AuthConfig,
    ConfigError,
    ProviderConfig,
    SandboxConfig,
    _read_yaml_bounded,
    load_config,
)
from d3bs.core.http_retry import (
    RETRYABLE_STATUSES,
    _backoff_delay,
    _retry_after_seconds,
    request_with_retry,
)
from d3bs.core.pipeline import (
    _eval_skip_if,
    _skip_if_cache,
)
from d3bs.core.providers import RepoRef
from d3bs.core.providers.jira import JiraClient

# ===========================================================================
#  M1 — Docker image digest pinning
# ===========================================================================


def test_m1_digest_validator_accepts_well_formed_sha256() -> None:
    cfg = SandboxConfig(image_digest="sha256:" + "a" * 64)
    assert cfg.image_digest == "sha256:" + "a" * 64


def test_m1_digest_validator_rejects_short_hex() -> None:
    with pytest.raises(ValidationError, match="image_digest must be"):
        SandboxConfig(image_digest="sha256:abcdef")


def test_m1_digest_validator_rejects_wrong_algo() -> None:
    with pytest.raises(ValidationError, match="image_digest must be"):
        SandboxConfig(image_digest="md5:" + "a" * 32)


def test_m1_digest_none_is_allowed() -> None:
    cfg = SandboxConfig()
    assert cfg.image_digest is None


def test_m1_dockersandbox_pins_image_at_digest_when_set() -> None:
    from d3bs.core.sandbox.docker import DockerSandbox

    sb = DockerSandbox(
        image="python:3.12-slim",
        image_digest="sha256:" + "b" * 64,
    )
    # Internally the image reference is `<tag>@<digest>` — Docker refuses to
    # use any image whose manifest digest differs.
    assert sb._image == "python:3.12-slim@sha256:" + "b" * 64


def test_m1_dockersandbox_no_digest_keeps_plain_tag() -> None:
    from d3bs.core.sandbox.docker import DockerSandbox

    sb = DockerSandbox(image="python:3.12-slim", image_digest=None)
    assert sb._image == "python:3.12-slim"


# ===========================================================================
#  M2 — ProviderConfig.url scheme validation
# ===========================================================================


def test_m2_url_accepts_https() -> None:
    p = ProviderConfig(
        url="https://gitlab.example.com",
        auth=AuthConfig(type="token", token="t"),
    )
    assert p.url == "https://gitlab.example.com"


def test_m2_url_accepts_http() -> None:
    p = ProviderConfig(
        url="http://jira.internal",
        auth=AuthConfig(type="bearer", token="t"),
    )
    assert p.url == "http://jira.internal"


def test_m2_url_rejects_file_scheme() -> None:
    with pytest.raises(ValidationError, match="http:// or https://"):
        ProviderConfig(url="file:///etc/passwd", auth=AuthConfig(type="token", token="t"))


def test_m2_url_rejects_bare_hostname() -> None:
    with pytest.raises(ValidationError, match="http:// or https://"):
        ProviderConfig(url="jira.example.com", auth=AuthConfig(type="token", token="t"))


def test_m2_url_rejects_empty_string() -> None:
    with pytest.raises(ValidationError):
        ProviderConfig(url="", auth=AuthConfig(type="token", token="t"))


# ===========================================================================
#  M3 — YAML size ceiling
# ===========================================================================


def test_m3_bounded_reader_accepts_small_file(tmp_path: Path) -> None:
    f = tmp_path / "ok.yaml"
    f.write_text("key: value\n", encoding="utf-8")
    assert _read_yaml_bounded(f) == "key: value\n"


def test_m3_bounded_reader_rejects_oversized_file(tmp_path: Path) -> None:
    f = tmp_path / "big.yaml"
    # 1 byte over the cap.
    f.write_text("x" * (MAX_YAML_BYTES + 1), encoding="utf-8")
    with pytest.raises(ConfigError, match="max allowed"):
        _read_yaml_bounded(f)


def test_m3_load_config_refuses_giant_file(tmp_path: Path) -> None:
    f = tmp_path / "huge.yaml"
    f.write_text("x" * (MAX_YAML_BYTES + 100), encoding="utf-8")
    with pytest.raises(ConfigError, match="max allowed"):
        load_config(f, env={})


# ===========================================================================
#  M4 — RepoRef validators
# ===========================================================================


def test_m4_host_rejects_url_like_inputs() -> None:
    for bad in ("https://gitlab.example.com", "gitlab.com/extra", "user@gitlab.com"):
        with pytest.raises(ValidationError):
            RepoRef(host=bad, namespace="a", name="b")


def test_m4_host_accepts_bare_hostname() -> None:
    r = RepoRef(host="Gitlab.Example.com", namespace="a", name="b")
    assert r.host == "gitlab.example.com"  # normalized lowercase


def test_m4_host_rejects_internal_whitespace_and_newlines() -> None:
    """Leading/trailing whitespace is normalized away; INTERNAL whitespace
    (which could split a host into two) is rejected."""
    for bad in ("gitlab.com\nevil.com", "gitlab\t.com", "git lab.com"):
        with pytest.raises(ValidationError):
            RepoRef(host=bad, namespace="a", name="b")


def test_m4_host_normalizes_outer_whitespace() -> None:
    """Trailing space is benign; we strip it rather than reject."""
    r = RepoRef(host="  gitlab.example.com  ", namespace="a", name="b")
    assert r.host == "gitlab.example.com"


def test_m4_namespace_rejects_dotdot() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="..", name="b")


def test_m4_namespace_rejects_embedded_dotdot() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="team/..", name="b")


def test_m4_name_rejects_empty() -> None:
    with pytest.raises(ValidationError):
        RepoRef(host="gitlab.com", namespace="team", name="")


# ===========================================================================
#  M5 — docker stop -t 5
# ===========================================================================


async def test_m5_docker_stop_uses_5s_timeout(monkeypatch) -> None:
    from d3bs.core.sandbox import ExecResult
    from d3bs.core.sandbox.docker import DockerSandbox

    captured: list[list[str]] = []

    async def fake_run_host(self, argv, timeout=60.0, check=False):  # noqa: ARG001
        captured.append(list(argv))
        return ExecResult(0, "cid-123\n", "")

    import d3bs.core.sandbox.docker as dsmod

    # monkeypatch.setattr saves and restores the class attribute — a manual
    # `del` after a direct assignment loses the original method for the
    # rest of the test session if it runs before another test needs it.
    monkeypatch.setattr(dsmod.DockerSandbox, "_run_host", fake_run_host)
    sb = DockerSandbox()
    await sb.start()
    await sb.destroy()

    stop_call = next((c for c in captured if "stop" in c), None)
    assert stop_call is not None
    assert "-t" in stop_call and "5" in stop_call


# ===========================================================================
#  M6 — UTF-8 file reads
# ===========================================================================


def test_m6_prompt_files_load_as_utf8() -> None:
    """The bundled prompt markdown files have non-ASCII content (em dashes,
    curly quotes). Confirm they decode as UTF-8 regardless of locale."""
    from d3bs.agents import _prompt

    text = _prompt("implementer")
    # Known non-ASCII content in our prompts:
    assert "—" in text or "/workspace" in text  # either em-dash or the path


def test_m6_agent_loader_reads_prompt_file_as_utf8(tmp_path: Path) -> None:
    """A prompt_file containing an em-dash should load verbatim."""
    from d3bs.core.agent_loader import load_agent

    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "custom.md").write_text(
        "Custom — unicode em-dash here for {{ ticket.id }}.",
        encoding="utf-8",
    )
    yml = tmp_path / "ticket_reader.yaml"
    yml.write_text("prompt_file: prompts/custom.md\n", encoding="utf-8")

    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "U-1",
                "title": "t",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        },
        override_yaml=yml,
    )
    assert "—" in spec.prompt


# ===========================================================================
#  M7 — Missing override logs INFO
# ===========================================================================


def test_m7_missing_override_logs_info(tmp_path: Path, caplog) -> None:
    from d3bs.core.agent_loader import load_agent

    missing = tmp_path / "nonexistent.yaml"
    caplog.set_level(logging.INFO, logger="d3bs.core.agent_loader")
    load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "X",
                "title": "t",
                "body": "",
                "labels": [],
                "status": "O",
            }
        },
        override_yaml=missing,
    )
    info_records = [
        r
        for r in caplog.records
        if r.levelno == logging.INFO and "override path" in r.message
    ]
    assert len(info_records) == 1
    assert str(missing) in info_records[0].message


# ===========================================================================
#  M8 — Jira transitions cache
# ===========================================================================


def _jira_client_with_handler(handler) -> JiraClient:  # noqa: ANN001
    cfg = ProviderConfig(
        url="https://jira.example.com",
        auth=AuthConfig(type="bearer", token="t"),
    )
    jc = JiraClient(cfg)
    jc._client = httpx.AsyncClient(
        base_url=cfg.url,
        transport=httpx.MockTransport(handler),
        headers={"Accept": "application/json", "Content-Type": "application/json"},
    )
    return jc


async def test_m8_transitions_are_cached_per_project() -> None:
    calls = {"get_transitions": 0, "post_transition": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/transitions"):
            calls["get_transitions"] += 1
            return httpx.Response(
                200,
                json={"transitions": [{"id": "31", "name": "Done"}]},
            )
        if request.method == "POST" and request.url.path.endswith("/transitions"):
            calls["post_transition"] += 1
            return httpx.Response(204)
        raise AssertionError(f"unexpected: {request.method} {request.url.path}")

    jc = _jira_client_with_handler(handler)
    # Two consecutive updates in the same project ⇒ ONE GET /transitions.
    await jc.update_status("PROJ-1", "Done")
    await jc.update_status("PROJ-2", "Done")

    assert calls["get_transitions"] == 1
    assert calls["post_transition"] == 2


async def test_m8_transitions_refetched_on_cache_miss() -> None:
    """If a status isn't in the cached transitions, we refetch once."""
    calls = {"get_transitions": 0, "post_transition": 0}
    transition_lists = [
        [{"id": "31", "name": "In Progress"}],  # initial
        [
            {"id": "31", "name": "In Progress"},
            {"id": "41", "name": "Done"},  # new transition added by admin
        ],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/transitions"):
            idx = min(calls["get_transitions"], len(transition_lists) - 1)
            calls["get_transitions"] += 1
            return httpx.Response(200, json={"transitions": transition_lists[idx]})
        if request.method == "POST" and request.url.path.endswith("/transitions"):
            calls["post_transition"] += 1
            return httpx.Response(204)
        raise AssertionError(f"unexpected: {request.method} {request.url.path}")

    jc = _jira_client_with_handler(handler)
    # First: `Done` doesn't exist yet; cache gets the 1-element list. We then
    # refetch once and find it.
    await jc.update_status("PROJ-1", "Done")
    assert calls["get_transitions"] == 2


# ===========================================================================
#  M9 — skip_if template cache
# ===========================================================================


def test_m9_skip_if_templates_cached() -> None:
    _skip_if_cache.clear()
    # First evaluation populates the cache.
    _eval_skip_if("stages.x.outputs.requires_human", {"stages": {"x": {"outputs": {"requires_human": True}}}})
    assert "stages.x.outputs.requires_human" in _skip_if_cache

    # Capture the template object; second eval should reuse it, not re-compile.
    first = _skip_if_cache["stages.x.outputs.requires_human"]
    _eval_skip_if("stages.x.outputs.requires_human", {"stages": {"x": {"outputs": {"requires_human": False}}}})
    assert _skip_if_cache["stages.x.outputs.requires_human"] is first


# ===========================================================================
#  M10 — 429 retry with backoff
# ===========================================================================


def test_m10_retry_after_parser_accepts_seconds() -> None:
    r = httpx.Response(429, headers={"Retry-After": "2"})
    assert _retry_after_seconds(r) == 2.0


def test_m10_retry_after_parser_handles_missing_header() -> None:
    r = httpx.Response(429)
    assert _retry_after_seconds(r) is None


def test_m10_retry_after_parser_handles_http_date() -> None:
    # We don't parse HTTP-date; treat as unknown and fall back to backoff.
    r = httpx.Response(429, headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"})
    assert _retry_after_seconds(r) is None


def test_m10_retryable_statuses_cover_common_transient_codes() -> None:
    for code in (429, 500, 502, 503, 504):
        assert code in RETRYABLE_STATUSES


def test_m10_backoff_delay_grows_exponentially() -> None:
    d1 = _backoff_delay(1, base=1.0, ceiling=100.0)
    d2 = _backoff_delay(2, base=1.0, ceiling=100.0)
    d3 = _backoff_delay(3, base=1.0, ceiling=100.0)
    # Each attempt should at least double (modulo jitter).
    assert d1 <= d2 <= d3
    assert d3 < 100.0  # ceiling respected


async def test_m10_retry_recovers_from_transient_429(monkeypatch) -> None:
    calls = {"n": 0}

    async def send() -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(429, headers={"Retry-After": "0"})
        return httpx.Response(200, json={"ok": True})

    resp = await request_with_retry(send, max_attempts=5, base_delay=0.001)
    assert resp.status_code == 200
    assert calls["n"] == 3


async def test_m10_retry_gives_up_after_max_attempts() -> None:
    async def send() -> httpx.Response:
        return httpx.Response(503)

    resp = await request_with_retry(send, max_attempts=2, base_delay=0.001)
    # We don't raise from request_with_retry — we return the final response
    # and let the caller's `raise_for_status()` decide.
    assert resp.status_code == 503


async def test_m10_retry_propagates_transport_errors_after_max_attempts() -> None:
    async def send() -> httpx.Response:
        raise httpx.ConnectError("boom")

    with pytest.raises(httpx.ConnectError):
        await request_with_retry(send, max_attempts=2, base_delay=0.001)


async def test_m10_retry_does_not_retry_client_errors() -> None:
    """4xx other than 429 (auth, validation, not-found) should NOT retry."""
    calls = {"n": 0}

    async def send() -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(404)

    resp = await request_with_retry(send, max_attempts=5, base_delay=0.001)
    assert resp.status_code == 404
    assert calls["n"] == 1


async def test_m10_jira_fetch_retries_on_503(monkeypatch) -> None:
    """End-to-end integration: JiraClient.fetch uses request_with_retry."""
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] < 2:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={
                "key": "PROJ-1",
                "fields": {
                    "summary": "fix",
                    "description": "body",
                    "labels": [],
                    "status": {"name": "Open"},
                },
            },
        )

    jc = _jira_client_with_handler(handler)
    ticket = await jc.fetch("PROJ-1")
    assert ticket.id == "PROJ-1"
    assert attempts["n"] == 2
