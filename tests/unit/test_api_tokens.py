"""PR 5.6: named, revocable bearer tokens for `d3bs web`.

Covers `api/tokens.py`'s `TokenStore` directly, the `/api/tokens`
router (incl. serve-mode 404 and the redactor seam), `api/auth.py`'s
named-token verification path, and the `api.request` attribution
middleware. CLI coverage lives in `test_cli_daemon_web.py`'s sibling
(added alongside this file) — see `test_cli_token.py`.
"""

from __future__ import annotations

import logging
import stat
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from d3bs.api import create_app
from d3bs.api.tokens import (
    DuplicateLabelError,
    InvalidLabelError,
    TokenStore,
    default_tokens_db_path,
    parse_token,
)
from d3bs.core.config import DevflowConfig
from d3bs.core.workflow.actions import ActionRegistry
from d3bs.workflow_runtime import build_runtime

from .test_api_auth import TOKEN, _state_dir, make_client, make_runtime_builder  # noqa: F401
from .test_workflow_engine import ScriptedRunner, _register_recorder

AUTH = {"Authorization": f"Bearer {TOKEN}"}


def _registry() -> ActionRegistry:
    registry = ActionRegistry()
    _register_recorder(registry, "x.a")
    return registry


# ---------------------------------------------------------------------------
# TokenStore — acceptance 1
# ---------------------------------------------------------------------------


def test_create_list_verify_revoke(tmp_path: Path) -> None:
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        row, plaintext = store.create("ci")
        assert row.label == "ci"
        assert row.revoked_at is None
        assert plaintext.startswith("d3bsw_")
        assert parse_token(plaintext) == (row.id, plaintext.split("_", 2)[2])

        listed = store.list()
        assert [r.id for r in listed] == [row.id]

        verified = store.verify(plaintext)
        assert verified is not None
        assert verified.id == row.id
        assert verified.label == "ci"

        assert store.verify("d3bsw_deadbeef_not-a-real-secret-value-at-all") is None
        assert store.verify("garbage") is None
        assert store.verify(TOKEN) is None  # bootstrap-shaped token isn't ours

        assert store.count_active() == 1
        assert store.revoke(row.id) is True
        assert store.count_active() == 0
        assert store.revoke(row.id) is False  # already revoked
        assert store.verify(plaintext) is None  # revoked fails closed
    finally:
        store.close()


def test_revoke_by_label(tmp_path: Path) -> None:
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        row, _ = store.create("laptop")
        assert store.revoke("laptop") is True
        assert store.get(row.id) is not None
        assert store.get(row.id).revoked_at is not None  # type: ignore[union-attr]
    finally:
        store.close()


def test_plaintext_never_stored_and_file_mode_0600(tmp_path: Path) -> None:
    path = tmp_path / "tok.sqlite3"
    store = TokenStore(path)
    try:
        _, plaintext = store.create("ci")
        # parse_token splits on the FIRST underscore after the hex id;
        # rsplit on the last one broke whenever the url-safe secret
        # itself contained "_" (flaked on CI: a 1-byte "secret" is
        # trivially present in any SQLite file).
        parsed = parse_token(plaintext)
        assert parsed is not None
        secret = parsed[1]
    finally:
        store.close()
    mode = stat.S_IMODE(path.stat().st_mode)
    assert mode == 0o600
    raw = path.read_bytes()
    assert plaintext.encode() not in raw
    assert secret.encode() not in raw


def test_duplicate_active_label_rejected(tmp_path: Path) -> None:
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        store.create("ci")
        with pytest.raises(DuplicateLabelError):
            store.create("ci")
    finally:
        store.close()


def test_label_reusable_after_revoke(tmp_path: Path) -> None:
    """'unique among non-revoked' (brief DESIGN #1): revoking a label
    frees it up for reuse — the common key-rotation case — even though
    the revoked row is kept for `list()`/audit history."""
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        first, _ = store.create("ci")
        store.revoke("ci")
        second, plaintext2 = store.create("ci")
        assert second.id != first.id
        assert len(store.list()) == 2  # both rows kept
        assert store.verify(plaintext2) is not None
    finally:
        store.close()


def test_invalid_label_rejected(tmp_path: Path) -> None:
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        with pytest.raises(InvalidLabelError):
            store.create("")
        with pytest.raises(InvalidLabelError):
            store.create("has/a/slash")
        with pytest.raises(InvalidLabelError):
            store.create("x" * 65)
    finally:
        store.close()


def test_last_used_throttled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = TokenStore(tmp_path / "tok.sqlite3")
    try:
        row, plaintext = store.create("ci")
        assert store.get(row.id).last_used_at is None  # type: ignore[union-attr]

        clock = [1000.0]
        monkeypatch.setattr(time, "monotonic", lambda: clock[0])

        store.verify(plaintext)
        first_stamp = store.get(row.id).last_used_at  # type: ignore[union-attr]
        assert first_stamp is not None

        clock[0] += 1.0  # well under the 60s throttle
        store.verify(plaintext)
        assert store.get(row.id).last_used_at == first_stamp  # type: ignore[union-attr]

        clock[0] += 61.0  # past the throttle window
        store.verify(plaintext)
        assert store.get(row.id).last_used_at != first_stamp  # type: ignore[union-attr]
    finally:
        store.close()


def test_default_tokens_db_path_next_to_workflow_db(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("D3BS_STATE_DIR", str(tmp_path / "state"))
    path = default_tokens_db_path()
    assert path.name == "web_tokens.sqlite3"
    assert path.parent == tmp_path / "state" / "d3bs"


# ---------------------------------------------------------------------------
# Auth integration — acceptance 2
# ---------------------------------------------------------------------------


async def test_named_token_accepted_with_key_id_eq_label(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        created = await client.post(
            "/api/tokens", headers=AUTH, json={"label": "ci-runner"}
        )
        assert created.status_code == 201
        named_token = created.json()["token"]

        resp = await client.get(
            "/api/me", headers={"Authorization": f"Bearer {named_token}"}
        )
        assert resp.status_code == 200
        assert resp.json() == {
            "ok": True,
            "tenant": {"id": "default", "name": "default"},
        }


async def test_revoked_named_token_401(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        created = await client.post("/api/tokens", headers=AUTH, json={"label": "x"})
        token_id = created.json()["id"]
        named_token = created.json()["token"]

        await client.delete(f"/api/tokens/{token_id}", headers=AUTH)

        resp = await client.get(
            "/api/me", headers={"Authorization": f"Bearer {named_token}"}
        )
        assert resp.status_code == 401


async def test_garbage_bearer_401(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.get(
            "/api/me", headers={"Authorization": "Bearer d3bsw_totally_bogus"}
        )
        assert resp.status_code == 401


async def test_bootstrap_file_token_still_works_alongside_named(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        await client.post("/api/tokens", headers=AUTH, json={"label": "x"})
        resp = await client.get("/api/me", headers=AUTH)
        assert resp.status_code == 200
        assert resp.json()["tenant"]["id"] == "default"


# ---------------------------------------------------------------------------
# API endpoint matrix — acceptance 3
# ---------------------------------------------------------------------------


async def test_tokens_router_404_in_serve_mode() -> None:
    app = create_app(mode="serve", db_url="postgresql://unused/db")
    async with make_client(app) as client:
        assert (await client.get("/api/tokens")).status_code == 404
        assert (
            await client.post("/api/tokens", json={"label": "x"})
        ).status_code == 404
        assert (await client.delete("/api/tokens/whatever")).status_code == 404


async def test_create_requires_auth(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        resp = await client.post("/api/tokens", json={"label": "x"})
        assert resp.status_code == 401


async def test_create_list_delete_matrix(tmp_path: Path) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        empty = await client.get("/api/tokens", headers=AUTH)
        assert empty.status_code == 200
        assert empty.json() == {"tokens": []}

        created = await client.post("/api/tokens", headers=AUTH, json={"label": "ci"})
        assert created.status_code == 201
        body = created.json()
        assert set(body) == {"id", "label", "token"}
        assert body["label"] == "ci"
        assert body["token"].startswith("d3bsw_")

        listed = (await client.get("/api/tokens", headers=AUTH)).json()["tokens"]
        assert len(listed) == 1
        assert listed[0]["id"] == body["id"]
        assert listed[0]["label"] == "ci"
        assert "token" not in listed[0] and "token_hash" not in listed[0]
        assert listed[0]["revoked_at"] is None

        dup = await client.post("/api/tokens", headers=AUTH, json={"label": "ci"})
        assert dup.status_code == 409

        bad = await client.post("/api/tokens", headers=AUTH, json={"label": ""})
        assert bad.status_code == 422

        deleted = await client.delete(f"/api/tokens/{body['id']}", headers=AUTH)
        assert deleted.status_code == 204

        missing = await client.delete(f"/api/tokens/{body['id']}", headers=AUTH)
        assert missing.status_code == 404

        after = (await client.get("/api/tokens", headers=AUTH)).json()["tokens"]
        assert after[0]["revoked_at"] is not None


async def test_freshly_created_token_scrubbed_from_response_body(
    tmp_path: Path,
) -> None:
    """M8 seam (mirrors test_api_runs.py's
    test_web_mode_redactor_includes_llm_key_and_web_token): a token
    minted mid-process must be redacted on the READ path the instant it
    exists, not only ones known at process startup."""

    def _build() -> Any:
        return build_runtime(
            DevflowConfig(),
            db_path=tmp_path / "wf.db",
            providers={},
            stage_runner=ScriptedRunner(),
            sandbox_factory=lambda: MagicMock(),
            registry=_registry(),
        )

    app = create_app(runtime_builder=_build, token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        created = await client.post("/api/tokens", headers=AUTH, json={"label": "ci"})
        named_token = created.json()["token"]

        store = app.state.runtime.store
        run_id = "run-token-redact"
        await store.create_run(run_id=run_id, workflow_name="wf", doc_json="{}", trigger={})
        seq = await store.begin_execution(
            run_id=run_id, node_id="a", node_kind="action", epoch=0
        )
        await store.complete_execution(
            run_id, seq, status="failed",
            error=f"leaked named token: {named_token}",
            epoch=0,
        )

        resp = await client.get(f"/api/runs/{run_id}/executions", headers=AUTH)
        body = resp.text
        assert named_token not in body
        assert "leaked named token" in body


# ---------------------------------------------------------------------------
# `api.request` attribution middleware — acceptance 4
# ---------------------------------------------------------------------------


async def test_middleware_logs_api_request_for_mutating_calls_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    app = create_app(runtime_builder=make_runtime_builder(tmp_path), token=TOKEN)
    async with app.router.lifespan_context(app), make_client(app) as client:
        with caplog.at_level(logging.INFO, logger="d3bs.api.app"):
            get_resp = await client.get("/api/health")
            assert get_resp.status_code == 200
            post_resp = await client.post(
                "/api/tokens", headers=AUTH, json={"label": "ci"}
            )
            assert post_resp.status_code == 201

        api_request_records = [
            r for r in caplog.records if getattr(r, "event", None) == "api.request"
        ]
        # Exactly one: the POST. The GET (not a mutating verb) logs nothing.
        assert len(api_request_records) == 1
        record = api_request_records[0]
        assert record.method == "POST"
        assert record.path == "/api/tokens"
        assert record.status == 201
        assert record.key_id == "local"  # the bootstrap file token's key_id
        assert isinstance(record.duration_ms, float)
        assert record.duration_ms >= 0

        formatted = f"{record.event} method={record.method} path={record.path} status={record.status} key_id={record.key_id} duration_ms={record.duration_ms}"
        assert formatted.startswith("api.request method=POST path=/api/tokens status=201 key_id=local")
