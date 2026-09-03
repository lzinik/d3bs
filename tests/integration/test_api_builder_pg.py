"""Serve-mode /api/builder: per-tenant grounding isolation, credential
resolution + audit, and the generated-doc lifecycle over Postgres."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from ..unit.test_api_events import _read_frames
from ..unit.test_builder import ScriptedBuilderRunner, _ir_dump
from ..unit.test_builder_chat import DOC as CHAT_DOC
from .conftest import _auth, _client

pytestmark = pytest.mark.requires_postgres


class CapturingChatFactory:
    """builder_runner_factory seam: captures prompts per call and runs a
    fixed scripted tool sequence against the injected session tools."""

    def __init__(self, script: list[tuple[str, dict[str, Any]]] | None = None) -> None:
        self.script = script or []
        self.prompts: list[str] = []

    def __call__(self, tools: list[Any]) -> Any:
        tool_map = {t.name: t for t in tools}
        outer = self

        async def runner(stage: Any, spec: Any, inputs: Any, sandbox: Any) -> Any:
            from d3bs.core.pipeline import StageResult

            outer.prompts.append(spec.prompt)
            for name, args in outer.script:
                await tool_map[name].execute(args)
            return StageResult(
                status="ok",
                outputs={"assistant_text": "Done."},
                token_usage={"input_tokens": 5, "output_tokens": 2},
            )

        return runner


PUT_AGENT = {
    "description": "acme's private helper",
    "prompt_template": "Do the acme thing with {{ payload }}.",
    "model": None,
    "tools": [],
    "max_iterations": 3,
    "timeout_seconds": 60,
}


async def test_copilot_grounding_is_tenant_scoped(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """A tenant's copilot must never see another tenant's stored agents
    in its grounding catalogs."""
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    factory = CapturingChatFactory()
    serve_app.state.builder_runner_factory = factory
    try:
        async with _client(serve_app) as client:
            resp = await client.put(
                "/api/agents/acme_only", headers=acme, json=PUT_AGENT
            )
            assert resp.status_code == 200

            body = {"messages": [{"role": "user", "content": "hi"}], "doc": CHAT_DOC}
            assert (
                await client.post("/api/builder/chat", headers=acme, json=body)
            ).status_code == 200
            assert (
                await client.post("/api/builder/chat", headers=globex, json=body)
            ).status_code == 200

        acme_prompt, globex_prompt = factory.prompts
        assert "acme_only" in acme_prompt
        assert "acme_only" not in globex_prompt
        # builtins ground both tenants
        assert "ci_failure_analyst" in globex_prompt
    finally:
        del serve_app.state.builder_runner_factory


async def test_builder_credentials_resolved_per_tenant_and_audited(
    serve_app: Any, two_tenants: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without the seam, /builder/* resolves the TENANT's llm.* through
    the credential store (accessor serve:builder), never a foreign
    tenant's — and the chat turn-normalization contract holds when the
    endpoint is unreachable.

    H4: a bare tenant-supplied ``http://127.0.0.1:9/v1`` is now rejected
    by the outbound URL policy at write time (that is the SSRF this
    fixture would otherwise demonstrate against the API pod's own
    loopback) — allowlist the discard port here the same way an
    operator would for a real self-hosted endpoint, via the
    deployment-level (never tenant-settable) env var.
    """
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "127.0.0.1")
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    async with _client(serve_app) as client:
        # BYO per-tenant LLM pointing at a dead endpoint (port 9 discard)
        for headers, key in ((acme, "fake-acme-0123456789"), (globex, "fake-globex-0123456789")):
            resp = await client.put(
                "/api/connectors/llm",
                headers=headers,
                json={
                    "values": {
                        "provider": "openai-compatible",
                        "base_url": "http://127.0.0.1:9/v1",
                        "api_key": key,
                        "model": "test-model",
                    }
                },
            )
            assert resp.status_code in (200, 204), resp.text

        # chat: 200 with the failure normalized, nothing applied
        body = {"messages": [{"role": "user", "content": "add a timer"}], "doc": CHAT_DOC}
        resp = await client.post("/api/builder/chat", headers=acme, json=body)
        assert resp.status_code == 200
        chat = resp.json()
        assert chat["changed"] is False and chat["mutations"] == []
        assert chat["error"]

        # plan: driver failure surfaces as 502 (BuilderError contract)
        resp = await client.post(
            "/api/builder/plan", headers=acme, json={"description": "watch a PR"}
        )
        assert resp.status_code == 502

    # audit: rows exist for acme's builder access; no cross-tenant pairs
    pool = await serve_app.state.base_store._pool()
    rows = await pool.fetch(
        "SELECT tenant_id, key FROM credential_access_audit"
        " WHERE accessor = 'serve:builder'"
    )
    assert any(r["tenant_id"] == "acme" and r["key"].startswith("llm.") for r in rows)
    # every audited llm resolve belongs to the calling tenant only —
    # there is no row shape that could pair acme's call with globex's
    # keys, so assert the audit never recorded a tenant it shouldn't.
    assert {r["tenant_id"] for r in rows} <= {"acme", "globex"}
    cross = await pool.fetch(
        "SELECT 1 FROM credential_access_audit a"
        " WHERE a.accessor = 'serve:builder' AND a.tenant_id NOT IN ('acme', 'globex')"
    )
    assert cross == []


async def test_generated_doc_lifecycle_is_tenant_scoped(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """Scripted generate under each tenant → stored under that tenant
    only; the same generated name coexists across tenants."""
    acme, globex = _auth(two_tenants["acme"]), _auth(two_tenants["globex"])
    ir = _ir_dump()
    # serve mode has the full builtin action registry; keep the IR's
    # repo.* actions (they are registered there).
    serve_app.state.builder_stage_runner = ScriptedBuilderRunner([ir, ir])
    try:
        async with _client(serve_app) as client:
            gen = (
                await client.post(
                    "/api/builder/generate", headers=acme, json={"description": "watch"}
                )
            ).json()
            assert gen["ok"] is True, gen["errors"]
            name = gen["name_suggestion"]
            resp = await client.put(
                f"/api/workflows/{name}", headers=acme, json={"yaml": gen["yaml"]}
            )
            assert resp.status_code == 200, resp.text

            # invisible across the fence
            assert (
                await client.get(f"/api/workflows/{name}", headers=globex)
            ).status_code == 404

            # globex can hold the same generated name independently
            gen2 = (
                await client.post(
                    "/api/builder/generate", headers=globex, json={"description": "watch"}
                )
            ).json()
            assert gen2["ok"] is True
            resp = await client.put(
                f"/api/workflows/{name}", headers=globex, json={"yaml": gen2["yaml"]}
            )
            assert resp.status_code == 200
            a = (await client.get(f"/api/workflows/{name}", headers=acme)).json()
            g = (await client.get(f"/api/workflows/{name}", headers=globex)).json()
            assert a["source"] == "stored" and g["source"] == "stored"
    finally:
        del serve_app.state.builder_stage_runner


async def test_chat_stream_endpoint_over_serve(
    serve_app: Any, two_tenants: dict[str, str]
) -> None:
    """The streaming chat endpoint works under serve-mode tenancy: the
    scripted factory's tool calls hit real GraphSession verbs, so
    mutation frames flow before the result frame."""
    acme = _auth(two_tenants["acme"])
    factory = CapturingChatFactory(
        script=[("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})]
    )
    serve_app.state.builder_runner_factory = factory
    try:
        async with _client(serve_app) as client:
            body = {"messages": [{"role": "user", "content": "add a timer"}], "doc": CHAT_DOC}
            async with client.stream(
                "POST", "/api/builder/chat/stream", headers=acme, json=body
            ) as resp:
                assert resp.status_code == 200
                frames = await _read_frames(resp.aiter_lines(), until="result")
    finally:
        del serve_app.state.builder_runner_factory
    kinds = [k for k, _ in frames if k != "heartbeat"]
    assert kinds == ["mutation", "result"]
    result = frames[-1][1]
    assert result["changed"] is True
    assert result["mutations"] == [{"tool": "add_node", "summary": "added timer node wait"}]


class HangingChatFactory:
    """Like ``CapturingChatFactory`` (a real tool call, so a mutation
    frame flows) but never returns after it — the stand-in for a client
    disconnecting mid-turn. Also mirrors the real driver's
    ``usage_sink`` contract (mirrors partial totals into
    ``inputs["__usage_sink__"]``) so the M5 partial-billing wiring in
    ``api/builder.py`` can be exercised end to end without depending on
    ``OpenAICompatDriver``/``MockTransport`` internals — those are
    covered by ``tests/unit/test_openai_compat_driver.py``. ``ready``
    is set right before the hang so the test can synchronize instead of
    sleeping."""

    def __init__(
        self, script: list[tuple[str, dict[str, Any]]], ready: asyncio.Event
    ) -> None:
        self.script = script
        self.ready = ready

    def __call__(self, tools: list[Any]) -> Any:
        tool_map = {t.name: t for t in tools}
        script = self.script
        ready = self.ready

        async def runner(stage: Any, spec: Any, inputs: Any, sandbox: Any) -> Any:
            for name, args in script:
                await tool_map[name].execute(args)
            sink = inputs.get("__usage_sink__") if isinstance(inputs, dict) else None
            if isinstance(sink, dict):
                sink["input_tokens"] = 7
                sink["output_tokens"] = 3
                sink["requests_made"] = 1
            ready.set()
            await asyncio.Event().wait()  # never completes

        return runner


def _fake_request(app: Any, tenant_id: str) -> Any:
    """A minimal Starlette ``Request`` good enough for the builder
    endpoints: they only ever read ``request.app`` and
    ``request.state.principal.tenant_id`` off it directly (auth itself
    is a FastAPI ``Depends`` this helper bypasses by calling the route
    function directly, same as the seam tests above bypass the driver).
    """
    from types import SimpleNamespace

    from starlette.requests import Request

    request = Request({"type": "http", "app": app, "headers": []})
    request.state.principal = SimpleNamespace(tenant_id=tenant_id)
    return request


async def test_stream_disconnect_bills_partial_usage(
    serve_app: Any, two_tenants: dict[str, str]  # noqa: ARG001 — tenant seeded
) -> None:
    """M5: a client that disconnects mid-turn — after at least one
    useful mutation frame — still gets billed. Previously the streaming
    endpoint's cancellation path recorded nothing; now a usage_events
    row lands with ``partial=true`` and whatever the driver's
    usage_sink had accumulated up to the disconnect.

    Drives ``builder_chat_stream`` and its SSE generator directly
    (rather than over a real HTTP connection) and closes the generator
    explicitly — exactly what Starlette's disconnect-detection does on
    a real dropped connection, but deterministic instead of depending
    on the ASGI test transport's disconnect propagation (unreliable
    in-process — the goal here is exercising *this* code's `except
    asyncio.CancelledError` handling, not the transport)."""
    from d3bs.api.builder import ChatMessage, ChatRequest, builder_chat_stream

    ready = asyncio.Event()
    factory = HangingChatFactory(
        script=[("add_node", {"id": "wait", "kind": "timer", "duration": "5m"})],
        ready=ready,
    )
    serve_app.state.builder_runner_factory = factory
    try:
        request = _fake_request(serve_app, "acme")
        body = ChatRequest(
            messages=[ChatMessage(role="user", content="add a timer")], doc=CHAT_DOC
        )
        response = await builder_chat_stream(request, body)
        body_iter = response.body_iterator
        first = await asyncio.wait_for(body_iter.__anext__(), 5)
        assert "event: mutation" in first
        await asyncio.wait_for(ready.wait(), 5)  # usage_sink is populated now
        await body_iter.aclose()  # == a real client's connection dropping
    finally:
        del serve_app.state.builder_runner_factory

    pool = await serve_app.state.base_store._pool()

    async def _wait_for_row() -> Any:
        while True:
            row = await pool.fetchrow(
                "SELECT * FROM usage_events WHERE source = 'builder'"
                " AND purpose = 'chat' ORDER BY created_at DESC LIMIT 1"
            )
            if row is not None:
                return row
            await asyncio.sleep(0.05)

    row = await asyncio.wait_for(_wait_for_row(), 5)
    assert row["partial"] is True
    assert row["input_tokens"] == 7
    assert row["output_tokens"] == 3


async def test_non_streaming_chat_cancelled_bills_partial_usage(
    serve_app: Any, two_tenants: dict[str, str]  # noqa: ARG001 — tenant seeded
) -> None:
    """M5: 'same for the non-streaming path on timeout/cancel' — a
    request task cancelled (server timeout, client gone) mid-turn on
    the plain /builder/chat endpoint bills partial usage too, not just
    the SSE one."""
    from d3bs.api.builder import ChatMessage, ChatRequest, builder_chat

    ready = asyncio.Event()
    factory = HangingChatFactory(script=[], ready=ready)
    serve_app.state.builder_runner_factory = factory
    try:
        request = _fake_request(serve_app, "acme")
        body = ChatRequest(
            messages=[ChatMessage(role="user", content="hello")], doc=CHAT_DOC
        )
        task = asyncio.create_task(builder_chat(request, body))
        await asyncio.wait_for(ready.wait(), 5)  # usage_sink is populated now
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        del serve_app.state.builder_runner_factory

    pool = await serve_app.state.base_store._pool()

    async def _wait_for_row() -> Any:
        while True:
            row = await pool.fetchrow(
                "SELECT * FROM usage_events WHERE source = 'builder'"
                " AND purpose = 'chat' ORDER BY created_at DESC LIMIT 1"
            )
            if row is not None:
                return row
            await asyncio.sleep(0.05)

    row = await asyncio.wait_for(_wait_for_row(), 5)
    assert row["partial"] is True
    assert row["input_tokens"] == 7
    assert row["output_tokens"] == 3
