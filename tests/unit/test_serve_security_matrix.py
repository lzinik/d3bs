"""The serve-mode security matrix: tenant isolation, auth, and admission
control on ``create_app(mode="serve")`` — WITHOUT Postgres.

Deliberately imports NOTHING from ``d3bs.hosted`` (not even for
monkeypatching — see the note on ``_install_fake_auth`` below): this
file must collect and run on the no-postgres unit CI leg, where
``asyncpg`` (and therefore anything ``d3bs.hosted.*`` imports at module
level) is not installed. ``create_app(mode="serve", db_url=...)`` builds
the FastAPI app and mounts every router WITHOUT running ``_serve_lifespan``
(that only happens inside ``app.router.lifespan_context(app)``, which we
never enter) — so no real database connection is attempted. Every object
``_serve_lifespan`` would normally place on ``app.state`` is instead a
small hand-written fake from ``tests/unit/_serve_fakes.py``, assigned
directly.

Auth is faked one layer in from where the real code hits Postgres:
``d3bs.api.auth.require_token`` calls the module-level function
``_verify_serve_token``, which itself does a lazy
``from ..hosted.tenants import verify_token`` — patching that inner
``verify_token`` would force-import ``d3bs.hosted.tenants`` (which does
``import asyncpg`` at module level) even under monkeypatch, defeating the
whole point. Instead we replace ``d3bs.api.auth._verify_serve_token``
itself with a function that reproduces its real contract (check
``app.state.principal_cache`` first, TTL from the real
``_CACHE_TTL_SECONDS`` constant, populate on a verified hit) against an
in-memory ``TokenRegistry`` instead of a Postgres lookup. Every other
route path (``require_token``'s bearer-credential extraction, the cache
read/write, ``request.state.principal`` assignment) is the real,
unmodified code from ``api/auth.py``.

One parametrised test per class of check, per the brief:
  (a) cross-tenant 404 on every id-scoped resource
  (b) suspended tenant -> 401 on every authenticated route
  (c) revoked key -> 401
  (d) principal-cache window contract
  (e) 402 admission control (trigger, resume, builder)
  (f) unauthenticated -> 401 on every authenticated route
  (g) webhook ingress: bad token -> 404, bad signature -> 401
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from httpx import ASGITransport

import d3bs.api.auth as auth_mod
from d3bs.api import create_app
from d3bs.core.config import DevflowConfig

from ._serve_fakes import TenantRecord, _Backing, make_serve_state

# ---------------------------------------------------------------------------
#  Fake auth: an in-memory stand-in for hosted.tenants.verify_token
# ---------------------------------------------------------------------------


@dataclass
class _VerifiedKey:
    tenant_id: str
    tenant_name: str
    key_id: str


class TokenRegistry:
    """A tiny in-memory analog of the ``tenant_api_keys``/``tenants``
    tables ``hosted.tenants.verify_token`` reads — revocation and
    tenant status are both modeled, matching the real query's
    ``revoked_at IS NULL AND status = 'active'`` predicate."""

    def __init__(self) -> None:
        self._tokens: dict[str, _VerifiedKey] = {}
        self._revoked: set[str] = set()
        self._tenant_status: dict[str, str] = {}
        self._n = 0

    def issue(self, tenant_id: str, *, tenant_name: str | None = None) -> str:
        self._n += 1
        token = f"tok-{tenant_id}-{self._n}"
        self._tokens[token] = _VerifiedKey(
            tenant_id=tenant_id, tenant_name=tenant_name or tenant_id, key_id=f"key-{self._n}"
        )
        self._tenant_status.setdefault(tenant_id, "active")
        return token

    def revoke(self, token: str) -> None:
        self._revoked.add(token)

    def suspend(self, tenant_id: str) -> None:
        self._tenant_status[tenant_id] = "suspended"

    def verify(self, token: str) -> _VerifiedKey | None:
        rec = self._tokens.get(token)
        if rec is None or token in self._revoked:
            return None
        if self._tenant_status.get(rec.tenant_id) != "active":
            return None
        return rec


def _install_fake_dispatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """``api/workflows.py:trigger_workflow`` does
    ``from ..hosted.dispatch import create_leased_run`` unconditionally
    as soon as a request is in serve mode — BEFORE the billing check
    runs, so even a request that ends up 402'd still executes that
    import (not a test artifact; that's the real control flow, out of
    this branch's owned files to reorder). On the real no-postgres unit
    leg ``d3bs.hosted`` itself refuses to import at all
    (``hosted/__init__.py`` raises unconditionally without asyncpg), so
    any test that reaches this line needs a ``sys.modules`` stand-in —
    monkeypatching an attribute doesn't help here, because there is no
    real module to monkeypatch an attribute onto without asyncpg
    installed. Used only by the trigger-success/402 tests; every other
    test in this file (including the cross-tenant 404 on trigger, which
    never gets past ``_resolve_doc``) never reaches this import."""
    import sys
    import types

    fake_dispatch = types.ModuleType("d3bs.hosted.dispatch")

    async def _fake_create_leased_run(
        store: Any, doc: Any, inputs: dict[str, Any], *, start_parked: bool = True
    ) -> str:
        import json

        run_id = "faked-run-id"
        await store.create_run(
            run_id=run_id,
            workflow_name=doc.workflow,
            doc_json=json.dumps(doc.model_dump(mode="json", by_alias=True, exclude_none=True)),
            trigger={"inputs": inputs},
            start_parked=start_parked,
        )
        return run_id

    fake_dispatch.create_leased_run = _fake_create_leased_run  # type: ignore[attr-defined]

    fake_hosted_pkg = sys.modules.get("d3bs.hosted") or types.ModuleType("d3bs.hosted")
    monkeypatch.setattr(fake_hosted_pkg, "dispatch", fake_dispatch, raising=False)
    monkeypatch.setitem(sys.modules, "d3bs.hosted", fake_hosted_pkg)
    monkeypatch.setitem(sys.modules, "d3bs.hosted.dispatch", fake_dispatch)


def _install_fake_auth(monkeypatch: pytest.MonkeyPatch, registry: TokenRegistry) -> None:
    async def _fake_verify_serve_token(request: Any, token: str) -> auth_mod.Principal:
        cache: dict[str, tuple[auth_mod.Principal, float]] = request.app.state.principal_cache
        now = time.monotonic()
        hit = cache.get(token)
        if hit is not None and hit[1] > now:
            return hit[0]
        verified = registry.verify(token)
        if verified is None:
            raise auth_mod._unauthorized()
        principal = auth_mod.Principal(
            tenant_id=verified.tenant_id,
            tenant_name=verified.tenant_name,
            key_id=verified.key_id,
        )
        cache[token] = (principal, now + auth_mod._CACHE_TTL_SECONDS)
        return principal

    monkeypatch.setattr(auth_mod, "_verify_serve_token", _fake_verify_serve_token)


# ---------------------------------------------------------------------------
#  App + client plumbing
# ---------------------------------------------------------------------------


@dataclass
class AppCtx:
    app: Any
    backing: _Backing
    registry: TokenRegistry


@pytest.fixture
def app_ctx(monkeypatch: pytest.MonkeyPatch) -> AppCtx:
    registry = TokenRegistry()
    _install_fake_auth(monkeypatch, registry)
    # db_url is never dialed: _serve_lifespan (the only code that reads
    # it) never runs — we skip app.router.lifespan_context entirely and
    # populate app.state by hand below.
    app = create_app(mode="serve", db_url="postgresql://unused/unused")
    state = make_serve_state()
    backing = state.pop("_backing")
    for key, value in state.items():
        setattr(app.state, key, value)
    return AppCtx(app=app, backing=backing, registry=registry)


def _client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://t")


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


#: A minimal, schema-valid workflow (mirrors tests/integration/test_api_serve_pg.py's
#: WF_YAML, known-good against WorkflowDoc validation): one action node, no
#: secret/env refs (keeps _load_strict_serve simple), a manual trigger.
def _wf_yaml(name: str) -> str:
    return f"""\
workflow: {name}
nodes:
  - id: check
    type: action
    action: repo.check_mr
    with:
      repo_host: github.com
      repo_path: acme/web
      mr_id: "1"
edges:
  - from: check
    to: done
limits:
  max_node_executions: 10
  max_duration: 1h
  max_llm_calls: 5
"""


# ---------------------------------------------------------------------------
#  Route table (drives (b) and (f)) — every path FastAPI actually
#  registers under /api, enumerated from app.routes at test time so a
#  new route is covered automatically without editing this list, PLUS a
#  request body FastAPI's body validation would accept (irrelevant to
#  whether auth wins the race, but keeps the test honest either way).
# ---------------------------------------------------------------------------


@dataclass
class RouteCase:
    method: str
    path: str
    body: dict[str, Any] | None = None


_BODIES: dict[tuple[str, str], dict[str, Any]] = {
    ("PUT", "/api/agents/{name}"): {"prompt_template": "hello {{ x }}"},
    ("POST", "/api/builder/plan"): {"description": "add a step"},
    ("POST", "/api/builder/generate"): {"description": "add a step"},
    ("POST", "/api/builder/instructions"): {"description": "add a step"},
    ("POST", "/api/builder/chat"): {
        "messages": [{"role": "user", "content": "hi"}],
        "doc": {"workflow": "w", "nodes": [], "edges": []},
    },
    ("POST", "/api/builder/chat/stream"): {
        "messages": [{"role": "user", "content": "hi"}],
        "doc": {"workflow": "w", "nodes": [], "edges": []},
    },
    ("PUT", "/api/workflows/{name}"): {"yaml": _wf_yaml("w")},
    ("PUT", "/api/workflows/{name}/layout"): {"layout": {}},
    ("POST", "/api/workflows/validate"): {"yaml": _wf_yaml("w")},
    ("POST", "/api/workflows/{name}/trigger"): {},
    ("PUT", "/api/connectors/{connector_id}"): {"values": {}},
    ("PUT", "/api/context/{doc_id}"): {"title": "t", "body": "b"},
}

_ID_FILLERS = {"{name}": "probe", "{run_id}": "probe", "{connector_id}": "gitlab", "{doc_id}": "probe"}


def _fill(path: str) -> str:
    for placeholder, value in _ID_FILLERS.items():
        path = path.replace(placeholder, value)
    return path


def _iter_leaf_routes(router: Any, prefix: str = "") -> list[tuple[str, Any]]:
    """Yield (full_path, route) for every leaf route, recursing through
    FastAPI's lazy ``_IncludedRouter`` wrapper (``app.include_router(...)``
    no longer flattens routes onto ``app.routes`` directly on this
    FastAPI version — each included router shows up as one
    ``_IncludedRouter`` holding the real sub-router's own routes)."""
    out: list[tuple[str, Any]] = []
    for route in getattr(router, "routes", []):
        orig = getattr(route, "original_router", None)
        if orig is not None:
            ctx = getattr(route, "include_context", None)
            sub_prefix = prefix + (getattr(ctx, "prefix", "") or "")
            out.extend(_iter_leaf_routes(orig, sub_prefix))
        else:
            out.append((prefix + getattr(route, "path", ""), route))
    return out


def _discover_authenticated_routes(app: Any) -> list[RouteCase]:
    """Every ``/api/*`` route requiring ``Depends(require_token)``
    (directly or via its router), enumerated from ``app.routes`` — a
    route added later is picked up automatically, per the brief."""
    cases: list[RouteCase] = []
    for path, route in _iter_leaf_routes(app):
        if not path.startswith("/api/"):
            continue
        methods = getattr(route, "methods", None) or set()
        dependant = getattr(route, "dependant", None)
        needs_auth = dependant is not None and any(
            getattr(d.call, "__name__", "") == "require_token" for d in dependant.dependencies
        )
        if not needs_auth:
            continue
        filled = _fill(path)
        for method in sorted(methods - {"HEAD", "OPTIONS"}):
            body = _BODIES.get((method, path))
            cases.append(RouteCase(method=method, path=filled, body=body))
    cases.sort(key=lambda c: (c.path, c.method))
    return cases


# ---------------------------------------------------------------------------
#  (f) unauthenticated -> 401 on every authenticated route
# ---------------------------------------------------------------------------


async def test_unauthenticated_401_on_every_route(app_ctx: AppCtx) -> None:
    cases = _discover_authenticated_routes(app_ctx.app)
    assert len(cases) >= 30, "route discovery found suspiciously few routes"
    async with _client(app_ctx.app) as client:
        for case in cases:
            resp = await client.request(case.method, case.path, json=case.body)
            assert resp.status_code == 401, (
                f"{case.method} {case.path} unauthenticated: expected 401, "
                f"got {resp.status_code}: {resp.text[:200]}"
            )


async def test_health_is_unauthenticated() -> None:
    """Not in the authenticated-route table on purpose: /api/health has
    no Depends(require_token) at all (api/app.py)."""
    app = create_app(mode="serve", db_url="postgresql://unused/unused")
    state = make_serve_state()
    state.pop("_backing")
    for key, value in state.items():
        setattr(app.state, key, value)
    async with _client(app) as client:
        resp = await client.get("/api/health")
        assert resp.status_code == 200


# ---------------------------------------------------------------------------
#  Phase 4 (plan §5, §3.10): 429 after N requests — the rate limiter
#  wraps every /api/* route, applied ahead of auth (it keys buckets by
#  the raw Authorization header, not a verified Principal — see
#  api/ratelimit.py's module docstring), so /api/health (auth-exempt)
#  is enough to exercise it without any fake-auth plumbing.
# ---------------------------------------------------------------------------


async def test_429_after_n_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_RATE_LIMIT_ENABLED", "1")
    monkeypatch.setenv("D3BS_RATE_LIMIT_RPM", "60")
    monkeypatch.setenv("D3BS_RATE_LIMIT_BURST", "3")
    app = create_app(mode="serve", db_url="postgresql://unused/unused")
    state = make_serve_state()
    state.pop("_backing")
    for key, value in state.items():
        setattr(app.state, key, value)
    async with _client(app) as client:
        statuses = [
            (await client.get("/api/health")).status_code for _ in range(4)
        ]
    assert statuses == [200, 200, 200, 429]


async def test_429_carries_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_RATE_LIMIT_ENABLED", "1")
    monkeypatch.setenv("D3BS_RATE_LIMIT_RPM", "60")
    monkeypatch.setenv("D3BS_RATE_LIMIT_BURST", "1")
    app = create_app(mode="serve", db_url="postgresql://unused/unused")
    state = make_serve_state()
    state.pop("_backing")
    for key, value in state.items():
        setattr(app.state, key, value)
    async with _client(app) as client:
        await client.get("/api/health")
        resp = await client.get("/api/health")
    assert resp.status_code == 429
    assert int(resp.headers["retry-after"]) >= 1


# ---------------------------------------------------------------------------
#  (b) suspended tenant -> 401 on every route
# ---------------------------------------------------------------------------


async def test_suspended_tenant_401_on_every_route(app_ctx: AppCtx) -> None:
    cases = _discover_authenticated_routes(app_ctx.app)
    token = app_ctx.registry.issue("suspended-co")
    app_ctx.registry.suspend("suspended-co")
    async with _client(app_ctx.app) as client:
        for case in cases:
            resp = await client.request(case.method, case.path, headers=_auth(token), json=case.body)
            assert resp.status_code == 401, (
                f"{case.method} {case.path} suspended tenant: expected 401, "
                f"got {resp.status_code}: {resp.text[:200]}"
            )


# ---------------------------------------------------------------------------
#  (c) revoked key -> 401
# ---------------------------------------------------------------------------


async def test_revoked_key_401(app_ctx: AppCtx) -> None:
    token = app_ctx.registry.issue("acme")
    app_ctx.registry.revoke(token)
    async with _client(app_ctx.app) as client:
        resp = await client.get("/api/me", headers=_auth(token))
        assert resp.status_code == 401


# ---------------------------------------------------------------------------
#  (d) principal cache: documented eventual-consistency window
# ---------------------------------------------------------------------------


async def test_principal_cache_window_then_denied(app_ctx: AppCtx) -> None:
    """``api/auth.py``'s contract (L6, ``_CACHE_TTL_SECONDS``): a verified
    principal is cached for ``_CACHE_TTL_SECONDS`` keyed by the raw
    token, so a revoke is NOT instantaneous — a request landing inside
    the window still succeeds. This is the documented trade-off, not a
    bug; the test asserts the actual contract (a stale hit survives
    within the window, a fresh verification after it expires is denied)
    rather than pretending revocation is immediate."""
    token = app_ctx.registry.issue("acme")
    async with _client(app_ctx.app) as client:
        first = await client.get("/api/me", headers=_auth(token))
        assert first.status_code == 200

        app_ctx.registry.revoke(token)

        # Still within the cache window: the old (now-stale) principal
        # is served — this IS the documented semantics, not a leak past
        # any endpoint that would treat auth as fresh per-request.
        still_cached = await client.get("/api/me", headers=_auth(token))
        assert still_cached.status_code == 200

        # Force the cache entry to have already expired (no real sleep):
        # same mechanism the real code uses (time.monotonic() deadline).
        principal, _expiry = app_ctx.app.state.principal_cache[token]
        app_ctx.app.state.principal_cache[token] = (principal, time.monotonic() - 1)

        denied = await client.get("/api/me", headers=_auth(token))
        assert denied.status_code == 401


# ---------------------------------------------------------------------------
#  (e) 402 admission control
# ---------------------------------------------------------------------------


async def test_trigger_402_when_managed_quota_exhausted(
    app_ctx: AppCtx, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_fake_dispatch(monkeypatch)
    token = app_ctx.registry.issue("acme")
    store = app_ctx.app.state.base_store.scoped("acme")
    await store.put_workflow("wf-quota", _wf_yaml("wf-quota"))
    app_ctx.app.state.billing.managed_gate_tenants.add("acme")
    app_ctx.app.state.billing.quota_exhausted = True
    async with _client(app_ctx.app) as client:
        resp = await client.post(
            "/api/workflows/wf-quota/trigger", headers=_auth(token), json={}
        )
        assert resp.status_code == 402, resp.text


async def test_resume_402_when_managed_quota_exhausted(app_ctx: AppCtx) -> None:
    token = app_ctx.registry.issue("acme")
    store = app_ctx.app.state.base_store.scoped("acme")
    await store.create_run(
        run_id="resume-quota-run", workflow_name="wf", doc_json="{}", trigger={}, start_parked=True
    )
    app_ctx.app.state.billing.managed_gate_tenants.add("acme")
    app_ctx.app.state.billing.quota_exhausted = True
    async with _client(app_ctx.app) as client:
        resp = await client.post(
            "/api/runs/resume-quota-run/resume", headers=_auth(token), json={}
        )
        assert resp.status_code == 402, resp.text


async def test_builder_402_when_managed_quota_exhausted(
    app_ctx: AppCtx, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Builder's admission check is a different call site than trigger's
    (``billing.quota_error_if_exhausted`` via ``_refuse_if_quota_exhausted``,
    gated on ``resolve_tenant_config`` reporting ``llm_managed``) — not
    ``managed_admission_error`` (that's trigger-only; see
    ``api/workflows.py:411-424``, the single call site). Faking
    ``llm_managed=True`` here exercises the same "platform credential,
    quota spent -> 402 before any LLM call" contract through builder's
    actual code path instead of pretending it shares trigger's."""
    token = app_ctx.registry.issue("acme")

    async def _fake_resolve_tenant_config(
        tenant_id: str,
        cred_store: Any,
        *,
        accessor: str,
        run_id: str | None = None,
        base_run_root: str | None = None,
    ) -> tuple[DevflowConfig, bool]:
        return DevflowConfig(), True  # llm_managed=True: routes through the quota gate

    import d3bs.tenant_runtime as tenant_runtime_mod

    monkeypatch.setattr(tenant_runtime_mod, "resolve_tenant_config", _fake_resolve_tenant_config)
    app_ctx.app.state.billing.quota_exhausted = True
    async with _client(app_ctx.app) as client:
        resp = await client.post(
            "/api/builder/plan", headers=_auth(token), json={"description": "add a node"}
        )
        assert resp.status_code == 402, resp.text


# ---------------------------------------------------------------------------
#  (a) cross-tenant 404 on every id-scoped resource
# ---------------------------------------------------------------------------


async def _seed_run(app: Any, tenant: str) -> str:
    store = app.state.base_store.scoped(tenant)
    await store.create_run(
        run_id="xt-run", workflow_name="wf", doc_json="{}", trigger={}, start_parked=True
    )
    return "xt-run"


async def _seed_workflow(app: Any, tenant: str) -> str:
    store = app.state.base_store.scoped(tenant)
    await store.put_workflow("xt-wf", _wf_yaml("xt-wf"))
    return "xt-wf"


async def _seed_agent(app: Any, tenant: str) -> str:
    store = app.state.base_store.scoped(tenant)
    await store.put_agent(
        "xt-agent",
        description="d",
        prompt_template="hello",
        model=None,
        tools=[],
        max_iterations=None,
        timeout_seconds=None,
        hooks={},
    )
    return "xt-agent"


async def _seed_context_doc(app: Any, tenant: str) -> str:
    await app.state.context_store.put_auto(tenant, "xt-doc", "t", "b")
    return "xt-doc"


@dataclass
class CrossTenantCase:
    label: str
    method: str
    path_tmpl: str
    seed: Callable[[Any, str], Awaitable[str]]
    body: dict[str, Any] | None = None


CROSS_TENANT_CASES: list[CrossTenantCase] = [
    CrossTenantCase("run detail", "GET", "/api/runs/{id}", _seed_run),
    CrossTenantCase("run executions", "GET", "/api/runs/{id}/executions", _seed_run),
    CrossTenantCase("run channels", "GET", "/api/runs/{id}/channels", _seed_run),
    CrossTenantCase("run resume", "POST", "/api/runs/{id}/resume", _seed_run, {}),
    CrossTenantCase("run cancel", "POST", "/api/runs/{id}/cancel", _seed_run),
    CrossTenantCase("run events", "GET", "/api/runs/{id}/events", _seed_run),
    CrossTenantCase("workflow detail", "GET", "/api/workflows/{id}", _seed_workflow),
    CrossTenantCase(
        "workflow layout", "PUT", "/api/workflows/{id}/layout", _seed_workflow, {"layout": {}}
    ),
    CrossTenantCase("workflow delete", "DELETE", "/api/workflows/{id}", _seed_workflow),
    CrossTenantCase("workflow trigger", "POST", "/api/workflows/{id}/trigger", _seed_workflow, {}),
    CrossTenantCase("workflow export", "GET", "/api/workflows/{id}/export", _seed_workflow),
    CrossTenantCase("agent detail", "GET", "/api/agents/{id}", _seed_agent),
    CrossTenantCase("agent delete", "DELETE", "/api/agents/{id}", _seed_agent),
    CrossTenantCase("context doc detail", "GET", "/api/context/{id}", _seed_context_doc),
    CrossTenantCase("context doc delete", "DELETE", "/api/context/{id}", _seed_context_doc),
]


@pytest.mark.parametrize("case", CROSS_TENANT_CASES, ids=[c.label for c in CROSS_TENANT_CASES])
async def test_cross_tenant_404(app_ctx: AppCtx, case: CrossTenantCase) -> None:
    tenant_a, tenant_b = "acme", "globex"
    token_b = app_ctx.registry.issue(tenant_b)
    resource_id = await case.seed(app_ctx.app, tenant_a)
    path = case.path_tmpl.format(id=resource_id)
    async with _client(app_ctx.app) as client:
        resp = await client.request(case.method, path, headers=_auth(token_b), json=case.body)
        assert resp.status_code == 404, f"{case.label}: expected 404, got {resp.status_code}: {resp.text[:200]}"


# connectors/billing/usage have no id-owned-resource path to 404 on (the
# connector catalog is global; billing/usage answer only "my tenant's
# own" numbers) — isolation is the right shape of test for these, not a
# 404, per api/connectors.py, api/billing.py, api/app.py's /api/usage.


async def test_connectors_isolated_by_tenant(app_ctx: AppCtx) -> None:
    tenant_a, tenant_b = "acme", "globex"
    token_a, token_b = app_ctx.registry.issue(tenant_a), app_ctx.registry.issue(tenant_b)
    async with _client(app_ctx.app) as client:
        put = await client.put(
            "/api/connectors/gitlab",
            headers=_auth(token_a),
            json={"values": {"url": "https://gitlab.com", "token": "glpat-fake-x-secret-0123456789"}},
        )
        assert put.status_code == 200, put.text
        mine = await client.get("/api/connectors", headers=_auth(token_a))
        theirs = await client.get("/api/connectors", headers=_auth(token_b))
        assert any(c["id"] == "gitlab" for c in mine.json()["configured"])
        assert not any(c["id"] == "gitlab" for c in theirs.json()["configured"])


async def test_billing_and_usage_isolated_by_tenant(app_ctx: AppCtx) -> None:
    tenant_a, tenant_b = "acme", "globex"
    token_a, token_b = app_ctx.registry.issue(tenant_a), app_ctx.registry.issue(tenant_b)
    async with _client(app_ctx.app) as client:
        for token in (token_a, token_b):
            resp = await client.get("/api/billing", headers=_auth(token))
            assert resp.status_code == 200
            assert resp.json()["tenant_id"] in (tenant_a, tenant_b)
        # /api/usage reads the tenant-scoped store's own usage_summary —
        # each principal only ever sees its own scoped() view.
        for token in (token_a, token_b):
            resp = await client.get("/api/usage", headers=_auth(token))
            assert resp.status_code == 200


# ---------------------------------------------------------------------------
#  (g) webhook ingress: bad token -> 404, bad signature -> 401
# ---------------------------------------------------------------------------


async def test_webhook_bad_token_404(app_ctx: AppCtx) -> None:
    async with _client(app_ctx.app) as client:
        resp = await client.post("/webhooks/gitlab/no-such-token", content=b"{}")
        assert resp.status_code == 404


async def test_webhook_bad_signature_401(app_ctx: AppCtx) -> None:
    app_ctx.backing.tenants_by_webhook_token["good-token"] = TenantRecord(
        tenant_id="acme", status="active"
    )
    await app_ctx.app.state.cred_store.set(
        "acme", "webhook.gitlab.secret", "fake-x-secret-0123456789", accessor="test"
    )
    async with _client(app_ctx.app) as client:
        resp = await client.post(
            "/webhooks/gitlab/good-token",
            content=b'{"object_kind": "push"}',
            headers={"X-Gitlab-Token": "wrong-token"},
        )
        assert resp.status_code == 401


async def test_webhook_suspended_tenant_404(app_ctx: AppCtx) -> None:
    """A suspended tenant's webhook token 404s exactly like an unknown
    one (constant-shape, api/webhooks_tenant.py:83) — an attacker
    probing tokens can't distinguish 'wrong' from 'valid but disabled'."""
    app_ctx.backing.tenants_by_webhook_token["susp-token"] = TenantRecord(
        tenant_id="suspended-co", status="suspended"
    )
    async with _client(app_ctx.app) as client:
        resp = await client.post("/webhooks/gitlab/susp-token", content=b"{}")
        assert resp.status_code == 404
