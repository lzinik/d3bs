"""In-memory fakes for ``create_app(mode="serve")`` without Postgres.

Deliberately does NOT import ``d3bs.hosted`` (see
``tests/unit/test_serve_security_matrix.py``'s module docstring) — every
class here duck-types the surface the routes actually call, traced from
``src/d3bs/api/*.py`` directly rather than reusing the real hosted
classes. Row shapes (``RunRow``/``ExecRow``/``WorkflowRow``/``AgentRow``)
ARE imported from ``d3bs.core.workflow.store_protocol`` — that module is
hosted-free (see its own docstring: "zero I/O, zero driver imports").

``FakeBackingStore`` is one shared mutable namespace; ``.scoped(tenant)``
returns a lightweight tenant-bound view over it, mirroring the real
``PostgresWorkflowStore.scoped`` contract (sync, same-process, tenant
filtering on every read).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from d3bs.core.workflow.store_protocol import (
    DEFAULT_TENANT,
    AgentRow,
    ExecRow,
    RevisionRow,
    RunRow,
    TenantLookup,
    VerifiedPrincipal,
    WebhookBinding,
    WorkflowRow,
)


def now() -> datetime:
    return datetime.now(UTC)


@dataclass
class TenantRecord:
    tenant_id: str
    status: str = "active"  # "active" | "suspended"


@dataclass
class _Backing:
    runs: dict[str, RunRow] = field(default_factory=dict)
    executions: dict[str, list[ExecRow]] = field(default_factory=dict)
    workflows: dict[tuple[str, str], WorkflowRow] = field(default_factory=dict)
    #: (tenant_id, name) -> revisions, oldest first (PR 5.5).
    workflow_revisions: dict[tuple[str, str], list[RevisionRow]] = field(default_factory=dict)
    agents: dict[tuple[str, str], AgentRow] = field(default_factory=dict)
    leased: set[str] = field(default_factory=set)
    resume_requests: dict[str, bool] = field(default_factory=dict)
    cancel_requested: set[str] = field(default_factory=set)
    #: webhook_token -> TenantRecord, for webhooks_tenant.py's tenant lookup.
    tenants_by_webhook_token: dict[str, TenantRecord] = field(default_factory=dict)
    #: (tenant_id, provider) -> [(workflow_name, events)]
    webhook_bindings: dict[tuple[str, str], list[tuple[str, list[str]]]] = field(
        default_factory=dict
    )
    #: token -> VerifiedPrincipal, for TenantDirectory.verify_token.
    tokens: dict[str, VerifiedPrincipal] = field(default_factory=dict)


class FakeStore:
    """``base_store``/``tenant_directory`` and every ``.scoped(tenant)``
    view over it.

    Implements the ``WorkflowStore`` Protocol subset the API routes call
    (``core/workflow/store_protocol.py``), PLUS the ``TenantDirectory``
    and ``ClaimableStore`` Protocols (PR 3.5) — ``run_is_leased``/
    ``request_resume`` (called directly off ``app.state.base_store``
    without going through ``.scoped()`` first — see ``api/runs.py``),
    ``verify_token``/``get_tenant_by_webhook_token``/
    ``webhook_token_for_tenant`` (``api/auth.py``, ``api/webhooks_tenant.py``,
    ``api/workflows.py``), and the webhook-binding projection writes/reads
    that used to be raw SQL against a pool (``api/workflows.py``,
    ``api/webhooks_tenant.py``) — see ``test_store_protocols.py`` for the
    structural-conformance assertion.
    """

    def __init__(self, backing: _Backing, tenant_id: str | None = None) -> None:
        self._b = backing
        self._tenant = tenant_id

    def scoped(self, tenant_id: str) -> FakeStore:
        return FakeStore(self._b, tenant_id)

    def _mine(self, tenant_id: str) -> bool:
        return self._tenant is None or tenant_id == self._tenant

    # -- runs ------------------------------------------------------
    async def create_run(
        self,
        *,
        run_id: str,
        workflow_name: str,
        doc_json: str,
        trigger: dict[str, Any],
        created_at: datetime | None = None,
        start_parked: bool = False,
        lease_owner: str | None = None,
        lease_expires_at: datetime | None = None,
    ) -> None:
        ts = created_at or now()
        self._b.runs[run_id] = RunRow(
            run_id=run_id,
            workflow_name=workflow_name,
            doc_json=doc_json,
            trigger=trigger,
            status="parked" if start_parked else "running",
            status_reason=None,
            wake_at=ts if start_parked else None,
            created_at=ts,
            updated_at=ts,
            tenant_id=self._tenant or DEFAULT_TENANT,
        )
        self._b.executions.setdefault(run_id, [])
        if lease_owner is not None:
            self._b.leased.add(run_id)

    async def get_run(self, run_id: str) -> RunRow | None:
        row = self._b.runs.get(run_id)
        if row is None or not self._mine(row.tenant_id):
            return None
        return row

    async def list_runs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        status: str | None = None,
        workflow: str | None = None,
    ) -> list[RunRow]:
        rows = [r for r in self._b.runs.values() if self._mine(r.tenant_id)]
        if status is not None:
            rows = [r for r in rows if r.status == status]
        if workflow is not None:
            rows = [r for r in rows if r.workflow_name == workflow]
        rows.sort(key=lambda r: r.created_at, reverse=True)
        return rows[offset : offset + limit]

    async def run_status_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for r in self._b.runs.values():
            if self._mine(r.tenant_id):
                counts[r.status] = counts.get(r.status, 0) + 1
        return counts

    async def list_executions(self, run_id: str, *, limit: int | None = None) -> list[ExecRow]:
        if await self.get_run(run_id) is None:
            return []
        execs = self._b.executions.get(run_id, [])
        return list(execs[:limit]) if limit else list(execs)

    async def channels(self, run_id: str) -> dict[str, ExecRow]:
        if await self.get_run(run_id) is None:
            return {}
        return {e.node_id: e for e in self._b.executions.get(run_id, [])}

    async def counts(self, run_id: str) -> dict[str, int]:
        out: dict[str, int] = {}
        for e in self._b.executions.get(run_id, []):
            out[e.status] = out.get(e.status, 0) + 1
        return out

    # -- hosted-only, called straight off base_store (api/runs.py) --
    async def run_is_leased(self, run_id: str) -> bool:
        return run_id in self._b.leased

    async def request_resume(self, run_id: str, *, force: bool) -> bool:
        row = self._b.runs.get(run_id)
        if row is None:
            return False
        row.status = "parked"
        row.wake_at = now()
        self._b.resume_requests[run_id] = force
        return True

    # -- TenantDirectory (PR 3.5) ------------------------------------
    async def verify_token(self, token: str) -> VerifiedPrincipal | None:
        return self._b.tokens.get(token)

    async def get_tenant_by_webhook_token(self, token: str) -> TenantLookup | None:
        rec = self._b.tenants_by_webhook_token.get(token)
        if rec is None:
            return None
        return TenantLookup(tenant_id=rec.tenant_id, status=rec.status)

    async def webhook_token_for_tenant(self, tenant_id: str) -> str | None:
        for token, rec in self._b.tenants_by_webhook_token.items():
            if rec.tenant_id == tenant_id:
                return token
        return None

    # -- ClaimableStore: webhook-binding projection (PR 3.5) ---------
    async def sync_webhook_binding(
        self, tenant_id: str, *, provider: str, workflow_name: str, events: list[str]
    ) -> None:
        key = (tenant_id, provider)
        bindings = self._b.webhook_bindings.setdefault(key, [])
        bindings[:] = [(n, e) for (n, e) in bindings if n != workflow_name]
        bindings.append((workflow_name, events))
        # a provider change must not leave a stale binding behind
        for other_key, other_bindings in self._b.webhook_bindings.items():
            if other_key == key:
                continue
            if other_key[0] == tenant_id:
                other_bindings[:] = [
                    (n, e) for (n, e) in other_bindings if n != workflow_name
                ]

    async def delete_webhook_binding(self, tenant_id: str, workflow_name: str) -> None:
        for key, bindings in self._b.webhook_bindings.items():
            if key[0] == tenant_id:
                bindings[:] = [(n, e) for (n, e) in bindings if n != workflow_name]

    async def list_webhook_bindings(
        self, tenant_id: str, provider: str
    ) -> list[WebhookBinding]:
        rows = self._b.webhook_bindings.get((tenant_id, provider), [])
        return [WebhookBinding(workflow_name=n, events=e) for n, e in rows]

    # -- PR 2.3: run cancel/stop ----------------------------------------
    async def request_cancel(self, run_id: str, *, reason: str) -> str | None:
        row = self._b.runs.get(run_id)
        if row is None or not self._mine(row.tenant_id) or row.status not in ("running", "parked"):
            return None
        self._b.cancel_requested.add(run_id)
        if row.status == "parked":
            row.status = "cancelled"
            row.status_reason = reason
            row.wake_at = None
        return row.status

    async def cancel_requested(self, run_id: str) -> bool:
        return run_id in self._b.cancel_requested

    # -- workflow documents -----------------------------------------
    async def put_workflow(
        self,
        name: str,
        yaml: str,
        *,
        layout: dict[str, Any] | None = None,
        created_by: str | None = None,
        message: str | None = None,
    ) -> int:
        tenant = self._tenant or DEFAULT_TENANT
        key = (tenant, name)
        existing = self._b.workflows.get(key)
        ts = now()
        changed = existing is None or existing.yaml != yaml
        rev = (existing.rev + 1) if (existing is not None and changed) else (
            existing.rev if existing is not None else 1
        )
        self._b.workflows[key] = WorkflowRow(
            name=name,
            yaml=yaml,
            layout=layout,
            created_at=existing.created_at if existing else ts,
            updated_at=ts,
            tenant_id=tenant,
            rev=rev,
        )
        if changed:
            self._b.workflow_revisions.setdefault(key, []).append(
                RevisionRow(
                    name=name,
                    rev=rev,
                    created_at=ts,
                    created_by=created_by,
                    message=message,
                    size_bytes=len(yaml.encode()),
                    yaml=yaml,
                )
            )
        return rev

    async def get_workflow(self, name: str) -> WorkflowRow | None:
        return self._b.workflows.get((self._tenant or DEFAULT_TENANT, name))

    async def list_workflows(self) -> list[WorkflowRow]:
        return [w for (t, _n), w in self._b.workflows.items() if self._mine(t)]

    async def delete_workflow(self, name: str) -> bool:
        key = (self._tenant or DEFAULT_TENANT, name)
        self._b.workflow_revisions.pop(key, None)
        return self._b.workflows.pop(key, None) is not None

    async def list_revisions(
        self, name: str, *, limit: int = 50, offset: int = 0
    ) -> list[RevisionRow]:
        key = (self._tenant or DEFAULT_TENANT, name)
        newest_first = list(reversed(self._b.workflow_revisions.get(key, [])))
        page = newest_first[offset : offset + limit]
        return [
            RevisionRow(
                name=r.name, rev=r.rev, created_at=r.created_at,
                created_by=r.created_by, message=r.message, size_bytes=r.size_bytes,
            )
            for r in page
        ]

    async def get_revision(self, name: str, rev: int) -> RevisionRow | None:
        key = (self._tenant or DEFAULT_TENANT, name)
        for r in self._b.workflow_revisions.get(key, []):
            if r.rev == rev:
                return r
        return None

    async def put_workflow_layout(self, name: str, layout: dict[str, Any]) -> bool:
        row = self._b.workflows.get((self._tenant or DEFAULT_TENANT, name))
        if row is None:
            return False
        row.layout = layout
        return True

    # -- stored agents -------------------------------------------------
    async def put_agent(
        self,
        name: str,
        *,
        description: str,
        prompt_template: str,
        model: str | None,
        tools: list[str],
        max_iterations: int | None,
        timeout_seconds: float | None,
        hooks: dict[str, Any],
    ) -> None:
        tenant = self._tenant or DEFAULT_TENANT
        key = (tenant, name)
        existing = self._b.agents.get(key)
        ts = now()
        self._b.agents[key] = AgentRow(
            name=name,
            description=description,
            prompt_template=prompt_template,
            model=model,
            tools=tools,
            max_iterations=max_iterations,
            timeout_seconds=timeout_seconds,
            hooks=hooks,
            created_at=existing.created_at if existing else ts,
            updated_at=ts,
            tenant_id=tenant,
        )

    async def get_agent(self, name: str) -> AgentRow | None:
        return self._b.agents.get((self._tenant or DEFAULT_TENANT, name))

    async def list_agents(self) -> list[AgentRow]:
        return [a for (t, _n), a in self._b.agents.items() if self._mine(t)]

    async def delete_agent(self, name: str) -> bool:
        return self._b.agents.pop((self._tenant or DEFAULT_TENANT, name), None) is not None

    # -- usage -----------------------------------------------------
    async def usage_summary(self, *, since: datetime, until: datetime) -> dict[str, Any]:
        return {
            "total_input_tokens": 0,
            "total_output_tokens": 0,
            "managed_input_tokens": 0,
            "managed_output_tokens": 0,
            "by_workflow": {},
            "by_day": {},
        }


class FakeCredStore:
    """``TenantCredentialStore`` duck-type (``hosted/secrets.py``'s
    Protocol) — an in-memory ``{(tenant_id, key): value}`` map.

    ``resolve``'s ``audit`` kwarg and ``audit_verified`` exist only to
    satisfy the Protocol shape (M7: the real store uses them to avoid
    auditing the webhook route's unauthenticated secret lookups) — this
    fake tracks no audit rows at all, real or otherwise.
    """

    def __init__(self) -> None:
        self._values: dict[tuple[str, str], str] = {}

    async def set(self, tenant_id: str, key: str, value: str, *, accessor: str) -> None:
        self._values[(tenant_id, key)] = value

    async def resolve(
        self,
        tenant_id: str,
        key: str,
        *,
        accessor: str,
        run_id: str | None = None,
        audit: bool = True,
    ) -> str | None:
        return self._values.get((tenant_id, key))

    async def audit_verified(
        self, tenant_id: str, key: str, *, accessor: str, run_id: str | None = None
    ) -> None:
        return None

    async def delete(self, tenant_id: str, key: str, *, accessor: str) -> None:
        self._values.pop((tenant_id, key), None)

    async def list_keys(self, tenant_id: str) -> list[str]:
        return sorted(k for (t, k) in self._values if t == tenant_id)


class FakeBilling:
    """``BillingService`` duck-type (``hosted/billing.py``). Every check
    defaults to "allow"; tests flip ``quota_exhausted``/``managed`` to
    exercise the 402 paths."""

    def __init__(self) -> None:
        self.quota_exhausted = False
        #: only tenants in this set are gated by managed_admission_error
        #: (mirrors the real service's env-gate + BYO-shortcut logic,
        #: simplified to a boolean switch for the test).
        self.managed_gate_tenants: set[str] = set()

    async def summary(self, tenant_id: str) -> dict[str, Any]:
        return {"tenant_id": tenant_id, "input_tokens": 0, "output_tokens": 0}

    async def quota_error_if_exhausted(self, tenant_id: str) -> str | None:
        return "monthly managed quota exhausted" if self.quota_exhausted else None

    async def managed_admission_error(
        self, cred_store: Any, tenant_id: str, *, accessor: str = "serve:quota"
    ) -> str | None:
        if tenant_id not in self.managed_gate_tenants:
            return None
        return await self.quota_error_if_exhausted(tenant_id)

    async def record_event(
        self,
        tenant_id: str,
        *,
        source: str,
        purpose: str,
        llm_managed: bool,
        input_tokens: int,
        output_tokens: int,
    ) -> None:
        return None


class FakeContextStore:
    """``PgContextStore`` duck-type (``hosted/retrieval.py``) — tenant
    filtered by an explicit ``tenant_id`` first argument on every call,
    exactly like the real store (never trust an unfiltered id)."""

    def __init__(self) -> None:
        self._docs: dict[tuple[str, str], dict[str, Any]] = {}

    async def list_docs(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> dict[str, Any]:
        mine = [d for (t, _id), d in self._docs.items() if t == tenant_id]
        return {"total": len(mine), "documents": mine[offset : offset + limit]}

    async def search_auto(
        self, tenant_id: str, query: str, *, limit: int = 5, embedder: Any = None, mode: str = "auto"
    ) -> dict[str, Any]:
        mine = [d for (t, _id), d in self._docs.items() if t == tenant_id and query in d.get("body", "")]
        return {"results": mine[:limit], "mode": "lexical"}

    async def get(self, tenant_id: str, doc_id: str) -> dict[str, Any] | None:
        return self._docs.get((tenant_id, doc_id))

    async def put_auto(
        self, tenant_id: str, doc_id: str, title: str, body: str, *, embedder: Any = None
    ) -> dict[str, Any]:
        created = (tenant_id, doc_id) not in self._docs
        self._docs[(tenant_id, doc_id)] = {
            "doc_id": doc_id, "title": title, "body": body, "tenant_id": tenant_id,
        }
        return {"created": created, "embedded": False}

    async def delete(self, tenant_id: str, doc_id: str) -> bool:
        return self._docs.pop((tenant_id, doc_id), None) is not None


def make_serve_state(backing: _Backing | None = None) -> dict[str, Any]:
    """Everything ``_serve_lifespan`` (``api/app.py``) would set on
    ``app.state`` — assembled from fakes instead of a real Postgres
    connection. Passed to ``app.state.__dict__.update(...)`` (or set
    attribute-by-attribute) by the test's app fixture, which never runs
    the real lifespan."""
    from d3bs.api.events import EventBus
    from d3bs.core.secret_scrubber import SecretRedactor

    b = backing or _Backing()
    store = FakeStore(b)
    return {
        "base_store": store,
        "tenant_directory": store,
        "cred_store": FakeCredStore(),
        "queue": FakeQueue(),
        "context_store": FakeContextStore(),
        "context_embedder_factory": _no_embedder,
        "billing": FakeBilling(),
        "runtime": None,
        "run_tasks": {},
        "principal_cache": {},
        "redactor": SecretRedactor([]),
        "bus": EventBus(),
        "_backing": b,  # test-only handle, not read by any route
    }


async def _no_embedder(tenant_id: str) -> None:
    return None


class FakeQueue:
    """``WorkQueue`` Protocol duck-type — only ``put`` is called from
    ``webhooks_tenant.py``."""

    def __init__(self) -> None:
        self.put_events: list[Any] = []

    async def put(self, event: Any) -> bool:
        key = (event.tenant_id, event.event_id)
        fresh = key not in {(e.tenant_id, e.event_id) for e in self.put_events}
        self.put_events.append(event)
        return fresh
