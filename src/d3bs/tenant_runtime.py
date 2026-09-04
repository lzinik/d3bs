"""Per-tenant runtime assembly for hosted mode.

Where `workflow_runtime.build_runtime` wires ONE process-global config,
this module resolves a tenant's credentials (every resolve audited,
with the run id when driving a run) and assembles a runtime scoped to
that tenant: providers, stage runner, secret redactor, per-tenant
sandbox/cache roots, and an engine over a tenant-scoped store.

Built **per run** on the worker path — a deliberate choice over a TTL
cache: provider clients are cheap to construct at this scale, and a
fresh build gives the credential-access audit a truthful row set per
run (the Phase 5 isolation proof). ``aclose()`` after the drive.

``D3BS_FAKE_PROVIDERS=1`` swaps real provider clients for recording
fakes (the exit-harness seam; inert otherwise).
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .core.config import (
    CLAUDE_CODE_PROVIDER_ALIASES,
    AuthConfig,
    DevflowConfig,
    LLMConfig,
    ProviderConfig,
    SandboxConfig,
)
from .core.workflow.engine import SecretResolutionError, WorkflowEngine
from .workflow_runtime import (
    build_agent_resolver,
    build_providers,
    build_sandbox_factory,
    build_stage_runner,
)

if TYPE_CHECKING:
    from .core.workflow.actions import ActionRegistry
    from .core.workflow.store_protocol import WorkflowStore
    from .hosted.secrets import TenantCredentialStore

_log = logging.getLogger(__name__)

#: Credential keys the runtime understands (docs/hosted.md documents these).
CRED_KEYS = (
    "jira.url",
    "jira.token",
    "jira.email",
    "gitlab.url",
    "gitlab.token",
    "github.token",
    "github.url",
    "llm.provider",
    "llm.model",
    "llm.api_key",
    "llm.base_url",
    "embeddings.base_url",
    "embeddings.api_key",
    "embeddings.model",
)


@dataclass
class TenantRuntime:
    tenant_id: str
    engine: WorkflowEngine
    store: WorkflowStore
    providers: dict[str, Any]
    config: DevflowConfig
    #: The run will bill against the platform LLM credential.
    llm_managed: bool = False

    async def aclose(self) -> None:
        for client in self.providers.values():
            close = getattr(client, "aclose", None)
            if close is not None:
                await close()


async def resolve_tenant_config(
    tenant_id: str,
    cred_store: TenantCredentialStore,
    *,
    accessor: str,
    run_id: str | None = None,
    base_run_root: str | None = None,
) -> tuple[DevflowConfig, bool]:
    """Build a DevflowConfig from the tenant's stored credentials.

    Returns ``(config, llm_managed)`` — managed is True when the run
    will use the platform LLM credential (no tenant llm.api_key or
    llm.base_url, D3BS_PLATFORM_LLM_BASE_URL set). Every ``resolve``
    writes an audit row (hit or miss) tagged with the accessor and,
    when driving, the run id.
    """

    async def get(key: str) -> str | None:
        return await cred_store.resolve(
            tenant_id, key, accessor=accessor, run_id=run_id
        )

    providers: dict[str, ProviderConfig] = {}
    jira_url, jira_token = await get("jira.url"), await get("jira.token")
    if jira_url and jira_token:
        email = await get("jira.email")
        auth = (
            AuthConfig(type="basic", username=email, password=jira_token)
            if email
            else AuthConfig(type="bearer", token=jira_token)
        )
        providers["jira"] = ProviderConfig(url=jira_url, auth=auth)
    gitlab_url, gitlab_token = await get("gitlab.url"), await get("gitlab.token")
    if gitlab_url and gitlab_token:
        providers["gitlab"] = ProviderConfig(
            url=gitlab_url, auth=AuthConfig(type="token", token=gitlab_token)
        )
    github_token = await get("github.token")
    if github_token:
        providers["github"] = ProviderConfig(
            url=(await get("github.url")) or "https://api.github.com",
            auth=AuthConfig(type="bearer", token=github_token),
        )

    llm_provider = (await get("llm.provider")) or "openai-compatible"
    if llm_provider in CLAUDE_CODE_PROVIDER_ALIASES:
        # PR 3.4 / decision #1: the Claude Agent SDK harness (whichever
        # of its two provider names — see CLAUDE_CODE_PROVIDER_ALIASES)
        # stays refused in hosted mode. It reads its key from the
        # PROCESS environment — per-tenant credentials cannot coexist in
        # one worker — and hosted "private beta, trusted tenants" is
        # generic-driver-only until task-per-run isolation exists. The
        # CLI refuses to store llm.provider in this set; this guard is
        # belt-and-braces for rows written out-of-band.
        raise RuntimeError(
            f"tenant llm.provider={llm_provider!r} is not supported in "
            "hosted mode (process-global key injection / opt-in-only "
            "harness); see docs/hosted.md"
        )
    tenant_key = await get("llm.api_key")
    tenant_base_url = await get("llm.base_url")
    tenant_model = await get("llm.model")
    llm_managed = False
    if tenant_key or tenant_base_url:
        # BYO: a key OR a base_url counts (keyless self-hosted endpoints
        # like Ollama are legitimate). The platform credential is NEVER
        # combined with a tenant-controlled base_url — mixing would ship
        # the platform key to an arbitrary server (exfiltration guard).
        # anthropic-messages is accepted here too (PR 3.4 item 4): it is
        # generic HTTP like openai-compatible, no process-global key.
        if llm_provider == "anthropic-messages":
            llm = LLMConfig(
                provider="anthropic-messages",
                model=tenant_model or "gpt-4o-mini",
                api_key=tenant_key,
                base_url=tenant_base_url,
            )
        else:
            llm = LLMConfig(
                provider="openai-compatible",
                model=tenant_model or "gpt-4o-mini",
                api_key=tenant_key,
                base_url=tenant_base_url,
            )
    elif os.environ.get("D3BS_PLATFORM_LLM_BASE_URL"):
        # Managed fallback: the platform's endpoint + (optional) key.
        # Triggered by the base_url, not the key, so a keyless platform
        # endpoint (local Ollama) works. Flagged for future billing.
        llm_managed = True
        llm = LLMConfig(
            provider="openai-compatible",
            model=tenant_model
            or os.environ.get("D3BS_PLATFORM_LLM_MODEL")
            or "gpt-4o-mini",
            api_key=os.environ.get("D3BS_PLATFORM_LLM_API_KEY"),
            base_url=os.environ["D3BS_PLATFORM_LLM_BASE_URL"],
        )
    else:
        llm = LLMConfig(
            provider="openai-compatible",
            model=tenant_model or "gpt-4o-mini",
            api_key=None,
            base_url=None,
        )

    # Per-tenant sandbox + cache roots: closes the cross-tenant clone-
    # cache read surface (core/cache keys carry no tenant dimension).
    base = base_run_root or os.environ.get("D3BS_TENANT_RUN_ROOT", "/tmp/d3bs-tenants")
    run_root = Path(base) / tenant_id / "runs"
    cache_root = Path(base) / tenant_id / "cache"
    run_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    cache_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    sandbox = SandboxConfig(run_root=str(run_root), cache_root=str(cache_root))

    return DevflowConfig(providers=providers, llm=llm, sandbox=sandbox), llm_managed


def _fake_providers_enabled() -> bool:
    return os.environ.get("D3BS_FAKE_PROVIDERS") == "1"


async def build_tenant_runtime(
    tenant_id: str,
    *,
    base_store: WorkflowStore,
    cred_store: TenantCredentialStore,
    accessor: str,
    run_id: str | None = None,
    registry: ActionRegistry | None = None,
) -> TenantRuntime:
    """Assemble a runtime for one tenant (typically: for one run)."""
    from .core.workflow.actions import ActionRegistry as _Registry
    from .core.workflow.builtin_actions import register_builtin_actions

    config, llm_managed = await resolve_tenant_config(
        tenant_id, cred_store, accessor=accessor, run_id=run_id
    )
    if _fake_providers_enabled():
        from .hosted.fakes import build_recording_providers

        providers = build_recording_providers(tenant_id, config)
    else:
        providers = build_providers(config)

    # Hosted context store: inject a per-tenant retrieval provider when
    # the base store is Postgres (duck-typed via _pool). The router
    # ignores non-repo providers, so this needs no engine change; the
    # context.* actions reach it via ctx.provider("retrieval").
    if hasattr(base_store, "_pool"):
        from .hosted.embeddings import resolve_tenant_embeddings
        from .hosted.retrieval import PgContextStore, TenantRetrieval

        pool = await base_store._pool()
        embeddings = await resolve_tenant_embeddings(
            tenant_id, cred_store, accessor="serve:context", run_id=run_id
        )
        if embeddings is not None:
            from .hosted.billing import BillingService

            billing = BillingService(pool)
            if embeddings.llm_managed and await billing.quota_error_if_exhausted(
                tenant_id
            ):
                embeddings = None  # managed embeds skip softly over quota
            else:
                emb = embeddings

                async def _sink(purpose: str, tokens: int) -> None:
                    await billing.record_event(
                        tenant_id,
                        source="embeddings",
                        purpose=purpose,
                        llm_managed=emb.llm_managed,
                        input_tokens=tokens,
                        output_tokens=0,
                    )

                emb.set_usage_sink(_sink)
        providers["retrieval"] = TenantRetrieval(
            PgContextStore(pool), tenant_id, embeddings=embeddings
        )

    if registry is None:
        registry = _Registry()
        register_builtin_actions(registry)

    async def _cred_secret_resolver(kind: str, key: str) -> str:
        """H5 bind-time resolver: a stored document's ``${secret:KEY}``
        is resolved from THIS tenant's credential store, audited with
        the SAME run id every other resolve for this run carries
        (``accessor="run:<run_id>"`` — distinct from the
        ``resolve_tenant_config``/embeddings resolves above, which use
        the caller's own ``accessor``, so the audit trail can tell a
        workflow-document reference apart from provider/LLM config
        resolution). ``${VAR}`` has no meaning in hosted mode — stored
        documents never read the server process environment — so it
        always fails here (load-time validation in ``api/workflows.py``
        already rejects it; this is defense in depth)."""
        if kind != "secret":
            raise SecretResolutionError(
                f"${{{kind}:{key}}}: {kind} references are not available in "
                "hosted (serve) mode"
            )
        value = await cred_store.resolve(
            tenant_id, key, accessor=f"run:{run_id}", run_id=run_id
        )
        if value is None:
            raise SecretResolutionError(f"tenant credential {key!r} is not set")
        return value

    scoped = base_store.scoped(tenant_id)
    engine = WorkflowEngine(
        store=scoped,
        registry=registry,
        stage_runner=build_stage_runner(config),
        # Store-backed: hosted tenants customize agents through the
        # per-tenant agents table (there is no overrides dir in serve).
        agent_resolver=build_agent_resolver(store=scoped),
        sandbox_factory=build_sandbox_factory(config),
        providers=providers,
        config=config,
        secret_resolver=_cred_secret_resolver,
        mode="serve",
    )
    return TenantRuntime(
        tenant_id=tenant_id,
        engine=engine,
        store=scoped,
        providers=providers,
        config=config,
        llm_managed=llm_managed,
    )
