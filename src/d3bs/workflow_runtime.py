"""Workflow engine wiring — the ONLY module that marries the SDK-free
engine core to the Claude-SDK stage runner and the concrete providers.

``core/workflow/`` must stay vendor-clean; everything that touches
``claude_agent_sdk`` (via ``DefaultStageRunner``) enters here, injected.
CLI commands call :func:`build_runtime`; tests inject their own pieces.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from .core.agent_loader import AgentSpec, load_agent
from .core.config import (
    WF_ENV_PREFIX,
    AuthConfig,
    ConfigError,
    DevflowConfig,
    ProviderConfig,
    _is_allowed_wf_env_name,
    llm_config_from_env,
    resolve_config,
)
from .core.pipeline import StageRunner, make_runner_dispatcher
from .core.runners.diff_capture import make_diff_capture_runner
from .core.runners.validator import make_validator_runner
from .core.sandbox import Sandbox
from .core.workflow.actions import ActionRegistry
from .core.workflow.builtin_actions import register_builtin_actions
from .core.workflow.engine import Clock, SecretResolutionError, SecretResolver, WorkflowEngine
from .core.workflow.store import SqliteWorkflowStore, default_db_path
from .core.workflow.store_protocol import WorkflowStore


def make_store(db_ref: str | Path | None = None) -> WorkflowStore:
    """Store factory: a ``postgres://`` DSN selects the hosted backend
    (lazy import — the extra is optional); anything else is a SQLite
    path, defaulting to the state-dir database."""
    if isinstance(db_ref, str) and db_ref.startswith(("postgres://", "postgresql://")):
        from .hosted.store import PostgresWorkflowStore

        return PostgresWorkflowStore(db_ref)
    return SqliteWorkflowStore(db_ref if db_ref is not None else default_db_path())


def resolve_config_lenient(*, config_path: Path | None = None) -> DevflowConfig:
    """Config resolution for `d3bs workflow` commands.

    Watcher workflows may legitimately run with only a GitHub token — no
    Jira, no GitLab (`solve`'s strict resolution stays untouched). Try
    the normal cascade first; on failure, build a config from whichever
    provider env vars exist. An action needing a missing provider fails
    at bind time with a clear message.
    """
    try:
        return resolve_config(config_path=config_path)
    except ConfigError:
        env = dict(os.environ)
        providers: dict[str, ProviderConfig] = {}
        if env.get("JIRA_URL") and env.get("JIRA_TOKEN"):
            email = env.get("JIRA_EMAIL")
            auth = (
                AuthConfig(type="basic", username=email, password=env["JIRA_TOKEN"])
                if email
                else AuthConfig(type="bearer", token=env["JIRA_TOKEN"])
            )
            providers["jira"] = ProviderConfig(url=env["JIRA_URL"], auth=auth)
        if env.get("GITLAB_URL") and env.get("GITLAB_TOKEN"):
            providers["gitlab"] = ProviderConfig(
                url=env["GITLAB_URL"],
                auth=AuthConfig(type="token", token=env["GITLAB_TOKEN"]),
            )
        if env.get("GITHUB_TOKEN"):
            providers["github"] = ProviderConfig(
                url=env.get("GITHUB_URL") or "https://api.github.com",
                auth=AuthConfig(type="bearer", token=env["GITHUB_TOKEN"]),
            )
        # Same rule as every tier: the LLM block honors D3BS_LLM_* env
        # (this is the path `d3bs web` and the builder endpoints run on).
        return DevflowConfig(llm=llm_config_from_env(env), providers=providers)


def build_providers(config: DevflowConfig) -> dict[str, Any]:
    """Instantiate a client for every configured provider (lenient)."""
    providers: dict[str, Any] = {}
    if "jira" in config.providers:
        from .core.providers.jira import JiraClient

        providers["jira"] = JiraClient(config.providers["jira"])
    if "gitlab" in config.providers:
        from .core.providers.gitlab import GitLabClient

        providers["gitlab"] = GitLabClient(config.providers["gitlab"])
    if "github" in config.providers:
        from .core.providers.github import GitHubClient

        providers["github"] = GitHubClient(config.providers["github"])
    return providers


def build_stage_runner(
    config: DevflowConfig,
    *,
    extra_tools: list[Any] | None = None,
    include_assistant_text: bool = False,
) -> StageRunner:
    """The provider-selected LLM driver + the non-LLM builtin runners,
    dispatched exactly as the legacy orchestrator wires them.

    ``config.llm.provider`` picks the driver: ``anthropic`` (the Claude
    SDK, requires the `d3bs[claude]` extra) or ``openai-compatible``
    (the generic driver — any OpenAI-style endpoint, incl. Ollama)."""
    from .core.drivers import build_driver
    from .core.log import register_known_secrets

    known_secrets = [
        secret
        for p in config.providers.values()
        if (secret := (p.auth.token or p.auth.password))
    ]
    # M8: the LLM's own key is a credential too — an error body echoed
    # back from the provider (auth failure, quota message) could contain
    # it, and that text flows straight into the next turn's tool result.
    if config.llm.api_key:
        known_secrets.append(config.llm.api_key)
    register_known_secrets(known_secrets)
    llm_runner = build_driver(
        config,
        known_secrets=known_secrets,
        extra_tools=extra_tools,
        include_assistant_text=include_assistant_text,
    )
    return make_runner_dispatcher(
        llm_runner,
        non_llm_runners={
            "builtin:validator": make_validator_runner(),
            "builtin:diff_capture": make_diff_capture_runner(),
        },
    )


def build_agent_resolver(
    overrides_dir: Path | None = None,
    *,
    store: Any | None = None,
) -> Callable[[str, dict[str, Any]], Any]:
    """Resolver chain: stored agent (by name, full replace) → file
    overlay (``overrides_dir/agents/<name>.yaml``) → builtin.

    Without a ``store`` the resolver is synchronous and byte-identical
    to the historical behavior. With a ``store`` (any object exposing
    ``get_agent(name)`` — an already-scoped ``WorkflowStore``) the
    resolver is an **async** callable; the engine awaits awaitable
    resolver results. Stored rows are complete specs: a row whose name
    matches a builtin shadows it entirely (delete = revert).
    """

    def _overlay(name: str) -> Path | None:
        if overrides_dir is None:
            return None
        candidate = overrides_dir / "agents" / f"{name}.yaml"
        return candidate if candidate.exists() else None

    def resolve(name: str, params: dict[str, Any]) -> AgentSpec:
        return load_agent(name, parameters=params, override_yaml=_overlay(name))

    if store is None:
        return resolve

    from .core.agent_loader import agent_dict_from_row, load_agent_from_dict

    async def resolve_with_store(name: str, params: dict[str, Any]) -> AgentSpec:
        row = await store.get_agent(name)
        if row is not None:
            return load_agent_from_dict(agent_dict_from_row(row), parameters=params)
        try:
            return resolve(name, params)
        except ConfigError as e:
            # Extend the unknown-name error with stored agents so the
            # message lists the full catalog (builtin ∪ stored).
            if "No built-in agent named" in str(e):
                stored = sorted(a.name for a in await store.list_agents())
                if stored:
                    raise ConfigError(f"{e} Stored agents: {stored}") from e
            raise

    return resolve_with_store


_log = logging.getLogger(__name__)

# L11: guarantee at most one orphan-GC sweep per process, no matter how many
# times `build_sandbox_factory` is called (once per CLI invocation, once at
# web lifespan startup, but potentially once *per run* on the hosted worker
# path via `tenant_runtime.build_tenant_runtime`, which also calls this).
_orphan_gc_scheduled = False


def _schedule_orphan_gc(config: DevflowConfig) -> None:
    """Best-effort, once-per-process sweep of orphaned sandbox containers
    and run directories (L11) — see `core.sandbox.docker.gc_orphans`.

    Fire-and-forget on the current event loop; never raises into the
    caller. If there is no running loop (e.g. a synchronous CLI setup path
    that hasn't entered `asyncio.run()` yet), this is a no-op — orphan GC
    matters most for long-running `serve`/`worker` processes, which do have
    a running loop by the time they build a runtime.
    """
    global _orphan_gc_scheduled
    if _orphan_gc_scheduled:
        return
    _orphan_gc_scheduled = True
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _run() -> None:
        try:
            from .core.sandbox.docker import gc_orphans

            sc = config.sandbox
            result = await gc_orphans(
                timedelta(hours=sc.orphan_max_age_hours), run_root=sc.run_root
            )
            if result.removed_containers or result.removed_dirs:
                _log.info(
                    "sandbox orphan GC: removed %d container(s), %d run dir(s)",
                    len(result.removed_containers),
                    len(result.removed_dirs),
                )
        except Exception:
            # Never let housekeeping take down the caller.
            _log.warning("sandbox orphan GC failed (non-fatal)", exc_info=True)

    loop.create_task(_run())


def build_sandbox_factory(config: DevflowConfig) -> Callable[[], Sandbox]:
    _schedule_orphan_gc(config)

    def factory() -> Sandbox:
        from .core.sandbox.docker import DockerSandbox

        sc = config.sandbox
        return DockerSandbox(
            image=sc.image,
            image_digest=sc.image_digest,
            run_root=sc.run_root,
            memory_limit=sc.memory_limit,
            cpu_limit=sc.cpu_limit,
            pids_limit=sc.pids_limit,
            network_mode=sc.network_mode,
            tmpfs_size=sc.tmpfs_size,
            readonly_rootfs=sc.readonly_rootfs,
            run_as_host_user=sc.run_as_host_user,
            max_output_bytes=sc.max_output_bytes,
        )

    return factory


@dataclass
class WorkflowRuntime:
    engine: WorkflowEngine
    store: WorkflowStore
    registry: ActionRegistry
    providers: dict[str, Any]
    config: DevflowConfig

    async def aclose(self) -> None:
        for client in self.providers.values():
            aclose = getattr(client, "aclose", None)
            if aclose is not None:
                await aclose()
        await self.store.close()


async def _wf_env_secret_resolver(kind: str, key: str) -> str:
    """H5 bind-time resolver for web mode / the CLI: a stored document's
    ``${VAR}`` is resolved from THIS process's own environment,
    restricted to the ``D3BS_WF_`` prefix (the load-time check in
    ``api/workflows.py`` already enforces this at PUT/trigger; this is
    defense in depth against a document that reached the engine some
    other way, e.g. a builtin overlay). ``${secret:KEY}`` has no
    meaning outside hosted mode — there is no tenant credential store
    to resolve it from — so it always fails here."""
    if kind != "env":
        raise SecretResolutionError(
            f"${{{kind}:{key}}}: {kind} references are only resolved in "
            "hosted (serve) mode"
        )
    if not _is_allowed_wf_env_name(key):
        raise SecretResolutionError(
            f"${{{key}}}: environment references are limited to the "
            f"{WF_ENV_PREFIX!r} prefix"
        )
    value = os.environ.get(key)
    if value is None:
        raise SecretResolutionError(f"${{{key}}} is unset")
    return value


def build_runtime(
    config: DevflowConfig,
    *,
    db_path: str | Path | None = None,
    overrides_dir: Path | None = None,
    providers: dict[str, Any] | None = None,
    stage_runner: StageRunner | None = None,
    sandbox_factory: Callable[[], Sandbox] | None = None,
    registry: ActionRegistry | None = None,
    clock: Clock | None = None,
    secret_resolver: SecretResolver | None = _wf_env_secret_resolver,
) -> WorkflowRuntime:
    """Assemble a ready WorkflowEngine. Every piece is injectable.

    ``secret_resolver`` defaults to the ``D3BS_WF_*`` env resolver
    (H5) — harmless for CLI-loaded documents, which never carry a
    literal ``${...}`` reference by the time they reach the engine
    (``core.workflow.schema.load_workflow``/``load_workflow_yaml``
    substitute eagerly from a fully-trusted local environment, unlike
    the web API's stored-document path).
    """
    store = make_store(db_path)
    if registry is None:
        registry = ActionRegistry()
        register_builtin_actions(registry)
    if providers is None:
        providers = build_providers(config)
    engine = WorkflowEngine(
        store=store,
        registry=registry,
        stage_runner=stage_runner if stage_runner is not None else build_stage_runner(config),
        agent_resolver=build_agent_resolver(overrides_dir, store=store),
        sandbox_factory=sandbox_factory if sandbox_factory is not None else build_sandbox_factory(config),
        providers=providers,
        config=config,
        clock=clock,
        secret_resolver=secret_resolver,
        mode="web",
    )
    return WorkflowRuntime(
        engine=engine, store=store, registry=registry, providers=providers, config=config
    )
