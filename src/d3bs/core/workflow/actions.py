"""Action registry: deterministic node implementations.

An action is an async callable ``(ActionContext, args) -> dict`` whose
return value must be JSON-serializable (it is journaled and becomes the
node's outputs). Actions never retry HTTP themselves — transport retries
live inside the provider clients (``request_with_retry``); the node-level
``NodeRetry`` is the only retry layer above that.

Error contract:

- raise :class:`ActionError`      -> node status ``failed`` (routable via edges)
- raise :class:`ActionEscalation` -> node status ``escalated`` (routable)
- any other exception             -> ``failed`` with ``action raised: <e>``

Idempotency is declared at registration as an :class:`Idempotency` class
(M13 / decision #8 in the 2026-09-02 internal security review, not published) and consumed by the
engine's retry and crash-resume logic (``core/workflow/engine.py``,
``_execute_with_retry`` / ``_execute_action`` / ``_resume_frontier_row``):

- ``RETRY_SAFE``  -- pure/read/check actions. May be retried within a
  live execution (``retry.max``) and re-run after a crash leaves the
  journal row ``pending``.
- ``REPLAY_SAFE`` -- has an external idempotency key (named in the
  action's registration comment) that lets a fresh invocation notice the
  side effect already happened. Safe to re-run after an unknown-state
  crash, but NOT safe to retry within a live execution once the call was
  actually issued (the journal ``pending`` row was written) -- only a
  pre-issue failure (e.g. argument/secret resolution, before the action
  ever ran) may still retry.
- ``NEVER_RERUN`` -- no external key, or the side effect itself is
  irreversible (a posted comment, an escalation, a ticket transition).
  No retry once issued, ever; a ``pending`` journal row found at
  crash-resume escalates the run for a human to verify.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from urllib.parse import urlparse

from ..config import DevflowConfig
from ..sandbox import Sandbox

_log = logging.getLogger(__name__)


class Idempotency(StrEnum):
    """The three idempotency classes an action may declare. See the
    module docstring for what each means to the engine."""

    RETRY_SAFE = "retry_safe"
    REPLAY_SAFE = "replay_safe"
    NEVER_RERUN = "never_rerun"


class ActionError(Exception):
    """Action failed; the node ends ``failed`` and edges may route it."""


class ActionEscalation(Exception):
    """Action requests escalation; the node ends ``escalated``."""


ActionFn = Callable[["ActionContext", dict[str, Any]], Awaitable[dict[str, Any]]]


def _host_of(url: str) -> str:
    host = (urlparse(url).hostname or "").lower()
    return host


def _normalize_provider_host(host: str) -> str:
    # api.github.com serves repos hosted at github.com; GHE API urls like
    # https://ghe.corp/api/v3 already carry the repo host in the netloc.
    if host.startswith("api."):
        return host[len("api.") :]
    return host


class ProviderRouter:
    """Maps a repo host to the configured provider client.

    This is the workflow path's equivalent of the orchestrator's S1
    host-match guard: an action can only ever talk to a host we hold
    credentials for — an unmatched host is refused, never guessed.
    """

    def __init__(self, providers: dict[str, Any], config: DevflowConfig) -> None:
        self._by_host: dict[str, tuple[str, Any]] = {}
        for name, client in providers.items():
            cfg = config.providers.get(name)
            if cfg is None:
                continue
            host = cfg.extras.get("repo_host") or _normalize_provider_host(
                _host_of(cfg.url)
            )
            if host:
                self._by_host[str(host).lower()] = (name, client)

    def resolve(self, repo_host: str) -> tuple[str, Any]:
        """-> (provider_name, client). Raises ActionError on unmatched host."""
        entry = self._by_host.get(repo_host.lower())
        if entry is None:
            raise ActionError(
                f"no configured provider matches repo host {repo_host!r} "
                f"(known: {sorted(self._by_host) or 'none'}); refusing to route"
            )
        return entry

    def hosts(self) -> list[str]:
        return sorted(self._by_host)


@dataclass
class ActionContext:
    """Everything an action may touch. Built per run by the engine."""

    run_id: str
    node_id: str
    config: DevflowConfig
    providers: dict[str, Any]
    router: ProviderRouter
    # Live workspace handle if workspace.setup ran this process; in-memory
    # only — a workspace never survives park or crash.
    workspace: Sandbox | None
    sandbox_factory: Callable[[], Sandbox]
    # Per-run in-memory scratch shared between actions (e.g. the workspace
    # handle is stored here by workspace.setup).
    state: dict[str, Any] = field(default_factory=dict)
    log: logging.Logger = _log

    def provider(self, name: str) -> Any:
        client = self.providers.get(name)
        if client is None:
            raise ActionError(
                f"provider {name!r} is not configured "
                f"(configured: {sorted(self.providers) or 'none'})"
            )
        return client

    def require_workspace(self) -> Sandbox:
        if self.workspace is None:
            raise ActionError(
                "no live workspace: run workspace.setup first "
                "(a workspace does not survive park or restart)"
            )
        return self.workspace


@dataclass(frozen=True)
class RegisteredAction:
    name: str
    fn: ActionFn
    idempotency: Idempotency
    description: str = ""

    @property
    def idempotent(self) -> bool:
        """Bool shim for callers that predate the 3-way class split (M13):
        ``api/agents.py`` and ``api/builder.py`` still read this for the
        builder's action catalog. True for anything the engine may safely
        re-run after an unknown-state crash (``RETRY_SAFE``/
        ``REPLAY_SAFE``), False only for ``NEVER_RERUN``. Drop once those
        callers move to the richer ``idempotency`` field."""
        return self.idempotency is not Idempotency.NEVER_RERUN


class ActionRegistry:
    def __init__(self) -> None:
        self._actions: dict[str, RegisteredAction] = {}

    def register(
        self,
        name: str,
        fn: ActionFn,
        *,
        idempotency: Idempotency | None = None,
        # Legacy bool shim (pre-M13 callers): True -> RETRY_SAFE, False ->
        # NEVER_RERUN. Pass exactly one of `idempotency`/`idempotent`.
        idempotent: bool | None = None,
        description: str = "",
    ) -> None:
        if name in self._actions:
            raise ValueError(f"action {name!r} already registered")
        if idempotency is None and idempotent is None:
            raise TypeError(
                f"register({name!r}, ...) needs idempotency=Idempotency.* "
                "(or the legacy idempotent=bool)"
            )
        if idempotency is not None and idempotent is not None:
            raise TypeError(
                f"register({name!r}, ...) got both idempotency= and the "
                "legacy idempotent= — pass only one"
            )
        if idempotency is None:
            idempotency = Idempotency.RETRY_SAFE if idempotent else Idempotency.NEVER_RERUN
        self._actions[name] = RegisteredAction(
            name=name, fn=fn, idempotency=idempotency, description=description
        )

    def get(self, name: str) -> RegisteredAction:
        action = self._actions.get(name)
        if action is None:
            raise ActionError(
                f"unknown action {name!r} (registered: {sorted(self._actions)})"
            )
        return action

    def names(self) -> list[str]:
        return sorted(self._actions)

    def __contains__(self, name: str) -> bool:
        return name in self._actions

    async def execute(
        self, name: str, ctx: ActionContext, args: dict[str, Any]
    ) -> dict[str, Any]:
        action = self.get(name)
        result = await action.fn(ctx, args)
        if result is None:
            result = {}
        if not isinstance(result, dict):
            raise ActionError(
                f"action {name!r} returned {type(result).__name__}, expected dict"
            )
        return result
