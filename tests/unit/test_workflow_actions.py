"""ActionRegistry / ActionContext / ProviderRouter."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig
from d3bs.core.workflow.actions import (
    ActionContext,
    ActionError,
    ActionRegistry,
    Idempotency,
    ProviderRouter,
)


def _config(**providers: ProviderConfig) -> DevflowConfig:
    return DevflowConfig(providers=providers)


def _pc(url: str, **extras: Any) -> ProviderConfig:
    return ProviderConfig(url=url, auth=AuthConfig(type="token", token="t"), extras=extras)


def _ctx(registry_providers: dict[str, Any] | None = None, config: DevflowConfig | None = None) -> ActionContext:
    cfg = config or _config()
    providers = registry_providers or {}
    return ActionContext(
        run_id="r1",
        node_id="n1",
        config=cfg,
        providers=providers,
        router=ProviderRouter(providers, cfg),
        workspace=None,
        sandbox_factory=lambda: MagicMock(),
    )


# ---------------------------------------------------------------------------
#  Registry
# ---------------------------------------------------------------------------


async def test_register_execute_and_context_passthrough() -> None:
    reg = ActionRegistry()
    seen: dict[str, Any] = {}

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        seen["ctx"] = ctx
        seen["args"] = args
        return {"ok": True}

    reg.register("x.y", act, idempotent=True, description="test")
    ctx = _ctx()
    out = await reg.execute("x.y", ctx, {"a": 1})
    assert out == {"ok": True}
    assert seen["ctx"] is ctx
    assert seen["args"] == {"a": 1}
    assert reg.get("x.y").idempotent is True
    assert "x.y" in reg


def test_duplicate_registration_rejected() -> None:
    reg = ActionRegistry()

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    reg.register("x.y", act, idempotent=True)
    with pytest.raises(ValueError, match="already registered"):
        reg.register("x.y", act, idempotent=False)


# ---------------------------------------------------------------------------
#  M13 / decision #8: Idempotency classes + the legacy bool shim
# ---------------------------------------------------------------------------


async def test_register_with_idempotency_enum() -> None:
    reg = ActionRegistry()

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    reg.register("a.replay", act, idempotency=Idempotency.REPLAY_SAFE)
    reg.register("a.never", act, idempotency=Idempotency.NEVER_RERUN)
    assert reg.get("a.replay").idempotency is Idempotency.REPLAY_SAFE
    assert reg.get("a.replay").idempotent is True
    assert reg.get("a.never").idempotency is Idempotency.NEVER_RERUN
    assert reg.get("a.never").idempotent is False


def test_register_legacy_bool_shim_maps_to_classes() -> None:
    reg = ActionRegistry()

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    reg.register("legacy.true", act, idempotent=True)
    reg.register("legacy.false", act, idempotent=False)
    assert reg.get("legacy.true").idempotency is Idempotency.RETRY_SAFE
    assert reg.get("legacy.false").idempotency is Idempotency.NEVER_RERUN


def test_register_requires_exactly_one_of_idempotency_or_legacy_bool() -> None:
    reg = ActionRegistry()

    async def act(ctx: ActionContext, args: dict[str, Any]) -> dict[str, Any]:
        return {}

    with pytest.raises(TypeError, match="needs idempotency="):
        reg.register("x", act)
    with pytest.raises(TypeError, match="got both"):
        reg.register("y", act, idempotency=Idempotency.RETRY_SAFE, idempotent=True)


async def test_unknown_action_raises_action_error() -> None:
    reg = ActionRegistry()
    with pytest.raises(ActionError, match="unknown action"):
        await reg.execute("ghost", _ctx(), {})


async def test_non_dict_return_rejected() -> None:
    reg = ActionRegistry()

    async def bad(ctx: ActionContext, args: dict[str, Any]) -> Any:
        return "nope"

    async def none_ok(ctx: ActionContext, args: dict[str, Any]) -> Any:
        return None

    reg.register("bad", bad, idempotent=True)
    reg.register("none_ok", none_ok, idempotent=True)
    with pytest.raises(ActionError, match="expected dict"):
        await reg.execute("bad", _ctx(), {})
    assert await reg.execute("none_ok", _ctx(), {}) == {}


# ---------------------------------------------------------------------------
#  Context helpers
# ---------------------------------------------------------------------------


def test_provider_lookup_and_missing() -> None:
    fake = MagicMock()
    ctx = _ctx({"gitlab": fake})
    assert ctx.provider("gitlab") is fake
    with pytest.raises(ActionError, match="not configured"):
        ctx.provider("github")


def test_require_workspace_when_absent() -> None:
    with pytest.raises(ActionError, match="workspace.setup first"):
        _ctx().require_workspace()


# ---------------------------------------------------------------------------
#  ProviderRouter
# ---------------------------------------------------------------------------


def test_router_matches_exact_host() -> None:
    gl = MagicMock()
    cfg = _config(gitlab=_pc("https://gitlab.example.com"))
    router = ProviderRouter({"gitlab": gl}, cfg)
    name, client = router.resolve("gitlab.example.com")
    assert (name, client) == ("gitlab", gl)
    # case-insensitive
    assert router.resolve("GitLab.Example.COM")[0] == "gitlab"


def test_router_api_github_serves_github_com() -> None:
    gh = MagicMock()
    cfg = _config(github=_pc("https://api.github.com"))
    router = ProviderRouter({"github": gh}, cfg)
    assert router.resolve("github.com")[0] == "github"


def test_router_ghe_api_path_matches_netloc() -> None:
    gh = MagicMock()
    cfg = _config(github=_pc("https://ghe.corp/api/v3"))
    router = ProviderRouter({"github": gh}, cfg)
    assert router.resolve("ghe.corp")[0] == "github"


def test_router_extras_repo_host_override() -> None:
    gh = MagicMock()
    cfg = _config(github=_pc("https://proxy.internal", repo_host="github.enterprise.io"))
    router = ProviderRouter({"github": gh}, cfg)
    assert router.resolve("github.enterprise.io")[0] == "github"
    with pytest.raises(ActionError):
        router.resolve("proxy.internal")


def test_router_unmatched_host_refused() -> None:
    cfg = _config(gitlab=_pc("https://gitlab.example.com"))
    router = ProviderRouter({"gitlab": MagicMock()}, cfg)
    with pytest.raises(ActionError, match="refusing to route"):
        router.resolve("evil.example.net")


def test_router_ignores_clients_without_config() -> None:
    # a client injected without matching ProviderConfig can't be routed to
    router = ProviderRouter({"gitlab": MagicMock()}, _config())
    assert router.hosts() == []
