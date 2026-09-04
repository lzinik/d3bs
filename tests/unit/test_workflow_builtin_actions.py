"""Builtin action library: git/jira/gitlab/repo/escalate/workspace."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig
from d3bs.core.providers import MR, Ticket
from d3bs.core.sandbox import ExecResult
from d3bs.core.workflow.actions import (
    ActionContext,
    ActionError,
    ActionRegistry,
    Idempotency,
    ProviderRouter,
)
from d3bs.core.workflow.builtin_actions import register_builtin_actions


class FakeSandbox:
    def __init__(self, exec_map: dict[str, ExecResult] | None = None) -> None:
        self.cmds: list[str] = []
        self.exec_map = exec_map or {}
        self.destroyed = False
        self.started = False

    async def start(self) -> str:
        self.started = True
        return "cid-123"

    async def destroy(self) -> None:
        self.destroyed = True

    def workspace_path(self) -> str:
        return "/tmp/fake-ws"

    @property
    def container_id(self) -> str:
        return "cid-123"

    async def exec(self, command: str, timeout: float = 60.0, env: Any = None) -> ExecResult:
        self.cmds.append(command)
        for pattern, result in self.exec_map.items():
            if pattern in command:
                return result
        return ExecResult(0, "", "")


def _client_with(**methods: Any) -> Any:
    m = MagicMock()
    for name, val in methods.items():
        setattr(m, name, AsyncMock(side_effect=val) if isinstance(val, BaseException) else AsyncMock(return_value=val))
    return m


def _config() -> DevflowConfig:
    return DevflowConfig(
        providers={
            "jira": ProviderConfig(url="https://jira.example.com", auth=AuthConfig(type="bearer", token="j")),
            "gitlab": ProviderConfig(url="https://gitlab.example.com", auth=AuthConfig(type="token", token="g")),
            "github": ProviderConfig(url="https://api.github.com", auth=AuthConfig(type="bearer", token="gh")),
        }
    )


def _ctx(providers: dict[str, Any], *, workspace: FakeSandbox | None = None) -> ActionContext:
    cfg = _config()
    return ActionContext(
        run_id="run-1",
        node_id="n",
        config=cfg,
        providers=providers,
        router=ProviderRouter(providers, cfg),
        workspace=workspace,
        sandbox_factory=lambda: FakeSandbox(),  # type: ignore[arg-type, return-value]
    )


@pytest.fixture
def registry() -> ActionRegistry:
    reg = ActionRegistry()
    register_builtin_actions(reg)
    return reg


REPO_ARGS = {"repo_host": "gitlab.example.com", "repo_path": "team/foo/app"}


# ---------------------------------------------------------------------------


def test_all_builtins_registered(registry: ActionRegistry) -> None:
    assert registry.names() == [
        "context.add",
        "context.search",
        "escalate.post_needs_human",
        "git.commit_all",
        "git.create_branch",
        "gitlab.create_mr",
        "gitlab.post_mr_comment",
        "gitlab.push_branch",
        "http.fetch",
        "http.request",
        "jira.fetch_ticket",
        "jira.link_mr",
        "jira.post_comment",
        "mcp.call",
        "repo.check_mr",
        "repo.post_mr_comment",
        "shell.run",
        "workspace.setup",
        "workspace.teardown",
    ]


# M13 / decision #8: the idempotency class of every registered action,
# spelled out so this test breaks (not silently defaults to something)
# the moment a new action is registered without an explicit entry here.
EXPECTED_ACTION_CLASSES = {
    "workspace.setup": Idempotency.REPLAY_SAFE,
    "workspace.teardown": Idempotency.RETRY_SAFE,
    "git.create_branch": Idempotency.REPLAY_SAFE,
    "git.commit_all": Idempotency.REPLAY_SAFE,
    "jira.fetch_ticket": Idempotency.RETRY_SAFE,
    "jira.post_comment": Idempotency.NEVER_RERUN,
    "jira.link_mr": Idempotency.NEVER_RERUN,
    "gitlab.push_branch": Idempotency.REPLAY_SAFE,
    "gitlab.create_mr": Idempotency.REPLAY_SAFE,
    "gitlab.post_mr_comment": Idempotency.NEVER_RERUN,
    "repo.check_mr": Idempotency.RETRY_SAFE,
    "repo.post_mr_comment": Idempotency.NEVER_RERUN,
    "escalate.post_needs_human": Idempotency.NEVER_RERUN,
    "context.add": Idempotency.NEVER_RERUN,
    "context.search": Idempotency.RETRY_SAFE,
    "http.fetch": Idempotency.RETRY_SAFE,
    "http.request": Idempotency.NEVER_RERUN,
    "shell.run": Idempotency.REPLAY_SAFE,
    "mcp.call": Idempotency.NEVER_RERUN,
}


def test_every_builtin_action_has_an_idempotency_class(registry: ActionRegistry) -> None:
    assert set(registry.names()) == set(EXPECTED_ACTION_CLASSES), (
        "a builtin action was registered without updating "
        "EXPECTED_ACTION_CLASSES in this test"
    )
    for name, expected in EXPECTED_ACTION_CLASSES.items():
        assert registry.get(name).idempotency is expected, name
    # bool shim (api/agents.py, api/builder.py): True for anything but
    # NEVER_RERUN.
    assert registry.get("gitlab.create_mr").idempotent is True
    assert registry.get("repo.check_mr").idempotent is True
    assert registry.get("git.commit_all").idempotent is True
    assert registry.get("gitlab.post_mr_comment").idempotent is False
    assert registry.get("context.add").idempotent is False


async def test_workspace_setup_cold_clone_and_identity(registry: ActionRegistry) -> None:
    gitlab = _client_with(clone=None)
    sandbox = FakeSandbox()
    ctx = _ctx({"gitlab": gitlab})
    ctx.sandbox_factory = lambda: sandbox  # type: ignore[assignment]
    out = await registry.execute("workspace.setup", ctx, {**REPO_ARGS, "use_cache": False})
    assert out == {"workspace": "/tmp/fake-ws", "warm_cache": False}
    assert sandbox.started
    assert ctx.state["workspace_handle"] is sandbox
    gitlab.clone.assert_awaited_once()
    assert any("git config user.email" in c for c in sandbox.cmds)


async def test_workspace_setup_cache_failure_degrades(registry: ActionRegistry, monkeypatch: pytest.MonkeyPatch) -> None:
    import d3bs.core.cache.clone_cache as cc

    async def boom(*a: Any, **k: Any) -> Any:
        raise RuntimeError("cache broken")

    monkeypatch.setattr(cc, "ensure_warm_clone", boom)
    gitlab = _client_with(clone=None)
    sandbox = FakeSandbox()
    ctx = _ctx({"gitlab": gitlab})
    ctx.sandbox_factory = lambda: sandbox  # type: ignore[assignment]
    out = await registry.execute("workspace.setup", ctx, {**REPO_ARGS, "use_cache": True})
    assert out["warm_cache"] is False
    gitlab.clone.assert_awaited_once()


async def test_workspace_setup_records_handle_before_start_completes(
    registry: ActionRegistry,
) -> None:
    """H14: ctx.state["workspace_handle"] must be set before awaiting
    start(), so a caller keyed off ctx.state can still find (and destroy)
    the sandbox even if start() raises. The primary leak defense is inside
    DockerSandbox.start() itself (see tests/unit/test_sandbox_docker.py),
    but this ordering is a cheap second line of defense specific to
    workspace_setup."""

    class FailingSandbox(FakeSandbox):
        async def start(self) -> str:
            self.started = True
            raise RuntimeError("docker run succeeded but _ensure_git failed")

    sandbox = FailingSandbox()
    gitlab = _client_with(clone=None)
    ctx = _ctx({"gitlab": gitlab})
    ctx.sandbox_factory = lambda: sandbox  # type: ignore[assignment]

    with pytest.raises(RuntimeError, match="_ensure_git failed"):
        await registry.execute("workspace.setup", ctx, {**REPO_ARGS, "use_cache": False})

    assert ctx.state["workspace_handle"] is sandbox
    assert sandbox.started


async def test_workspace_teardown(registry: ActionRegistry) -> None:
    sandbox = FakeSandbox()
    ctx = _ctx({})
    ctx.state["workspace_handle"] = sandbox
    assert await registry.execute("workspace.teardown", ctx, {}) == {"destroyed": True}
    assert sandbox.destroyed
    assert await registry.execute("workspace.teardown", ctx, {}) == {"destroyed": False}


async def test_git_create_branch_ok_and_failure(registry: ActionRegistry) -> None:
    sandbox = FakeSandbox()
    ctx = _ctx({})
    ctx.state["workspace_handle"] = sandbox
    ctx.workspace = sandbox  # type: ignore[assignment]
    out = await registry.execute("git.create_branch", ctx, {"branch": "d3bs/x-1"})
    assert out == {"branch": "d3bs/x-1"}
    assert sandbox.cmds == ["git checkout -b d3bs/x-1"]

    bad = FakeSandbox({"checkout -b": ExecResult(128, "", "branch exists")})
    ctx.workspace = bad  # type: ignore[assignment]
    with pytest.raises(ActionError, match="branch exists"):
        await registry.execute("git.create_branch", ctx, {"branch": "d3bs/x-1"})


async def test_git_commit_all_paths(registry: ActionRegistry) -> None:
    ctx = _ctx({})
    dirty = FakeSandbox({"status --porcelain": ExecResult(0, " M f.py\n", "")})
    ctx.workspace = dirty  # type: ignore[assignment]
    out = await registry.execute("git.commit_all", ctx, {"message": "fix: x"})
    assert out == {"committed": True, "already_committed": False}
    # trailer is shell-quoted (belt-and-braces on top of the run_id shape
    # check) — the whole "D3bs-Run-Id: run-1" argument is one quoted token
    assert any("D3bs-Run-Id: run-1" in c and "'D3bs-Run-Id: run-1'" in c for c in dirty.cmds)

    already = FakeSandbox({
        "status --porcelain": ExecResult(0, "", ""),
        "git log -1": ExecResult(0, "fix: x\n\nD3bs-Run-Id: run-1\n", ""),
    })
    ctx.workspace = already  # type: ignore[assignment]
    out = await registry.execute("git.commit_all", ctx, {"message": "fix: x"})
    assert out == {"committed": False, "already_committed": True}

    clean = FakeSandbox({
        "status --porcelain": ExecResult(0, "", ""),
        "git log -1": ExecResult(0, "unrelated\n", ""),
    })
    ctx.workspace = clean  # type: ignore[assignment]
    with pytest.raises(ActionError, match="nothing to commit"):
        await registry.execute("git.commit_all", ctx, {"message": "fix: x"})


async def test_git_commit_all_rejects_run_id_in_args(registry: ActionRegistry) -> None:
    """C1: run_id is ctx state, never a caller-supplied action argument."""
    ctx = _ctx({})
    sandbox = FakeSandbox({"status --porcelain": ExecResult(0, " M f.py\n", "")})
    ctx.workspace = sandbox  # type: ignore[assignment]
    with pytest.raises(ActionError, match="run_id is not an action argument"):
        await registry.execute(
            "git.commit_all", ctx, {"message": "fix: x", "run_id": "attacker-supplied"}
        )
    # never even touched the sandbox
    assert sandbox.cmds == []


async def test_git_commit_all_rejects_invalid_ctx_run_id(registry: ActionRegistry) -> None:
    """C1 reproduction: a tampered run_id must never reach the shell command,
    even though the trailer is also shlex.quote'd (belt-and-braces)."""
    ctx = _ctx({})
    ctx.run_id = "x'; echo INJECTED; echo '"
    sandbox = FakeSandbox({"status --porcelain": ExecResult(0, " M f.py\n", "")})
    ctx.workspace = sandbox  # type: ignore[assignment]
    with pytest.raises(ActionError, match="invalid run_id"):
        await registry.execute("git.commit_all", ctx, {"message": "fix: x"})
    # the sandbox exec was never called with the malicious run_id
    assert sandbox.cmds == []


async def test_jira_fetch_and_comment(registry: ActionRegistry) -> None:
    ticket = Ticket(id="PROJ-1", title="t", body="b", url="https://j/PROJ-1")
    jira = _client_with(fetch=ticket, post_comment=None)
    ctx = _ctx({"jira": jira})
    out = await registry.execute("jira.fetch_ticket", ctx, {"ticket_id": "PROJ-1"})
    assert out["ticket"]["id"] == "PROJ-1"
    await registry.execute("jira.post_comment", ctx, {"ticket_id": "PROJ-1", "body": "hi"})
    jira.post_comment.assert_awaited_once_with("PROJ-1", "hi")
    with pytest.raises(ActionError, match="required"):
        await registry.execute("jira.post_comment", ctx, {"ticket_id": "PROJ-1"})


async def test_gitlab_create_mr_forces_label(registry: ActionRegistry) -> None:
    mr = MR(id="7", url="https://gl/mr/7", title="T", body="B", source_branch="s", target_branch="main", state="opened")
    gitlab = _client_with(create_mr=mr, find_mr_by_source_branch=None)
    ctx = _ctx({"gitlab": gitlab})
    out = await registry.execute(
        "gitlab.create_mr", ctx,
        {**REPO_ARGS, "source_branch": "d3bs/x", "title": "T", "body": "B", "labels": ["team"]},
    )
    assert out == {
        "mr_id": "7", "mr_url": "https://gl/mr/7", "title": "T", "already_created": False,
    }
    assert gitlab.create_mr.await_args.kwargs["labels"] == ["d3bs", "team"]
    with pytest.raises(ActionError, match="missing required"):
        await registry.execute("gitlab.create_mr", ctx, {**REPO_ARGS, "title": "T"})


async def test_gitlab_create_mr_string_label_is_one_label_not_spread(
    registry: ActionRegistry,
) -> None:
    """L13: `labels: "urgent"` (a string, not a list) used to silently
    turn into `["d3bs", 'u', 'r', 'g', 'e', 'n', 't']` — one label per
    character."""
    mr = MR(id="7", url="https://gl/mr/7", title="T", body="B", source_branch="s", target_branch="main", state="opened")
    gitlab = _client_with(create_mr=mr, find_mr_by_source_branch=None)
    ctx = _ctx({"gitlab": gitlab})
    await registry.execute(
        "gitlab.create_mr", ctx,
        {**REPO_ARGS, "source_branch": "d3bs/x", "title": "T", "body": "B", "labels": "urgent"},
    )
    assert gitlab.create_mr.await_args.kwargs["labels"] == ["d3bs", "urgent"]


async def test_gitlab_create_mr_rejects_non_string_labels(registry: ActionRegistry) -> None:
    gitlab = _client_with(find_mr_by_source_branch=None)
    ctx = _ctx({"gitlab": gitlab})
    with pytest.raises(ActionError, match="labels must be"):
        await registry.execute(
            "gitlab.create_mr", ctx,
            {**REPO_ARGS, "source_branch": "d3bs/x", "title": "T", "body": "B", "labels": [1, 2]},
        )


async def test_gitlab_create_mr_dedups_via_source_branch_lookup(
    registry: ActionRegistry,
) -> None:
    """M13: a crash-resumed (or otherwise replayed) create_mr must not
    open a duplicate MR — it looks up an existing open MR for the
    source branch first and returns it instead of POSTing again."""
    existing = MR(
        id="9", url="https://gl/mr/9", title="T", body="B",
        source_branch="d3bs/x", target_branch="main", state="opened",
    )
    gitlab = _client_with(find_mr_by_source_branch=existing, create_mr=None)
    ctx = _ctx({"gitlab": gitlab})
    out = await registry.execute(
        "gitlab.create_mr", ctx,
        {**REPO_ARGS, "source_branch": "d3bs/x", "title": "T", "body": "B"},
    )
    assert out == {
        "mr_id": "9", "mr_url": "https://gl/mr/9", "title": "T", "already_created": True,
    }
    gitlab.find_mr_by_source_branch.assert_awaited_once()
    gitlab.create_mr.assert_not_awaited()


async def test_gitlab_post_mr_comment_empty_body_noop(registry: ActionRegistry) -> None:
    gitlab = _client_with(post_mr_comment=None)
    ctx = _ctx({"gitlab": gitlab})
    out = await registry.execute("gitlab.post_mr_comment", ctx, {**REPO_ARGS, "mr_id": "7", "body": ""})
    assert out["posted"] is False
    gitlab.post_mr_comment.assert_not_awaited()


async def test_repo_check_mr_routes_and_aggregates(registry: ActionRegistry) -> None:
    gitlab = _client_with(
        fetch_mr_state={"state": "opened", "has_conflicts": False, "merge_status": "can_be_merged", "approved": True},
        latest_pipeline_status="failed",
        commits_behind_target=4,
    )
    ctx = _ctx({"gitlab": gitlab})
    out = await registry.execute("repo.check_mr", ctx, {**REPO_ARGS, "mr_id": "42"})
    assert out == {
        "provider": "gitlab",
        "mr_state": "opened",
        "ci_status": "failed",
        "has_conflicts": False,
        "approved": True,
        "behind_count": 4,
    }


async def test_repo_check_mr_github_like_without_behind(registry: ActionRegistry) -> None:
    github = MagicMock(spec=["fetch_mr_state", "latest_pipeline_status", "post_mr_comment"])
    github.fetch_mr_state = AsyncMock(return_value={"state": "merged", "has_conflicts": False, "approved": None})
    github.latest_pipeline_status = AsyncMock(return_value="success")
    ctx = _ctx({"github": github})
    out = await registry.execute(
        "repo.check_mr", ctx, {"repo_host": "github.com", "repo_path": "lzinik/d3bs", "mr_id": "5"}
    )
    assert out["provider"] == "github"
    assert out["mr_state"] == "merged"
    assert out["behind_count"] is None


async def test_repo_post_mr_comment_routed(registry: ActionRegistry) -> None:
    github = _client_with(post_mr_comment=None)
    ctx = _ctx({"github": github})
    out = await registry.execute(
        "repo.post_mr_comment", ctx,
        {"repo_host": "github.com", "repo_path": "lzinik/d3bs", "mr_id": "5", "body": "hi"},
    )
    assert out["posted"] is True
    github.post_mr_comment.assert_awaited_once()


async def test_escalate_swallows_failures(registry: ActionRegistry) -> None:
    jira = _client_with(post_comment=RuntimeError("jira down"))
    gitlab = _client_with(post_mr_comment=None)
    ctx = _ctx({"jira": jira, "gitlab": gitlab})
    out = await registry.execute(
        "escalate.post_needs_human", ctx,
        {"ticket_id": "PROJ-1", **REPO_ARGS, "mr_id": "7", "reason": "validator red"},
    )
    assert out["posted"] == ["mr"]  # jira failed silently, MR comment landed
    assert out["reason"] == "validator red"


async def test_repo_ref_parsing_errors(registry: ActionRegistry) -> None:
    ctx = _ctx({"gitlab": _client_with()})
    with pytest.raises(ActionError, match="repo_host and repo_path"):
        await registry.execute("repo.check_mr", ctx, {"mr_id": "1"})
    with pytest.raises(ActionError, match="namespace/name"):
        await registry.execute(
            "repo.check_mr", ctx, {"repo_host": "gitlab.example.com", "repo_path": "solo", "mr_id": "1"}
        )


async def test_context_actions_require_retrieval_provider(registry: ActionRegistry) -> None:
    """Web mode has no retrieval provider — a tailored ActionError, not
    a KeyError."""
    ctx = _ctx({})
    for action, args in (
        ("context.add", {"doc_id": "d", "title": "t", "body": "b"}),
        ("context.search", {"query": "hi"}),
    ):
        with pytest.raises(ActionError, match="hosted context store"):
            await registry.get(action).fn(ctx, args)


async def test_context_add_validation_and_search() -> None:
    from unittest.mock import AsyncMock

    from d3bs.core.workflow.builtin_actions import context_add, context_search

    fake = AsyncMock()
    fake.add = AsyncMock(return_value={"created": True, "embedded": False})
    fake.search = AsyncMock(
        return_value={
            "results": [{"doc_id": "d", "title": "t", "snippet": "…", "rank": 0.5}],
            "mode": "lexical",
        }
    )
    ctx = _ctx({"retrieval": fake})
    with pytest.raises(ActionError, match="doc_id is required"):
        await context_add(ctx, {"title": "t", "body": "b"})
    with pytest.raises(ActionError, match="body is required"):
        await context_add(ctx, {"doc_id": "d", "title": "t"})
    with pytest.raises(ActionError, match="exceeds"):
        await context_add(ctx, {"doc_id": "d", "title": "t", "body": "x" * 300_000})
    assert await context_add(ctx, {"doc_id": "d", "title": "t", "body": "b"}) == {
        "doc_id": "d", "created": True, "embedded": False
    }
    with pytest.raises(ActionError, match="query is required"):
        await context_search(ctx, {})
    with pytest.raises(ActionError, match="limit must be"):
        await context_search(ctx, {"query": "x", "limit": 99})
    out = await context_search(ctx, {"query": "hello"})
    assert out["count"] == 1 and out["results"][0]["doc_id"] == "d"
    assert out["mode"] == "lexical"
