"""The d3bs-runtime MCP server — export mode's deterministic sidecar.

Exposes three tool families to whatever harness launches it over stdio:

1. **Action wrappers** — thin shims over the existing ActionRegistry
   (the same deterministic verbs the engine uses); "LLM decides,
   orchestrator acts" survives inside foreign harnesses because the
   side effects happen HERE, in deterministic code.
2. **`validate_output`** — toolcore's recorder validation, byte-exact
   bounce text, so exported agents keep the same structured-output
   contract (and retry distribution) as engine-run agents.
3. **The checkpoint protocol** — `checkpoint_init` / `checkpoint_node`
   / `checkpoint_read` over `.d3bs-run.json` (see `state.py`).

Providers come from the lenient config (a GitHub-only environment
works); a missing provider fails the individual tool call with the
existing ActionError text, never the server. This module must stay free
of `claude_agent_sdk` — the pack is vendor-neutral by construction.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager, suppress
from functools import wraps
from pathlib import Path
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from ..core.config import DevflowConfig
from ..core.toolcore import (
    TOOL_MODELS,
    payload_text,
    short_tool_name,
    validate_tool_args,
)
from ..core.workflow.actions import (
    ActionContext,
    ActionError,
    ActionEscalation,
    ActionRegistry,
    ProviderRouter,
)
from ..core.workflow.builtin_actions import register_builtin_actions
from .host_workspace import HostWorkspace
from .state import RunStateFile, StateError

_log = logging.getLogger(__name__)

_SHORT_TO_FULL = {short_tool_name(full): full for full in TOOL_MODELS}

_INSTRUCTIONS = (
    "d3bs-runtime is the deterministic sidecar for an exported d3bs "
    "workflow pack: it performs the side effects (repo/ticket actions, git "
    "operations), validates structured agent output, and keeps the "
    "checkpoint state. The pack's runbook.md tells you exactly when to "
    "call what — follow it. Start every run with checkpoint_init; record "
    "every node result with checkpoint_node; consult checkpoint_read for "
    "any $nodes.* or $trigger.* value."
)


def _tool_errors[F: Callable[..., Coroutine[Any, Any, Any]]](fn: F) -> F:
    """Every tool body funnels errors through ToolError.

    mcp masks unhandled exceptions as 'Error executing tool X' with the
    cause hidden — this wrapper preserves the message for the errors the
    engine's contract already means the model to see (ActionError /
    ActionEscalation / StateError). Anything else is an unmodelled
    internal failure: only its type name reaches the model — the model is
    an untrusted party across this boundary in export mode, and a raw
    exception message can leak host paths, stack detail, or provider
    response bodies. The full detail is logged server-side instead.
    """

    @wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return await fn(*args, **kwargs)
        except ToolError:
            raise
        except (ActionError, ActionEscalation, StateError) as e:
            raise ToolError(str(e)) from e
        except Exception as e:
            _log.exception("tool %s raised an unmodelled exception", fn.__name__)
            raise ToolError(f"internal error: {type(e).__name__}") from e

    return wrapper  # type: ignore[return-value]


def build_server(
    *,
    config: DevflowConfig | None = None,
    providers: dict[str, Any] | None = None,
    state: RunStateFile | None = None,
    registry: ActionRegistry | None = None,
    workspace_root: str | Path | None = None,
    log_level: str = "ERROR",
) -> MCPServer:
    """Assemble the sidecar. Every piece is injectable for tests.

    ``workspace_root`` pins the one subtree every ``workspace=<path>``
    tool argument is allowed to resolve into (C1) — defaults to the
    launch cwd, which is also where the pack's README tells the harness
    to run from.
    """
    root = (
        Path(workspace_root).expanduser().resolve()
        if workspace_root is not None
        else Path.cwd().resolve()
    )
    if config is None:
        from ..workflow_runtime import resolve_config_lenient

        config = resolve_config_lenient()
    if providers is None:
        from ..workflow_runtime import build_providers

        providers = build_providers(config)
    if registry is None:
        registry = ActionRegistry()
        register_builtin_actions(registry)
    if state is None:
        state = RunStateFile()
    router = ProviderRouter(providers, config)

    @asynccontextmanager
    async def _lifespan(_server: MCPServer) -> AsyncIterator[None]:
        try:
            yield
        finally:
            for client in providers.values():
                aclose = getattr(client, "aclose", None)
                if aclose is not None:
                    with suppress(Exception):  # best-effort shutdown
                        await aclose()

    server = MCPServer(
        name="d3bs",
        instructions=_INSTRUCTIONS,
        log_level=log_level,  # type: ignore[arg-type]
        lifespan=_lifespan,
    )

    def _ctx(action_name: str, workspace: HostWorkspace | None = None) -> ActionContext:
        def _no_sandbox() -> Any:
            raise ActionError(
                "export runtime has no sandbox; the harness working copy is "
                "your workspace — pass workspace=<path> to git_*/push tools"
            )

        return ActionContext(
            run_id=state.current_run_id() or "export-adhoc",
            node_id=action_name,
            config=config,
            providers=providers,
            router=router,
            workspace=workspace,
            sandbox_factory=_no_sandbox,
            state={},
            log=_log,
        )

    async def _run(action: str, args: dict[str, Any], workspace: str | None = None) -> dict[str, Any]:
        ws = None
        if workspace:
            try:
                ws = HostWorkspace(Path(workspace), root=root)
            except ValueError as e:
                # HostWorkspace's own validation (missing dir / outside the
                # pinned root) is a clear, model-actionable error, not an
                # internal failure — surface it via the ActionError path so
                # _tool_errors keeps the message instead of genericizing it.
                raise ActionError(str(e)) from e
        result = await registry.execute(action, _ctx(action, ws), args)
        return result

    # ------------------------------------------------------------------
    #  validate_output + checkpoint protocol
    # ------------------------------------------------------------------

    @server.tool(
        name="validate_output",
        description=(
            "Validate a structured agent output against its d3bs recorder "
            "schema. `tool` is the recorder name from the agent card (e.g. "
            "record_ci_diagnosis). Repeat until it answers Valid, then "
            "persist with checkpoint_node."
        ),
    )
    @_tool_errors
    async def validate_output(tool: str, args: dict[str, Any]) -> str:
        full = _SHORT_TO_FULL.get(short_tool_name(tool))
        if full is None:
            raise ToolError(
                f"unknown recorder {tool!r}; valid: {sorted(_SHORT_TO_FULL)}"
            )
        result = validate_tool_args(TOOL_MODELS[full], args)
        if isinstance(result, dict):
            return payload_text(result)  # the byte-exact bounce text
        return (
            f"Valid {short_tool_name(full)} output. "
            "Persist it with checkpoint_node."
        )

    @server.tool(
        name="checkpoint_init",
        description=(
            "Start (or resume) the exported run. Call once at the beginning "
            "with the workflow name, the run inputs, and the runbook's "
            "limits. Returns the full run state — if a previous session was "
            "interrupted, this is your resume point. With a workflow graph "
            "loaded (--workflow), also validates the workflow name and "
            "every required input, and the response's `eligible` field "
            "names the node(s) you may record next."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def checkpoint_init(
        workflow: str,
        inputs: dict[str, Any] | None = None,
        limits: dict[str, Any] | None = None,
        fresh: bool = False,
    ) -> dict[str, Any]:
        return await state.init(workflow, inputs=inputs, limits=limits, fresh=fresh)

    @server.tool(
        name="checkpoint_node",
        description=(
            "Record one node's result (status: ok|failed|escalated, plus its "
            "outputs). With a workflow graph loaded (--workflow): an "
            "out-of-order record is refused with the eligible node(s) named "
            "in the error; the response's `next`/`eligible` fields tell you "
            "what fires next — do exactly that, don't re-derive routing "
            "yourself; a terminal sentinel is detected automatically (you "
            "do not need to pass run_status for it) and you are done; once "
            "the execution budget is exhausted the ONLY accepted record is "
            "one with run_status='escalated' — do that and report to the "
            "user. Without a workflow graph, pass run_status "
            "(done|failed|escalated) yourself when a routing rule reaches a "
            "terminal sentinel, and heed any budget warning in the response."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def checkpoint_node(
        node_id: str,
        status: str,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        run_status: str | None = None,
    ) -> dict[str, Any]:
        return await state.record_node(
            node_id, status, outputs=outputs, error=error, run_status=run_status
        )

    @server.tool(
        name="checkpoint_read",
        description=(
            "Read the full run state: trigger inputs, every recorded node "
            "($nodes.* — a node not listed is 'pending'), counts, status."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def checkpoint_read() -> dict[str, Any]:
        return await state.read()

    @server.tool(
        name="checkpoint_next",
        description=(
            "Poll the current routing view WITHOUT recording anything: "
            "{status, eligible, last_node, budget}. Use this after resuming "
            "an interrupted session, or whenever you are unsure what to do "
            "next — `eligible` names exactly which node(s) checkpoint_node "
            "will currently accept."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def checkpoint_next() -> dict[str, Any]:
        return await state.frontier()

    # ------------------------------------------------------------------
    #  Curated action wrappers (thin shims; logic lives in builtin_actions)
    # ------------------------------------------------------------------

    @server.tool(
        name="repo_check_mr",
        description=(
            "Check an MR/PR's aggregate state (mr_state, ci_status, "
            "has_conflicts, approved, behind_count) — provider-routed by "
            "repo_host (GitHub or GitLab)."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def repo_check_mr(
        repo_host: str, repo_path: str, mr_id: str, default_branch: str = "main"
    ) -> dict[str, Any]:
        return await _run(
            "repo.check_mr",
            {"repo_host": repo_host, "repo_path": repo_path, "mr_id": mr_id,
             "default_branch": default_branch},
        )

    @server.tool(
        name="repo_post_mr_comment",
        description="Post a comment on an MR/PR (provider-routed by repo_host).",
        structured_output=True,
    )
    @_tool_errors
    async def repo_post_mr_comment(
        repo_host: str, repo_path: str, mr_id: str, body: str,
        default_branch: str = "main",
    ) -> dict[str, Any]:
        return await _run(
            "repo.post_mr_comment",
            {"repo_host": repo_host, "repo_path": repo_path, "mr_id": mr_id,
             "body": body, "default_branch": default_branch},
        )

    @server.tool(name="jira_fetch_ticket",
                 description="Fetch a Jira ticket as structured JSON.",
                 structured_output=True)
    @_tool_errors
    async def jira_fetch_ticket(ticket_id: str) -> dict[str, Any]:
        return await _run("jira.fetch_ticket", {"ticket_id": ticket_id})

    @server.tool(name="jira_post_comment",
                 description="Post a comment on a Jira ticket.",
                 structured_output=True)
    @_tool_errors
    async def jira_post_comment(ticket_id: str, body: str) -> dict[str, Any]:
        return await _run("jira.post_comment", {"ticket_id": ticket_id, "body": body})

    @server.tool(name="jira_link_mr",
                 description="Post the opened-MR link-back comment on the ticket.",
                 structured_output=True)
    @_tool_errors
    async def jira_link_mr(
        ticket_id: str, mr_url: str, draft: bool = False
    ) -> dict[str, Any]:
        return await _run(
            "jira.link_mr", {"ticket_id": ticket_id, "mr_url": mr_url, "draft": draft}
        )

    @server.tool(
        name="git_create_branch",
        description="Create + switch to a branch in the given workspace directory.",
        structured_output=True,
    )
    @_tool_errors
    async def git_create_branch(workspace: str, branch: str) -> dict[str, Any]:
        return await _run("git.create_branch", {"branch": branch}, workspace=workspace)

    @server.tool(
        name="git_commit_all",
        description=(
            "git add -A + commit in the workspace with the exported run's "
            "D3bs-Run-Id trailer. Idempotent: a clean tree with the trailer "
            "already committed reports already_committed."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def git_commit_all(workspace: str, message: str) -> dict[str, Any]:
        return await _run("git.commit_all", {"message": message}, workspace=workspace)

    @server.tool(
        name="gitlab_push_branch",
        description="Push a branch from the workspace to GitLab (PAT via header).",
        structured_output=True,
    )
    @_tool_errors
    async def gitlab_push_branch(
        workspace: str, repo_host: str, repo_path: str, branch: str,
        default_branch: str = "main",
    ) -> dict[str, Any]:
        return await _run(
            "gitlab.push_branch",
            {"repo_host": repo_host, "repo_path": repo_path, "branch": branch,
             "default_branch": default_branch},
            workspace=workspace,
        )

    @server.tool(
        name="gitlab_create_mr",
        description="Open a GitLab merge request (forces the d3bs label).",
        structured_output=True,
    )
    @_tool_errors
    async def gitlab_create_mr(
        repo_host: str, repo_path: str, source_branch: str, title: str, body: str,
        target_branch: str | None = None, draft: bool = False,
        labels: list[str] | None = None, default_branch: str = "main",
    ) -> dict[str, Any]:
        args: dict[str, Any] = {
            "repo_host": repo_host, "repo_path": repo_path,
            "source_branch": source_branch, "title": title, "body": body,
            "draft": draft, "default_branch": default_branch,
        }
        if target_branch is not None:
            args["target_branch"] = target_branch
        if labels is not None:
            args["labels"] = labels
        return await _run("gitlab.create_mr", args)

    @server.tool(
        name="http_fetch",
        description=(
            "http.fetch: GET/HEAD a URL (RETRY_SAFE — safe to retry). Every "
            "hop (initial url + each redirect) is checked against the "
            "sidecar's egress policy; the response body is capped and "
            "Set-Cookie/Authorization/Proxy-Authorization headers are "
            "scrubbed before you see them."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def http_fetch(
        url: str,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
        ok_statuses: list[int] | None = None,
        expect_json: bool = False,
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"url": url, "method": method, "expect_json": expect_json}
        if headers is not None:
            args["headers"] = headers
        if params is not None:
            args["params"] = params
        if timeout_seconds is not None:
            args["timeout_seconds"] = timeout_seconds
        if max_bytes is not None:
            args["max_bytes"] = max_bytes
        if ok_statuses is not None:
            args["ok_statuses"] = ok_statuses
        return await _run("http.fetch", args)

    @server.tool(
        name="http_request",
        description=(
            "http.request: any method (GET/HEAD/POST/PUT/PATCH/DELETE) — "
            "NEVER_RERUN, so a failed call is NOT safe to retry as-is (no "
            "generic dedup key exists for an arbitrary URL). Same egress "
            "policy, response cap, and header scrub as http_fetch. Pass "
            "`json` or `body`, never both."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def http_request(
        url: str,
        method: str,
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        json: dict[str, Any] | list[Any] | None = None,
        body: str | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
        ok_statuses: list[int] | None = None,
        expect_json: bool = False,
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"url": url, "method": method, "expect_json": expect_json}
        if headers is not None:
            args["headers"] = headers
        if params is not None:
            args["params"] = params
        if json is not None:
            args["json"] = json
        if body is not None:
            args["body"] = body
        if timeout_seconds is not None:
            args["timeout_seconds"] = timeout_seconds
        if max_bytes is not None:
            args["max_bytes"] = max_bytes
        if ok_statuses is not None:
            args["ok_statuses"] = ok_statuses
        return await _run("http.request", args)

    @server.tool(
        name="shell_run",
        description=(
            "shell.run: run argv (a list — never a shell string) in the "
            "workspace, REPLAY_SAFE at the workspace-lifetime level only "
            "(see git_commit_all's caution: it is not safe to retry within "
            "one live execution if the command itself has side effects). "
            "`cwd` is relative to the workspace; a fixed env-name denylist "
            "(PATH/HOME/SHELL/D3BS_*/LD_*/DYLD_*) can never be overridden."
        ),
        structured_output=True,
    )
    @_tool_errors
    async def shell_run(
        workspace: str,
        argv: list[str],
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout_seconds: float | None = None,
        max_output_bytes: int | None = None,
        fail_on_nonzero: bool = True,
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"argv": argv, "fail_on_nonzero": fail_on_nonzero}
        if cwd is not None:
            args["cwd"] = cwd
        if env is not None:
            args["env"] = env
        if timeout_seconds is not None:
            args["timeout_seconds"] = timeout_seconds
        if max_output_bytes is not None:
            args["max_output_bytes"] = max_output_bytes
        return await _run("shell.run", args, workspace=workspace)

    # NOTE: mcp.call has no sidecar wrapper — an MCP sidecar calling other
    # MCP servers on behalf of a foreign harness (proxying a second hop of
    # opaque, operator-configured tool calls through export mode) is out
    # of scope; export/runbook.py's non-curated branch tells the harness
    # so explicitly (see `_action_node`'s `mcp.call`-specific message).

    # NOTE: there used to be a `run_action` escape hatch here that ran any
    # registered d3bs action by name with raw, model-supplied args. It was
    # removed (C1): it forwarded unvalidated args straight to the
    # registry, which is how an attacker-controlled `run_id` reached
    # git_commit_all's shell string. Every action a pack legitimately
    # needs is one of the curated tools above; anything else is not
    # reachable from export mode (see export/runbook.py's non-curated
    # branch, which tells the harness so explicitly instead of routing
    # through an escape hatch).

    return server
