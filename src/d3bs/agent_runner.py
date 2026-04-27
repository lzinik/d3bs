"""Run a single built-in agent outside the full pipeline.

This is the reuse layer that both the CLI (`d3bs agent run`) and the
daemon worker call. It handles:

  1. **Parameter auto-resolution** — each agent needs different inputs
     (ticket data, workspace path, upstream stage outputs). Instead of
     making the caller assemble them, `run_agent()` walks a resolution
     chain: fetch the ticket from Jira, run prerequisite agents, start a
     sandbox, clone the repo — whatever the target agent needs.

  2. **Short-circuit via `json_overrides`** — any key already present in
     the overrides dict skips the resolution step for that key. This is
     the manual-input path (`d3bs agent run ticket_reader --json '...'`).

  3. **Lifecycle** — sandbox + provider clients are started/stopped in a
     try/finally so nothing leaks, even on LLM errors.

The function returns the agent's structured `capture.outputs` dict (the
same shape that a pipeline stage produces).
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any

from .core.agent_loader import AgentSpec, load_agent
from .core.config import ConfigError, DevflowConfig
from .core.pipeline import StageResult, StageSpec
from .core.providers import RepoRef, Ticket
from .core.providers.gitlab import GitLabClient
from .core.providers.jira import JiraClient
from .core.runners.validator import make_validator_runner
from .core.sandbox.docker import DockerSandbox
from .core.stage_runner import DefaultStageRunner

_log = logging.getLogger(__name__)


def _progress(msg: str) -> None:
    """Emit a short progress line to stderr.

    Kept on stderr so `d3bs agent run ... | jq` still works — stdout
    remains machine-readable JSON.
    """
    print(f"→ {msg}", file=sys.stderr, flush=True)


def _summary_for(agent_name: str, outputs: dict[str, Any]) -> str:
    """Build a one-line human-readable summary of an agent's result."""
    if agent_name == "ticket_reader":
        n_crit = len(outputs.get("acceptance_criteria", []) or [])
        n_ent = len(outputs.get("entities", []) or [])
        needs_human = outputs.get("requires_human", False)
        tag = " [needs_human]" if needs_human else ""
        return (
            f"ticket_reader: {n_crit} criterion(s), {n_ent} entity(ies){tag}"
        )
    if agent_name == "context_gatherer":
        n_files = len(outputs.get("relevant_files", []) or [])
        n_in = len(outputs.get("in_scope", []) or [])
        n_out = len(outputs.get("out_of_scope", []) or [])
        n_enriched = len(outputs.get("enriched_description", "") or "")
        needs_human = outputs.get("requires_human", False)
        tag = " [needs_human]" if needs_human else ""
        return (
            f"context_gatherer: {n_files} file(s), "
            f"in_scope={n_in}, out_of_scope={n_out}, "
            f"enriched={n_enriched} chars{tag}"
        )
    if agent_name == "implementer":
        passed = outputs.get("passed")
        status = "tests-green" if passed else ("tests-red" if passed is False else "done")
        return f"implementer: {status}"
    if agent_name == "mr_author":
        title = outputs.get("title", "")
        draft = " [draft]" if outputs.get("draft") else ""
        return f"mr_author: {title[:60]!r}{draft}"
    if agent_name == "comment_handler":
        decisions = outputs.get("decisions", []) or []
        by_class: dict[str, int] = {}
        for d in decisions:
            k = d.get("classification", "?")
            by_class[k] = by_class.get(k, 0) + 1
        parts = [f"{c}={n}" for c, n in sorted(by_class.items())]
        return f"comment_handler: {len(decisions)} decision(s) ({', '.join(parts) or '—'})"
    # Fallback
    keys = list(outputs.keys())[:4]
    return f"{agent_name}: {', '.join(keys) or '(no outputs)'}"


# ---------------------------------------------------------------------------
#  Resolution steps
# ---------------------------------------------------------------------------
# Each step is an async function that takes a mutable `resolved` dict and
# populates a key if it's missing. Steps are declared per-agent in
# _RESOLUTION_CHAINS below.


async def _resolve_ticket(
    resolved: dict[str, Any],
    *,
    config: DevflowConfig,
    ticket_id: str | None,
    **_kw: Any,
) -> None:
    """Fetch the ticket from Jira and store it as `resolved["ticket"]`."""
    if "ticket" in resolved:
        return
    if ticket_id is None:
        raise ConfigError(
            "Agent requires a ticket but no --ticket was given and "
            "'ticket' is not in --json overrides."
        )
    jira_cfg = config.providers.get("jira")
    if jira_cfg is None:
        raise ConfigError("No Jira provider configured.")
    jira = JiraClient(jira_cfg)
    try:
        resolved["ticket"] = await jira.fetch(ticket_id)
    finally:
        await jira.aclose()


async def _resolve_ticket_summary(
    resolved: dict[str, Any],
    *,
    config: DevflowConfig,
    **kw: Any,
) -> None:
    """Run ticket_reader to produce the ticket summary."""
    if "ticket_summary" in resolved:
        return
    # Ensure we have a ticket first.
    await _resolve_ticket(resolved, config=config, **kw)
    # Run ticket_reader as a sub-invocation.
    result = await _run_single_agent(
        "ticket_reader",
        parameters={"ticket": resolved["ticket"]},
        config=config,
        sandbox=None,
    )
    resolved["ticket_summary"] = result


async def _resolve_sandbox_and_workspace(
    resolved: dict[str, Any],
    *,
    config: DevflowConfig,
    repo: RepoRef | None,
    local_workspace: Path | None = None,
    readonly_workspace: bool = True,
    **_kw: Any,
) -> None:
    """Start a sandbox and make the repo available inside it.

    Two modes:
      - **Clone mode** (default): clone from GitLab into a fresh scratch dir.
      - **Local mode** (`local_workspace` given): bind-mount the user's
        existing working copy into the sandbox. No network, no copy.
        Defaults to read-only for safety (`readonly_workspace=True`).
    """
    if "workspace" in resolved and "_sandbox" in resolved:
        return

    # Local mode — skip the clone entirely.
    if local_workspace is not None:
        sandbox = DockerSandbox(
            image=config.sandbox.image,
            image_digest=config.sandbox.image_digest,
            run_root=config.sandbox.run_root,
            memory_limit=config.sandbox.memory_limit,
            cpu_limit=config.sandbox.cpu_limit,
            pids_limit=config.sandbox.pids_limit,
            network_mode=config.sandbox.network_mode,
            external_workspace=local_workspace,
            external_readonly=readonly_workspace,
        )
        await sandbox.start()
        resolved["workspace"] = sandbox.workspace_path()
        resolved["_sandbox"] = sandbox
        return

    # Clone mode — default for tier-3 solves.
    if repo is None:
        raise ConfigError(
            "Agent requires a repo (sandbox + clone) but no --repo was given."
        )
    gitlab_cfg = config.providers.get("gitlab")
    if gitlab_cfg is None:
        raise ConfigError("No GitLab provider configured.")
    gitlab = GitLabClient(gitlab_cfg)
    try:
        sandbox = DockerSandbox(
            image=config.sandbox.image,
            image_digest=config.sandbox.image_digest,
            run_root=config.sandbox.run_root,
            memory_limit=config.sandbox.memory_limit,
            cpu_limit=config.sandbox.cpu_limit,
            pids_limit=config.sandbox.pids_limit,
            network_mode=config.sandbox.network_mode,
        )
        await sandbox.start()
        await gitlab.clone(repo, dest=Path(sandbox.workspace_path()))
        resolved["workspace"] = sandbox.workspace_path()
        resolved["_sandbox"] = sandbox
        resolved["_gitlab"] = gitlab  # keep alive for lifecycle
    except Exception:
        await gitlab.aclose()
        raise


async def _resolve_context(
    resolved: dict[str, Any],
    *,
    config: DevflowConfig,
    **kw: Any,
) -> None:
    """Run context_gatherer to produce the code context."""
    if "context" in resolved:
        return
    await _resolve_ticket_summary(resolved, config=config, **kw)
    await _resolve_sandbox_and_workspace(resolved, config=config, **kw)
    result = await _run_single_agent(
        "context_gatherer",
        parameters={
            "ticket_summary": resolved["ticket_summary"],
            "workspace": resolved["workspace"],
        },
        config=config,
        sandbox=resolved.get("_sandbox"),
    )
    resolved["context"] = result


async def _resolve_diff_and_validation(
    resolved: dict[str, Any],
    *,
    config: DevflowConfig,
    repo: RepoRef | None,
    mr_id: str | None,
    **_kw: Any,
) -> None:
    """Fetch the MR diff from GitLab for mr_author."""
    if "diff" in resolved and "validation" in resolved:
        return
    if mr_id is None:
        raise ConfigError(
            "mr_author requires --mr but none was given and "
            "'diff' is not in --json overrides."
        )
    if repo is None:
        raise ConfigError("mr_author requires --repo.")
    gitlab_cfg = config.providers.get("gitlab")
    if gitlab_cfg is None:
        raise ConfigError("No GitLab provider configured.")
    gitlab = GitLabClient(gitlab_cfg)
    try:
        # Fetch MR details to get the source branch, then diff.
        client = gitlab._get_client()
        from urllib.parse import quote

        project_path = quote(repo.full_path, safe="")
        from .core.http_retry import request_with_retry

        resp = await request_with_retry(
            lambda: client.get(
                f"/api/v4/projects/{project_path}/merge_requests/{mr_id}/changes"
            ),
            label=f"gitlab mr_changes {mr_id}",
        )
        resp.raise_for_status()
        data = resp.json()
        # Build a unified diff from the changes array.
        changes = data.get("changes", [])
        diff_lines: list[str] = []
        for change in changes:
            diff_lines.append(change.get("diff", ""))
        resolved.setdefault("diff", "\n".join(diff_lines))
        resolved.setdefault("validation", {"passed": True})
        # Also resolve ticket if the MR references one.
        if "ticket" not in resolved:
            title = data.get("title", "")
            resolved["ticket"] = Ticket(
                id=mr_id,
                title=title,
                body=data.get("description", ""),
                url=data.get("web_url"),
            )
    finally:
        await gitlab.aclose()


# ---------------------------------------------------------------------------
#  Resolution chains per agent
# ---------------------------------------------------------------------------

# Each chain is an ordered list of resolution steps. The runner calls each
# step in order; steps are idempotent (they check `if key in resolved: return`
# before doing work).
_RESOLUTION_CHAINS: dict[str, list] = {
    "ticket_reader": [_resolve_ticket],
    "context_gatherer": [_resolve_ticket_summary, _resolve_sandbox_and_workspace],
    "implementer": [_resolve_context],  # context resolution chain includes ticket + sandbox
    "mr_author": [_resolve_diff_and_validation],
}


# ---------------------------------------------------------------------------
#  Core runner
# ---------------------------------------------------------------------------


async def _run_single_agent(
    agent_name: str,
    *,
    parameters: dict[str, Any],
    config: DevflowConfig,
    sandbox: Any | None,
) -> dict[str, Any]:
    """Low-level: run one agent with pre-resolved parameters. No lifecycle."""
    _progress(f"{agent_name}: starting…")
    known_secrets = [
        p.auth.token or p.auth.password
        for p in config.providers.values()
        if p.auth.token or p.auth.password
    ]
    spec = load_agent(agent_name, parameters=parameters)
    stage = StageSpec(id=agent_name, agent=agent_name)
    runner = DefaultStageRunner(
        default_model=config.default_model,
        known_secrets=known_secrets,
    )
    result = await runner(stage, spec, inputs=parameters, sandbox=sandbox)
    if result.status == "escalated":
        _log.warning("Agent %s escalated: %s", agent_name, result.error)
        _progress(f"{agent_name}: ⚠ escalated — {result.error}")
    elif result.status == "failed":
        _log.error("Agent %s failed: %s", agent_name, result.error)
        _progress(f"{agent_name}: ✗ failed — {result.error}")
    else:
        _progress(_summary_for(agent_name, result.outputs))
    return result.outputs


async def run_agent(
    agent_name: str,
    *,
    config: DevflowConfig,
    ticket_id: str | None = None,
    mr_id: str | None = None,
    repo: RepoRef | None = None,
    json_overrides: dict[str, Any] | None = None,
    include_assistant_text: bool = False,
    local_workspace: Path | None = None,
    readonly_workspace: bool = True,
) -> dict[str, Any]:
    """Run a single built-in agent with auto-resolved parameters.

    Returns the agent's structured outputs dict (same shape as a pipeline
    stage's `StageResult.outputs`).
    """
    from .agents import BUILTIN_AGENTS

    if agent_name not in BUILTIN_AGENTS:
        raise ConfigError(
            f"Unknown agent {agent_name!r}. "
            f"Available: {sorted(BUILTIN_AGENTS)}"
        )

    chain = _RESOLUTION_CHAINS.get(agent_name)
    if chain is None:
        raise ConfigError(
            f"Agent {agent_name!r} has no resolution chain defined in "
            "agent_runner. Add one to _RESOLUTION_CHAINS."
        )

    # Start with any manual overrides.
    resolved: dict[str, Any] = dict(json_overrides or {})
    sandbox = None
    try:
        # Walk the resolution chain.
        for step in chain:
            await step(
                resolved,
                config=config,
                ticket_id=ticket_id,
                mr_id=mr_id,
                repo=repo,
                local_workspace=local_workspace,
                readonly_workspace=readonly_workspace,
            )

        sandbox = resolved.pop("_sandbox", None)
        # Remove internal keys the agent shouldn't see.
        resolved.pop("_gitlab", None)

        return await _run_single_agent(
            agent_name,
            parameters=resolved,
            config=config,
            sandbox=sandbox,
        )
    finally:
        # Clean up sandbox if we started one.
        if sandbox is not None:
            await sandbox.destroy()
        # Close any lingering gitlab client.
        gl = resolved.get("_gitlab")
        if gl is not None:
            await gl.aclose()


__all__ = ["run_agent"]
