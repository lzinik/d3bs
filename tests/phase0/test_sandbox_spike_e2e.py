"""Phase 0 — FULL end-to-end spike (Docker + Claude Agent SDK + hook).

This is THE load-bearing test of the d3bs design. If it passes, the
"agent is unaware it's in Docker" UX works and the design ships as-is.
If it fails, we refactor to explicit `SandboxBash` custom tool before
starting Phase 1.

The test:
  1. Starts a DockerSandbox
  2. Seeds the workspace with a file whose contents are a secret phrase
  3. Runs `claude_agent_sdk.query()` with the Bash-redirect hook installed
  4. Asks the agent to do two things:
       a. Run `hostname` (which, if redirection works, returns the CONTAINER
          hostname — different from the host's)
       b. Read the seeded file and report the secret phrase
  5. Asserts:
       - the agent's reply contains the container hostname
       - the agent's reply contains the secret phrase
       - the hook actually fired (hostname != host's)

Why this proves the design:
  - If Bash redirection works, the agent reads the container's hostname.
  - If the 1:1 bind mount works, the native `Read` tool sees a file that
    was written from the host (no hook needed for file tools).

This test consumes Claude API tokens. It is gated behind:
  D3BS_E2E=1 pytest tests/phase0/test_sandbox_spike_e2e.py -v -s
"""

from __future__ import annotations

import os
import socket
from pathlib import Path

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = [pytest.mark.requires_claude_sdk, pytest.mark.skipif(
    os.environ.get("D3BS_E2E") != "1",
    reason="E2E spike is opt-in via D3BS_E2E=1 (consumes Claude tokens)",
)]


# Imports only attempted when the test will actually run.
from claude_agent_sdk import (  # noqa: E402
    AssistantMessage,
    ClaudeAgentOptions,
    HookMatcher,
    ResultMessage,
    TextBlock,
    query,
)

from d3bs.core.hooks import (  # noqa: E402
    guard_file_tools_to_workspace,
    route_bash_to_sandbox,
)
from d3bs.core.sandbox.docker import DockerSandbox  # noqa: E402

SECRET_PHRASE = "peregrine-falcon-2027"


async def test_full_sandbox_redirect_spike() -> None:
    # python:3.12-slim has no git baked in, and start() always runs
    # _ensure_git(). H14's --cap-drop ALL (always applied) breaks apt-get's
    # runtime git install even with network access (see
    # DockerSandbox._ensure_git's docstring), so this spike — which doesn't
    # otherwise need git — uses the bundled image that has it preinstalled.
    sandbox = DockerSandbox(image="d3bs-sandbox:latest")
    try:
        await sandbox.start()

        # Seed a file from the host — agent will read it from the container.
        seed_path = Path(sandbox.workspace_path()) / "SECRET.txt"
        seed_path.write_text(f"The secret phrase is: {SECRET_PHRASE}\n")

        # Agent's view: "you are in a repo at $workspace".
        system_prompt = (
            "You are an assistant running inside a sandboxed developer "
            "workflow. Your working directory is "
            f"{sandbox.workspace_path()}. Keep replies terse."
        )

        options = ClaudeAgentOptions(
            system_prompt=system_prompt,
            allowed_tools=["Bash", "Read"],
            permission_mode="bypassPermissions",
            cwd=sandbox.workspace_path(),
            model="claude-haiku-4-5-20251001",  # cheap+fast — the spike is about hooks, not model
            max_turns=8,
            hooks={
                "PreToolUse": [
                    HookMatcher(
                        matcher="Bash",
                        hooks=[route_bash_to_sandbox(sandbox)],
                    ),
                    HookMatcher(
                        matcher="Read|Write|Edit|Glob|Grep",
                        hooks=[guard_file_tools_to_workspace(sandbox)],
                    ),
                ],
            },
        )

        prompt = (
            "Do exactly two things and report the results back to me:\n"
            "1. Run the shell command `hostname` and tell me what it prints.\n"
            f"2. Read the file SECRET.txt in the current directory ({sandbox.workspace_path()}) "
            "and tell me the secret phrase.\n"
            "Give a concise answer like: 'hostname: <X>, secret: <Y>'."
        )

        all_text = []
        result_message: ResultMessage | None = None
        async for msg in query(prompt=prompt, options=options):
            if isinstance(msg, AssistantMessage):
                for block in msg.content:
                    if isinstance(block, TextBlock):
                        all_text.append(block.text)
            elif isinstance(msg, ResultMessage):
                result_message = msg

        full_reply = "\n".join(all_text)
        print(f"\n---- agent reply ----\n{full_reply}\n---------------------")

        # Sanity: the session actually completed.
        assert result_message is not None, "No ResultMessage received"
        assert not result_message.is_error, f"Agent errored: {result_message}"

        # 1. Bash was redirected into the container — hostname != host's.
        host_hostname = socket.gethostname()
        assert host_hostname not in full_reply, (
            f"Host hostname {host_hostname!r} leaked into reply — "
            "Bash was NOT redirected into sandbox."
        )
        # Container hostname = docker short-id (first 12 hex chars of container_id).
        assert sandbox.container_id is not None
        short_cid = sandbox.container_id[:12]
        assert short_cid in full_reply, (
            f"Container short-id {short_cid!r} not found in reply — "
            "cannot confirm Bash ran inside the container."
        )

        # 2. Native Read tool worked via bind mount (no hook rewrite needed).
        assert SECRET_PHRASE in full_reply, (
            f"Secret {SECRET_PHRASE!r} missing from reply — "
            "native Read tool did not see the bind-mounted file."
        )

    finally:
        await sandbox.destroy()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
