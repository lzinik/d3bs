"""PreToolUse / PostToolUse hooks used by agent runs.

The central trick for the Phase 0 spike is `route_bash_to_sandbox`:
a PreToolUse hook factory that returns a hook closing over the active
`Sandbox` and rewrites every `Bash` tool invocation to a
`docker exec -w <workspace> <cid> sh -c <original-command>` — *before* the
SDK's CLI actually runs it. The SDK merges `hookSpecificOutput.updatedInput`
into the tool input, so the rewritten command is what gets executed.

Read/Write/Edit/Glob/Grep are NOT redirected. The 1:1 bind mount in
`DockerSandbox` means the workspace path resolves to the same filesystem
on both host and in the container, so native tools Just Work. We only
DENY those tools when they target paths outside the workspace — the
`guard_file_tools_to_workspace` hook enforces that perimeter.
"""

from __future__ import annotations

import os
import shlex
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from .sandbox import Sandbox

# A PreToolUse hook returns a HookJSONOutput dict. The part we care about
# is `hookSpecificOutput`, which for PreToolUse can carry:
#   - permissionDecision: "allow" | "deny" | "ask"
#   - permissionDecisionReason: str
#   - updatedInput: dict  (merged into tool_input)
HookOutput = dict[str, Any]
PreToolUseHook = Callable[[dict[str, Any], str, Any], Awaitable[HookOutput]]

# Tool names that read/write the filesystem through the Claude Code CLI.
# These are safe to run on the host when targeting a workspace path that
# is bind-mounted into the sandbox.
FILE_TOOL_NAMES = frozenset({"Read", "Write", "Edit", "MultiEdit", "Glob", "Grep"})


def route_bash_to_sandbox(sandbox: Sandbox) -> PreToolUseHook:
    """Return a PreToolUse hook that rewrites Bash commands into `docker exec`.

    The hook is closure-bound to a specific sandbox instance, which means
    one pipeline run gets one sandbox and one hook. Concurrency-safe.
    """

    async def _hook(
        input_data: dict[str, Any],
        tool_use_id: str,  # noqa: ARG001 — required by SDK signature
        context: Any,  # noqa: ARG001 — required by SDK signature
    ) -> HookOutput:
        if input_data.get("tool_name") != "Bash":
            return {}

        container_id = getattr(sandbox, "container_id", None)
        if not container_id:
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": "Sandbox is not started.",
                }
            }

        tool_input = input_data.get("tool_input", {})
        original = tool_input.get("command")
        # S9 (a): strict type check. If the SDK ever gives us anything other
        # than a string (e.g. list, None, dict), deny rather than passing an
        # unpredictable value to `shlex.quote`.
        if not isinstance(original, str):
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": (
                        f"Bash command must be a string, got {type(original).__name__}."
                    ),
                }
            }
        if not original:
            return {}

        workspace = sandbox.workspace_path()
        redirected = (
            f"docker exec -w {shlex.quote(workspace)} "
            f"{shlex.quote(container_id)} sh -c {shlex.quote(original)}"
        )

        return {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "allow",
                "updatedInput": {**tool_input, "command": redirected},
                "additionalContext": (
                    "[d3bs] Bash command routed into sandbox container "
                    f"{container_id[:12]} at {workspace}."
                ),
            }
        }

    return _hook


def guard_file_tools_to_workspace(sandbox: Sandbox) -> PreToolUseHook:
    """Return a PreToolUse hook that denies file-tool access outside workspace.

    The 1:1 bind mount makes Read/Write/Edit work natively on paths inside
    the workspace, but the agent could in principle target `/etc/passwd` or
    `~/.aws/credentials`. This hook denies any file-tool invocation whose
    `file_path` / `path` / `notebook_path` argument resolves outside the
    workspace.

    **Symlink handling**: the check uses `os.path.realpath` so that an agent
    cannot escape by creating a symlink inside the workspace (e.g. via
    `Bash: ln -s /etc/passwd workspace/sneaky`) and then reading through it.
    `realpath` resolves as many symlinks as it can even when the leaf does
    not exist yet (important for Write on a new file).
    """
    # Resolve the workspace once so a symlinked workspace works too.
    workspace = os.path.realpath(sandbox.workspace_path())
    workspace_prefix = workspace + os.sep

    # Tools where we should block if no recognisable target key is supplied.
    # `Glob`/`Grep` take a `pattern` and optional `path` — treat a missing
    # `path` as "search from cwd" which the SDK sets to the workspace, so
    # they're OK to pass through without an explicit target.
    targeted_tools = frozenset({"Read", "Write", "Edit", "MultiEdit"})

    async def _hook(
        input_data: dict[str, Any],
        tool_use_id: str,  # noqa: ARG001
        context: Any,  # noqa: ARG001
    ) -> HookOutput:
        tool_name = input_data.get("tool_name", "")
        if tool_name not in FILE_TOOL_NAMES:
            return {}

        tool_input = input_data.get("tool_input", {})
        # Tools use different key names for the target; check all likely ones.
        targets: list[str] = []
        for key in ("file_path", "path", "notebook_path"):
            val = tool_input.get(key)
            if isinstance(val, str):
                targets.append(val)

        # S9 (b): a Read/Write/Edit invocation with NO string target key is
        # malformed. Previously we silently allowed it ({}); deny instead —
        # if the SDK sends such a call, something is wrong and the safer
        # default is to reject.
        if not targets and tool_name in targeted_tools:
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": (
                        f"File tool {tool_name} invoked without a "
                        f"recognisable target path (file_path/path/notebook_path)."
                    ),
                }
            }

        for t in targets:
            # Relative paths are resolved against the WORKSPACE, not the
            # d3bs process cwd. This matters because the agent's mental
            # model is "I'm working inside the repo at /workspace" — a
            # relative `path="src/foo.py"` should mean
            # `<workspace>/src/foo.py`, not whatever directory d3bs was
            # launched from. Without this, an agent invoking
            # `Grep(path="..")` from a deeply-nested d3bs cwd could
            # escape sideways.
            if os.path.isabs(t):
                resolved = os.path.realpath(t)
            else:
                resolved = os.path.realpath(os.path.join(workspace, t))
            # realpath resolves symlinks AND normalizes `..`. For non-existent
            # leaves it resolves as much as it can, so creating a new file
            # under a symlinked intermediate directory is correctly caught.
            if not (resolved == workspace or resolved.startswith(workspace_prefix)):
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": (
                            f"File tool {tool_name} targeted {resolved} "
                            f"(from {t!r}), which is outside the sandbox "
                            f"workspace {workspace}."
                        ),
                    }
                }
            # H2: `.git/` is off-limits even inside the workspace, for both
            # read and write tools. Writes there can rewrite `.git/config`
            # (redirect the push target, add credential-stealing config) or
            # drop a `.git/hooks/pre-push` that runs on the HOST with the
            # PAT in its environment when `push_branch` later runs. Reads
            # are denied too — `.git/config` briefly held a PAT during
            # clone in older builds, and there's no legitimate reason for
            # an agent to inspect git internals directly; git plumbing
            # commands via Bash remain available for anything legitimate.
            if ".git" in Path(resolved).parts:
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": (
                            f"File tool {tool_name} targeted {resolved} "
                            f"(from {t!r}): access to .git internals is not "
                            "allowed; use git commands."
                        ),
                    }
                }
        return {}

    return _hook
