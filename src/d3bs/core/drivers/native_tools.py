"""Native tool implementations for the generic driver.

The Claude-Agent-SDK ships Read/Write/Edit/Glob/Grep/Bash natively; a
plain chat-completions driver must implement them itself. Semantics are
ported from the SDK-driver's hooks (`core/hooks.py`):

- **Workspace containment** (`guard_file_tools_to_workspace` port): path
  keys ``file_path``/``path``/``notebook_path`` are collected; Read /
  Write / Edit with no recognisable path are denied; relative paths join
  the WORKSPACE (never the process cwd); resolution uses ``realpath``
  (symlink escapes included); anything outside the workspace is denied
  with the same reason strings.
- **Bash** runs through ``sandbox.exec`` — the sandbox boundary is
  unchanged; there is simply no rewrite step to port.
- ``run_tests`` reuses the toolcore implementation verbatim.

``MultiEdit`` is deliberately not implemented: it appears in the legacy
``FILE_TOOL_NAMES`` guard set but in no agent's whitelist.

Denials and failures are returned as tool-result *text* (the model sees
them and adapts), mirroring how hook denials surface in the SDK driver.
Secret scrubbing happens in the driver, one level up, so recorder
results pass through the same single scrub point — ``NativeToolbox``
accepts an optional ``redactor`` (unused unless a caller passes one)
purely so ``Bash``/``run_tests`` output can be scrubbed BEFORE the
``tail()`` cap (M8), rather than only after, at that single point.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from ..sandbox import Sandbox
from ..secret_scrubber import SecretRedactor
from ..toolcore import execute_run_tests, payload_text, tail

_READ_CHAR_CAP = 50_000
_GLOB_CAP = 200
_GREP_MATCH_CAP = 100
_GREP_LINE_CAP = 500
_GREP_FILE_SIZE_CAP = 1_000_000
_BASH_STDOUT_CAP = 8_000
_BASH_STDERR_CAP = 4_000

#: Tools this toolbox implements (native side of an AgentSpec.tools list).
NATIVE_TOOL_NAMES = frozenset({"Read", "Write", "Edit", "Glob", "Grep", "Bash"})

_PATH_KEYS = ("file_path", "path", "notebook_path")
_DENY_WITHOUT_PATH = {"Read", "Write", "Edit"}

#: JSON-schema parameter maps for the driver's tool definitions. Shallow on
#: purpose — behavior guidance lives in the descriptions and system prompts.
NATIVE_TOOL_SCHEMAS: dict[str, dict[str, Any]] = {
    "Read": {
        "description": "Read a file from the workspace. Optional 1-based line offset/limit.",
        "properties": {
            "file_path": {"type": "string"},
            "offset": {"type": "integer"},
            "limit": {"type": "integer"},
        },
        "required": ["file_path"],
    },
    "Write": {
        "description": "Write content to a file in the workspace (overwrites).",
        "properties": {
            "file_path": {"type": "string"},
            "content": {"type": "string"},
        },
        "required": ["file_path", "content"],
    },
    "Edit": {
        "description": (
            "Replace old_string with new_string in a file. old_string must be "
            "unique unless replace_all is true."
        ),
        "properties": {
            "file_path": {"type": "string"},
            "old_string": {"type": "string"},
            "new_string": {"type": "string"},
            "replace_all": {"type": "boolean"},
        },
        "required": ["file_path", "old_string", "new_string"],
    },
    "Glob": {
        "description": "List workspace files matching a glob pattern (e.g. 'src/**/*.py').",
        "properties": {"pattern": {"type": "string"}},
        "required": ["pattern"],
    },
    "Grep": {
        "description": (
            "Search workspace file contents with a regular expression. "
            "Optional relative path to scope the search."
        ),
        "properties": {
            "pattern": {"type": "string"},
            "path": {"type": "string"},
        },
        "required": ["pattern"],
    },
    "Bash": {
        "description": "Run a shell command inside the sandbox workspace.",
        "properties": {"command": {"type": "string"}},
        "required": ["command"],
    },
}


def check_workspace_containment(
    tool_name: str, args: dict[str, Any], workspace: str
) -> str | None:
    """Port of `guard_file_tools_to_workspace`. Returns a deny reason or None."""
    ws = os.path.realpath(workspace)
    ws_prefix = ws + os.sep
    targets = [
        value
        for key in _PATH_KEYS
        if isinstance((value := args.get(key)), str)
    ]
    if not targets:
        if tool_name in _DENY_WITHOUT_PATH:
            return (
                f"File tool {tool_name} invoked without a recognisable "
                "target path (file_path/path/notebook_path)."
            )
        return None  # Glob/Grep default to the workspace itself
    for t in targets:
        resolved = (
            os.path.realpath(t)
            if os.path.isabs(t)
            else os.path.realpath(os.path.join(ws, t))
        )
        if not (resolved == ws or resolved.startswith(ws_prefix)):
            return (
                f"File tool {tool_name} targeted {resolved} (from {t!r}), "
                f"which is outside the sandbox workspace {ws}."
            )
        # H2: `.git/` is off-limits even inside the workspace (both read
        # and write) — see the identical check in
        # `core.hooks.guard_file_tools_to_workspace` for the rationale
        # (rewriting `.git/config` or dropping a `.git/hooks/pre-push`
        # that later runs on the host with the PAT in its environment).
        if ".git" in Path(resolved).parts:
            return (
                f"File tool {tool_name} targeted {resolved} (from {t!r}): "
                "access to .git internals is not allowed; use git commands."
            )
    return None


class NativeToolbox:
    """Executes the native tools against a workspace + sandbox."""

    def __init__(
        self,
        *,
        workspace: str | None,
        sandbox: Sandbox | None,
        exec_timeout: float = 120.0,
        preferred_test_command: str = "",
        redactor: SecretRedactor | None = None,
    ) -> None:
        self._workspace = workspace
        self._sandbox = sandbox
        self._exec_timeout = exec_timeout
        # M8: optional — when the caller (the driver) has a redactor,
        # Bash/run_tests output is scrubbed BEFORE the tail() cap instead
        # of relying solely on the driver's post-truncation scrub pass.
        self._redactor = redactor
        # run_tests detection cache, seeded like the SDK tool's factory.
        from ..toolcore import make_run_tests_cache

        self._run_tests_cache = make_run_tests_cache(sandbox, preferred_test_command)

    def _resolve(self, rel_or_abs: str) -> Path:
        assert self._workspace is not None
        if os.path.isabs(rel_or_abs):
            return Path(os.path.realpath(rel_or_abs))
        return Path(os.path.realpath(os.path.join(self._workspace, rel_or_abs)))

    async def execute(self, tool_name: str, args: dict[str, Any]) -> str:
        """Run one native tool call; ALWAYS returns tool-result text."""
        if tool_name in NATIVE_TOOL_NAMES and tool_name != "Bash":
            if self._workspace is None:
                return f"Error: {tool_name} unavailable — no workspace bound."
            deny = check_workspace_containment(tool_name, args, self._workspace)
            if deny is not None:
                return f"Error: {deny}"
        try:
            if tool_name == "Read":
                return self._read(args)
            if tool_name == "Write":
                return self._write(args)
            if tool_name == "Edit":
                return self._edit(args)
            if tool_name == "Glob":
                return self._glob(args)
            if tool_name == "Grep":
                return self._grep(args)
            if tool_name == "Bash":
                return await self._bash(args)
            return f"Error: unknown native tool {tool_name!r}."
        except Exception as e:  # tool errors are model-visible text, never raises
            return f"Error: {tool_name} failed: {e}"

    # ------------------------------------------------------------------

    def _read(self, args: dict[str, Any]) -> str:
        path = self._resolve(str(args["file_path"]))
        if not path.is_file():
            return f"Error: file not found: {path}"
        text = path.read_text(encoding="utf-8", errors="replace")
        offset = args.get("offset")
        limit = args.get("limit")
        if offset is not None or limit is not None:
            lines = text.splitlines(keepends=True)
            start = max(int(offset or 1) - 1, 0)  # 1-based offset
            end = start + int(limit) if limit is not None else None
            text = "".join(lines[start:end])
        if len(text) > _READ_CHAR_CAP:
            return text[:_READ_CHAR_CAP] + "\n... [truncated: file exceeds read cap] ..."
        return text if text else "(empty file)"

    def _write(self, args: dict[str, Any]) -> str:
        path = self._resolve(str(args["file_path"]))
        content = str(args.get("content", ""))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return f"Wrote {len(content.encode('utf-8'))} bytes to {path}"

    def _edit(self, args: dict[str, Any]) -> str:
        path = self._resolve(str(args["file_path"]))
        if not path.is_file():
            return f"Error: file not found: {path}"
        old = str(args["old_string"])
        new = str(args["new_string"])
        if not old:
            return "Error: old_string must be non-empty."
        text = path.read_text(encoding="utf-8", errors="replace")
        count = text.count(old)
        if count == 0:
            return f"Error: old_string not found in {path}."
        replace_all = bool(args.get("replace_all", False))
        if count > 1 and not replace_all:
            return (
                f"Error: old_string is not unique in {path} ({count} matches). "
                "Provide more surrounding context or set replace_all=true."
            )
        replaced = count if replace_all else 1
        path.write_text(
            text.replace(old, new) if replace_all else text.replace(old, new, 1),
            encoding="utf-8",
        )
        return f"Edited {path} ({replaced} replacement{'s' if replaced != 1 else ''})"

    def _glob(self, args: dict[str, Any]) -> str:
        assert self._workspace is not None
        pattern = str(args["pattern"])
        ws = Path(os.path.realpath(self._workspace))
        matches = sorted(
            str(p.relative_to(ws)) for p in ws.glob(pattern) if not p.is_dir()
        )
        if not matches:
            return "(no matches)"
        clipped = matches[:_GLOB_CAP]
        note = (
            f"\n... [{len(matches) - _GLOB_CAP} more matches truncated]"
            if len(matches) > _GLOB_CAP
            else ""
        )
        return "\n".join(clipped) + note

    def _grep(self, args: dict[str, Any]) -> str:
        assert self._workspace is not None
        try:
            rx = re.compile(str(args["pattern"]))
        except re.error as e:
            return f"Error: invalid regex: {e}"
        ws = Path(os.path.realpath(self._workspace))
        root = self._resolve(str(args["path"])) if args.get("path") else ws
        files = [root] if root.is_file() else sorted(
            p for p in root.rglob("*") if p.is_file()
        )
        out: list[str] = []
        for f in files:
            try:
                if f.stat().st_size > _GREP_FILE_SIZE_CAP:
                    continue
                head = f.read_bytes()[:8192]
                if b"\x00" in head:
                    continue  # binary
                for lineno, line in enumerate(
                    f.read_text(encoding="utf-8", errors="replace").splitlines(), 1
                ):
                    if rx.search(line):
                        rel = f.relative_to(ws) if f.is_relative_to(ws) else f
                        out.append(f"{rel}:{lineno}:{line[:_GREP_LINE_CAP]}")
                        if len(out) >= _GREP_MATCH_CAP:
                            out.append(f"... [stopped at {_GREP_MATCH_CAP} matches]")
                            return "\n".join(out)
            except OSError:
                continue
        return "\n".join(out) if out else "(no matches)"

    async def _bash(self, args: dict[str, Any]) -> str:
        if self._sandbox is None:
            return "Error: Bash unavailable — no sandbox bound."
        command = args.get("command")
        if not isinstance(command, str) or not command.strip():
            return "Error: Bash command must be a non-empty string."
        result = await self._sandbox.exec(command, timeout=self._exec_timeout)
        return json.dumps(
            {
                "exit_code": result.exit_code,
                "stdout_tail": tail(
                    result.stdout, _BASH_STDOUT_CAP, redactor=self._redactor
                ),
                "stderr_tail": tail(
                    result.stderr, _BASH_STDERR_CAP, redactor=self._redactor
                ),
            }
        )

    async def execute_run_tests(self, args: dict[str, Any]) -> str:
        payload = await execute_run_tests(
            args, self._sandbox, self._run_tests_cache, redactor=self._redactor
        )
        return payload_text(payload)
