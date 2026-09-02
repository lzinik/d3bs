"""The export-mode checkpoint protocol — `.d3bs-run.json`.

The runtime is a *state notary*, not an engine: the harness's model
follows the runbook and records node results here; `checkpoint_read`
gives it the same ``$nodes.*`` view the real engine derives from its
SQLite store (``nodes.<id> = {"status", "outputs", "error"}``; a node
absent from ``nodes`` is status ``pending``). State survives a killed
harness session — re-running `checkpoint_init` with the same workflow
resumes.

Budget semantics (v0, instructed-not-enforced): when limits were given
at init and the execution budget is exhausted, ``record_node`` still
records but returns a loud ``budget_exceeded`` warning instructing the
model to stop and escalate — a hard sidecar error inside a foreign
harness is the worse failure mode.

Atomicity: serialize → write ``<file>.tmp-<pid>`` → ``os.replace``
(atomic on POSIX), all read-modify-write under one ``anyio.Lock``.
Single harness session per pack directory is the documented assumption;
there is no cross-process lock in v0.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import anyio

_SCHEMA_VERSION = 0
_HISTORY_CAP = 500

_NODE_ID_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")  # mirrors schema.py's _ID_RE
_NODE_STATUSES = frozenset({"ok", "failed", "escalated"})
_RUN_STATUSES = frozenset({"done", "failed", "escalated"})

# Mirrors builtin_actions._RUN_ID_RE — the run id this file hands back via
# current_run_id() ends up unquoted-adjacent in git_commit_all's shell
# string (C1); a state file a foreign harness's model can edit must never
# be able to smuggle something that regex wouldn't already accept.
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")


class StateError(RuntimeError):
    """A checkpoint operation was invalid (bad status, wrong workflow, ...)."""


def _now() -> str:
    return datetime.now(UTC).isoformat()


class RunStateFile:
    """Atomic JSON-file backend for the checkpoint tools."""

    def __init__(self, path: str | Path = ".d3bs-run.json") -> None:
        self._path = Path(path).expanduser().resolve()
        self._lock = anyio.Lock()

    @property
    def path(self) -> Path:
        return self._path

    # ------------------------------------------------------------------

    def _load(self) -> dict[str, Any] | None:
        if not self._path.exists():
            return None
        data: dict[str, Any] = json.loads(self._path.read_text(encoding="utf-8"))
        run_id = data.get("run_id")
        if run_id is not None and not _RUN_ID_RE.match(str(run_id)):
            # The harness's model can edit this file; a run_id that fails
            # this shape check must never reach git_commit_all (C1).
            raise StateError(
                f"state file {self._path} has an invalid run_id {run_id!r}; "
                f"expected to match {_RUN_ID_RE.pattern}"
            )
        return data

    def _write(self, state: dict[str, Any]) -> None:
        state["updated_at"] = _now()
        tmp = self._path.with_name(f"{self._path.name}.tmp-{os.getpid()}")
        tmp.write_text(json.dumps(state, indent=1), encoding="utf-8")
        os.replace(tmp, self._path)

    def current_run_id(self) -> str | None:
        """Best-effort synchronous read (used for the D3bs-Run-Id trailer).

        "Best-effort" covers a missing/unreadable/corrupt file only — an
        invalid run_id is a hard StateError, not silently swallowed, so a
        tampered state file can never hand git_commit_all a value that
        skipped validation.
        """
        try:
            state = self._load()
        except (OSError, json.JSONDecodeError):
            return None
        return state.get("run_id") if state else None

    # ------------------------------------------------------------------

    async def init(
        self,
        workflow: str,
        *,
        inputs: dict[str, Any] | None = None,
        limits: dict[str, Any] | None = None,
        fresh: bool = False,
    ) -> dict[str, Any]:
        async with self._lock:
            existing = self._load()
            if existing is not None and not fresh:
                if existing.get("workflow") != workflow:
                    raise StateError(
                        f"state file {self._path} belongs to workflow "
                        f"{existing.get('workflow')!r}; pass fresh=true or use a "
                        "different --state-file"
                    )
                if existing.get("status") == "running":
                    return existing  # crash-resume: continue where we left off
                # terminal state present: archive it and start over
                fresh = True
            if existing is not None and fresh:
                backup = self._path.with_name(
                    f"{self._path.name}.bak-{int(time.time())}"
                )
                os.replace(self._path, backup)
            state: dict[str, Any] = {
                "version": _SCHEMA_VERSION,
                "workflow": workflow,
                "run_id": "exp-" + secrets.token_hex(4),
                "created_at": _now(),
                "updated_at": _now(),
                "status": "running",
                "trigger": dict(inputs or {}),
                "limits": dict(limits or {}),
                "counts": {"node_executions": 0},
                "nodes": {},
                "history": [],
            }
            self._write(state)
            return state

    async def record_node(
        self,
        node_id: str,
        status: str,
        *,
        outputs: dict[str, Any] | None = None,
        error: str | None = None,
        run_status: str | None = None,
    ) -> dict[str, Any]:
        if status not in _NODE_STATUSES:
            raise StateError(
                f"invalid node status {status!r}; expected one of "
                f"{sorted(_NODE_STATUSES)}"
            )
        if not _NODE_ID_RE.match(node_id):
            raise StateError(f"invalid node_id {node_id!r}")
        if run_status is not None and run_status not in _RUN_STATUSES:
            raise StateError(
                f"invalid run_status {run_status!r}; expected one of "
                f"{sorted(_RUN_STATUSES)}"
            )
        async with self._lock:
            state = self._load()
            if state is None:
                raise StateError("no run state: call checkpoint_init first")
            counts = state.setdefault("counts", {"node_executions": 0})
            counts["node_executions"] = int(counts.get("node_executions", 0)) + 1
            node = state.setdefault("nodes", {}).setdefault(
                node_id, {"executions": 0}
            )
            node.update(
                {
                    "status": status,
                    "outputs": dict(outputs or {}),
                    "error": error,
                    "executions": int(node.get("executions", 0)) + 1,
                    "last_at": _now(),
                }
            )
            history = state.setdefault("history", [])
            history.append(
                {
                    "seq": counts["node_executions"],
                    "node_id": node_id,
                    "status": status,
                    "at": _now(),
                }
            )
            if len(history) > _HISTORY_CAP:
                del history[: len(history) - _HISTORY_CAP]
            if run_status is not None:
                state["status"] = run_status
            self._write(state)

            result: dict[str, Any] = {
                "recorded": True,
                "run_id": state["run_id"],
                "counts": dict(counts),
                "run_status": state["status"],
            }
            max_exec = (state.get("limits") or {}).get("max_node_executions")
            if max_exec is not None and counts["node_executions"] >= int(max_exec):
                result["budget_exceeded"] = True
                result["warning"] = (
                    f"execution budget exhausted "
                    f"({counts['node_executions']}/{max_exec}): stop now, mark "
                    "the run escalated via checkpoint_node's run_status, and "
                    "report to the user."
                )
            return result

    async def read(self) -> dict[str, Any]:
        async with self._lock:
            state = self._load()
            if state is None:
                return {
                    "status": "no_run",
                    "note": "call checkpoint_init first",
                }
            return state
