"""Shared soak-test fixtures and mock provider factories.

Three building blocks live here:

* ``LocalSandbox`` — a ``Sandbox`` implementation that runs commands on
  the host filesystem instead of inside Docker. Tier 1 doesn't need
  isolation; it needs determinism and speed. Real ``DockerSandbox`` is
  exercised by the phase0 nightly job.

* ``mock_jira_client(ticket_payload)`` — a stand-in ``JiraClient`` whose
  ``fetch`` async-returns a ``Ticket`` built from the fixture's
  ``ticket.json``. Records every ``post_comment`` call.

* ``mock_gitlab_client(repo_path)`` — a stand-in ``GitLabClient`` whose
  ``clone`` copies the (already-extracted) repo into the sandbox
  workspace, ``push_branch`` is a no-op (we only care about local commit
  shape), and ``create_mr`` async-returns a synthetic ``MR``.

* ``fake_stage_runner_factory(canned_responses)`` — produces a
  drop-in replacement for ``DefaultStageRunner`` whose ``__call__``
  consults ``canned_responses[stage.id]`` to build a ``StageResult``.
  When the canned response carries an ``apply`` callable, the harness
  invokes it with the sandbox so the on-disk workspace mutates exactly
  the way the real implementer agent would have via ``Edit`` /
  ``Write``. This keeps the on-disk diff realistic while bypassing any
  LLM round trip.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from d3bs.core.pipeline import StageResult, StageSpec
from d3bs.core.providers import MR, RepoRef, Ticket
from d3bs.core.sandbox import ExecResult, Sandbox

# ---------------------------------------------------------------------------
#  Local-shell sandbox
# ---------------------------------------------------------------------------


class LocalSandbox(Sandbox):
    """Run shell commands locally in a temp directory.

    The real ``DockerSandbox`` boots a container, bind-mounts a workspace,
    and executes via ``docker exec``. For Tier 1 soak we don't need any
    of that — we need a directory we can ``git init`` into, ``git
    commit`` against, and feed to the orchestrator's ``_finalize_mr``
    code path. ``LocalSandbox`` provides exactly that and nothing more.

    Identity is configured for non-interactive git, GPG signing is
    forced off, and the working directory is set so commands like
    ``git status --porcelain`` resolve correctly without the orchestrator
    having to ``cd`` first.
    """

    def __init__(self, workspace: Path) -> None:
        self._workspace = workspace
        self._destroyed = False

    async def start(self) -> str:
        return "local-sandbox"

    async def exec(
        self,
        command: str,
        timeout: float = 60.0,
        env: dict[str, str] | None = None,
    ) -> ExecResult:
        # Use ``/bin/sh -c`` so we accept the same shell-string commands
        # the orchestrator emits (`git config ... && git config ...`).
        merged_env = {
            **os.environ,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_CONFIG_SYSTEM": "/dev/null",
            **(env or {}),
        }
        proc = await asyncio.create_subprocess_shell(
            command,
            cwd=str(self._workspace),
            env=merged_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(
                proc.communicate(), timeout=timeout
            )
        except TimeoutError:
            proc.kill()
            await proc.wait()
            return ExecResult(124, "", f"timeout after {timeout}s")
        return ExecResult(
            exit_code=proc.returncode if proc.returncode is not None else -1,
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )

    def workspace_path(self) -> str:
        return str(self._workspace)

    @property
    def container_id(self) -> str | None:
        return "local-sandbox" if not self._destroyed else None

    async def destroy(self) -> None:
        self._destroyed = True
        # Don't delete the workspace — the harness keeps it for diffing.


# ---------------------------------------------------------------------------
#  Mock providers
# ---------------------------------------------------------------------------


@dataclass
class MockJira:
    """Async-shaped stand-in for ``JiraClient``."""

    ticket: Ticket
    posted: list[tuple[str, str]] = field(default_factory=list)

    async def fetch(self, ticket_id: str) -> Ticket:
        if ticket_id != self.ticket.id:
            raise AssertionError(
                f"fixture ticket id {self.ticket.id!r} != requested {ticket_id!r}"
            )
        return self.ticket

    async def post_comment(self, ticket_id: str, body: str) -> None:
        self.posted.append((ticket_id, body))

    async def aclose(self) -> None:  # parity with the real client
        pass


@dataclass
class MockGitLab:
    """Async-shaped stand-in for ``GitLabClient``.

    ``clone`` copies the pre-extracted fixture repo into the sandbox
    workspace (1:1 with the real ``GitLabClient.clone``'s observable
    effect — files appear at ``dest``). ``push_branch`` is a no-op.
    ``create_mr`` returns a synthetic ``MR`` and records the call.
    """

    repo_path: Path
    pushes: list[tuple[str, str]] = field(default_factory=list)
    created_mrs: list[dict] = field(default_factory=list)
    posted_mr_comments: list[tuple[str, str]] = field(default_factory=list)

    async def clone(
        self,
        repo: RepoRef,
        dest: Path,
        branch: str | None = None,
    ) -> None:
        dest.mkdir(parents=True, exist_ok=True)
        # Copy every entry under repo_path into dest. The fixture tarball
        # already contains a populated ``.git/`` so the destination ends
        # up a real git working tree.
        for entry in self.repo_path.iterdir():
            target = dest / entry.name
            if entry.is_dir():
                shutil.copytree(entry, target, dirs_exist_ok=True)
            else:
                shutil.copy2(entry, target)

    async def push_branch(
        self,
        repo: RepoRef,
        workspace: Path,
        branch: str,
    ) -> None:
        self.pushes.append((str(workspace), branch))

    async def find_mr_by_source_branch(
        self, repo: RepoRef, source_branch: str
    ) -> MR | None:
        """Mirrors ``GitLabClient.find_mr_by_source_branch`` — the
        idempotency lookup ``gitlab_create_mr`` (core/workflow/
        builtin_actions.py) calls before every create, so this stand-in
        needs it too or every engine-driven MR creation raises
        ``AttributeError``. Returns the most recent still-``opened`` MR
        recorded for ``source_branch``, or ``None``.
        """
        for rec in reversed(self.created_mrs):
            if rec["source"] == source_branch and rec["state"] == "opened":
                return MR(
                    id=rec["id"],
                    url=rec["url"],
                    title=rec["title"],
                    body=rec["body"],
                    source_branch=rec["source"],
                    target_branch=rec["target"],
                    state=rec["state"],
                )
        return None

    async def create_mr(
        self,
        repo: RepoRef,
        *,
        source_branch: str,
        target_branch: str,
        title: str,
        body: str,
        draft: bool = False,
        labels: list[str] | None = None,
    ) -> MR:
        mr_id = str(len(self.created_mrs) + 1)
        url = f"https://gitlab.example.com/team/foo/app/-/merge_requests/{mr_id}"
        self.created_mrs.append(
            {
                "id": mr_id,
                "url": url,
                "source": source_branch,
                "target": target_branch,
                "title": title,
                "body": body,
                "draft": draft,
                "labels": list(labels) if labels else [],
                "state": "opened",
            }
        )
        return MR(
            id=mr_id,
            url=url,
            title=title,
            body=body,
            source_branch=source_branch,
            target_branch=target_branch,
            state="opened",
        )

    async def post_mr_comment(
        self,
        repo: RepoRef,
        mr_id: str,
        body: str,
    ) -> None:
        self.posted_mr_comments.append((mr_id, body))

    async def aclose(self) -> None:
        pass


def mock_jira_client(ticket_payload: dict[str, Any]) -> MockJira:
    """Build a ``MockJira`` whose ``fetch`` returns a ``Ticket`` parsed from
    the fixture's ``ticket.json`` payload."""
    return MockJira(ticket=Ticket.model_validate(ticket_payload))


def mock_gitlab_client(repo_path: Path) -> MockGitLab:
    """Build a ``MockGitLab`` whose ``clone`` copies ``repo_path`` into the
    sandbox workspace."""
    return MockGitLab(repo_path=repo_path)


# ---------------------------------------------------------------------------
#  SDK-bypass stage runner
# ---------------------------------------------------------------------------


@dataclass
class CannedStage:
    """Per-stage canned response for the soak harness.

    ``outputs`` is the dict the fake stage runner injects into the
    ``StageResult.outputs``. ``apply`` (optional) is a callable invoked
    with the ``Sandbox`` BEFORE the result is built, so the harness can
    perform the on-disk edits a real LLM-backed implementer would have
    made via Edit / Write tool calls. This keeps the diff that
    ``diff_capture`` collects realistic.

    ``token_input`` / ``token_output`` are summed into the soak result so
    the baseline file records token-cost lower bounds even though no
    LLM was called.
    """

    outputs: dict[str, Any] = field(default_factory=dict)
    apply: Callable[[Sandbox], Any] | None = None
    token_input: int = 0
    token_output: int = 0


class FakeStageRunner:
    """Drop-in replacement for ``DefaultStageRunner`` that consults a
    ``dict[stage_id, CannedStage]`` instead of calling the LLM SDK.

    The signature of ``__call__`` matches the ``StageRunner`` protocol so
    the dispatcher in ``orchestrator.solve_ticket`` accepts it without
    modification.
    """

    def __init__(self, canned: dict[str, CannedStage]) -> None:
        self._canned = canned

    # The orchestrator constructs ``DefaultStageRunner(default_model=…,
    # known_secrets=…, preferred_test_command=…)``. Accept and ignore
    # all of that so the swap is transparent.
    def __new__(
        cls,
        canned: dict[str, CannedStage] | None = None,
        **_kwargs: Any,
    ) -> FakeStageRunner:
        instance = super().__new__(cls)
        instance._canned = canned or {}
        return instance

    async def __call__(
        self,
        stage: StageSpec,
        agent_spec: Any,
        inputs: dict[str, Any],
        sandbox: Sandbox | None,
    ) -> StageResult:
        canned = self._canned.get(stage.id)
        if canned is None:
            return StageResult(
                status="failed",
                error=(
                    f"soak harness: no canned response for stage "
                    f"{stage.id!r}. Add one to the fixture's stage map."
                ),
            )
        if canned.apply is not None:
            if sandbox is None:
                return StageResult(
                    status="failed",
                    error=(
                        f"soak harness: stage {stage.id!r} declares an "
                        "apply callable but no sandbox was bound."
                    ),
                )
            result = canned.apply(sandbox)
            if asyncio.iscoroutine(result):
                await result
        token_usage = {
            "input_tokens": canned.token_input,
            "output_tokens": canned.token_output,
        }
        return StageResult(
            status="ok",
            outputs=dict(canned.outputs),
            token_usage=token_usage,
        )


def fake_stage_runner_factory(
    canned: dict[str, CannedStage],
) -> Callable[..., FakeStageRunner]:
    """Return a constructor compatible with the
    ``DefaultStageRunner(default_model=…, …)`` call site in
    ``orchestrator.solve_ticket``. Tests monkey-patch this in via
    ``setattr(orch_mod, "DefaultStageRunner", factory)``."""

    def _factory(*_args: Any, **_kwargs: Any) -> FakeStageRunner:
        return FakeStageRunner(canned)

    return _factory


# ---------------------------------------------------------------------------
#  Mock SDK query (kept for parity with the methodology doc; unused for
#  Tier 1 because we replace the whole stage runner)
# ---------------------------------------------------------------------------


def mock_sdk_query(canned_responses_dir: Path):
    """Return an async generator that yields canned ``Message`` objects.

    Tier 1 short-circuits at the StageRunner level (``FakeStageRunner``)
    and never invokes ``claude_agent_sdk.query``. This factory exists so
    later tiers — which exercise ``DefaultStageRunner`` itself — have a
    drop-in mock matching the SDK's async-iterator shape.

    The directory layout assumed by the loader::

        canned_responses_dir/
            ticket_reader.json   # list[dict] of message envelopes
            implementer.json
            ...
    """
    # Lazy-import so soak doesn't pull the SDK in when the harness
    # itself isn't using it.
    from claude_agent_sdk import ResultMessage  # noqa: F401

    canned_responses_dir = Path(canned_responses_dir)

    async def _query(*, prompt: str, options):
        # Future-tier hook. Tier 1 does not exercise this path.
        path = canned_responses_dir / "default.json"
        if not path.is_file():
            raise NotImplementedError(
                f"mock_sdk_query: no canned responses at {canned_responses_dir}; "
                "Tier 1 should not reach this code path."
            )
        msgs = json.loads(path.read_text())
        for m in msgs:
            yield m

    # Wrapped as a MagicMock so callers can also do
    # ``mock_sdk_query(...).assert_called_once()`` if they care.
    mock = MagicMock(wraps=_query)
    mock.side_effect = _query
    return mock


__all__ = [
    "CannedStage",
    "FakeStageRunner",
    "LocalSandbox",
    "MockGitLab",
    "MockJira",
    "fake_stage_runner_factory",
    "mock_gitlab_client",
    "mock_jira_client",
    "mock_sdk_query",
]
