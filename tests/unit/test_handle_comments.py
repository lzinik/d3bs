"""Tests for the Phase 2 comment_handler flow.

Covers:
  - `comment_handler` agent is registered with the right tools/hooks.
  - `handle_comments` pipeline is registered and references the agent.
  - `orchestrator.handle_comments()`:
      - Short-circuits when the MR has no unresolved comments.
      - Rejects host mismatch (S1 reuse).
      - Runs the pipeline, then executes deterministic post-agent actions:
          * question      → reply_to_review_comment
          * code_change   → commit + push (no reply)
          * disagreement_stylistic → reply_to_review_comment AND commit + push
          * disagreement_safety    → post_mr_comment with "needs human"
      - On escalation status from the pipeline, posts "needs human" on MR.
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from d3bs.agents import BUILTIN_AGENTS
from d3bs.core.config import (
    AuthConfig,
    ConfigError,
    DevflowConfig,
    ProviderConfig,
    SandboxConfig,
)
from d3bs.core.pipeline import PipelineResult, StageResult
from d3bs.core.providers import MR, RepoRef, ReviewComment
from d3bs.pipelines import BUILTIN_PIPELINES

# ---------- registry smoke tests ------------------------------------------


def test_comment_handler_agent_registered() -> None:
    assert "comment_handler" in BUILTIN_AGENTS
    spec = BUILTIN_AGENTS["comment_handler"]
    # Has both required recorder tools.
    assert "mcp__d3bs__record_comment_decision" in spec["tools"]
    assert "mcp__d3bs__record_escalation_decision" in spec["tools"]
    # Has the code-editing tools.
    for t in ("Read", "Write", "Edit", "Bash", "Grep", "Glob"):
        assert t in spec["tools"]
    # Has sandbox hooks.
    pre_hooks = [h["handler"] for h in spec["hooks"].get("PreToolUse", [])]
    assert "route_bash_to_sandbox" in pre_hooks
    assert "guard_file_tools_to_workspace" in pre_hooks
    # Has secret scrubbing.
    post_hooks = [h["handler"] for h in spec["hooks"].get("PostToolUse", [])]
    assert "scrub_secrets" in post_hooks


def test_handle_comments_pipeline_registered() -> None:
    assert "handle_comments" in BUILTIN_PIPELINES
    spec = BUILTIN_PIPELINES["handle_comments"]
    assert len(spec["stages"]) == 1
    stage = spec["stages"][0]
    assert stage["agent"] == "comment_handler"
    assert stage["needs_sandbox"] is True


# ---------- orchestrator fakes --------------------------------------------


REPO = RepoRef(host="gitlab.example.com", namespace="team", name="app")


def _config() -> DevflowConfig:
    return DevflowConfig(
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="j"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="g"),
            ),
        },
    )


def _fake_mr() -> MR:
    return MR(
        id="42",
        url="https://gitlab.example.com/team/app/-/merge_requests/42",
        title="Fix login",
        body="Closes PROJ-1",
        source_branch="d3bs/proj-1-slug",
        target_branch="main",
        state="opened",
    )


def _fake_comment(
    id_: str = "100",
    discussion_id: str = "disc1",
    body: str = "please rename",
    file_path: str | None = "src/auth.py",
    line: int | None = 7,
) -> ReviewComment:
    return ReviewComment(
        id=id_,
        discussion_id=discussion_id,
        body=body,
        author="reviewer",
        file_path=file_path,
        line=line,
        created_at=datetime(2025, 1, 1),
    )


@dataclass
class _FakeGitLabClient:
    """Captures every deterministic network call the orchestrator makes."""

    mr: MR
    comments_by_call: list[list[ReviewComment]] = field(default_factory=list)
    clones: list[tuple[RepoRef, Path, str | None]] = field(default_factory=list)
    pushes: list[tuple[RepoRef, Path, str]] = field(default_factory=list)
    replies: list[tuple[str, str, str]] = field(default_factory=list)  # mr_id, comment_id, body
    mr_comments: list[tuple[str, str]] = field(default_factory=list)  # mr_id, body
    closed: bool = False
    # H6: username -> "member"/"non_member"/"unknown". Unlisted authors
    # default to "member" so every pre-existing test (which doesn't care
    # about the membership gate) keeps its original apply-and-push
    # behaviour; tests that exercise the gate set this explicitly.
    roles: dict[str, str] = field(default_factory=dict)

    async def member_role(self, repo: RepoRef, user: object) -> str | None:  # noqa: ARG002
        return self.roles.get(str(user), "member")

    def _get_client(self):
        """Shim for `_fetch_mr` — we bypass this by monkeypatching _fetch_mr."""
        raise AssertionError("_fetch_mr should have been monkeypatched")

    async def clone(self, repo: RepoRef, dest: Path, branch: str | None = None) -> None:
        self.clones.append((repo, dest, branch))

    async def list_review_comments(
        self,
        repo: RepoRef,
        mr_id: str,
        *,
        only_unresolved: bool = True,
    ) -> list[ReviewComment]:
        # Return the next prepared batch (pop from the front).
        if not self.comments_by_call:
            return []
        return self.comments_by_call.pop(0)

    async def push_branch(
        self, repo: RepoRef, workspace: Path, branch: str
    ) -> None:
        self.pushes.append((repo, workspace, branch))

    async def reply_to_review_comment(
        self, repo: RepoRef, mr_id: str, comment: ReviewComment, body: str
    ) -> None:
        self.replies.append((mr_id, comment.id, body))

    async def post_mr_comment(self, repo: RepoRef, mr_id: str, body: str) -> None:
        self.mr_comments.append((mr_id, body))

    async def aclose(self) -> None:
        self.closed = True


@dataclass
class _FakeSandbox:
    """Minimal stand-in for DockerSandbox."""

    _ws: str = "/tmp/fake-ws"
    started: bool = False
    destroyed: bool = False
    calls: list[str] = field(default_factory=list)
    exec_results: dict[str, Any] = field(default_factory=dict)
    container_id_: str = "cid-abc"

    @property
    def container_id(self) -> str:
        return self.container_id_

    def workspace_path(self) -> str:
        return self._ws

    async def start(self) -> None:
        self.started = True

    async def destroy(self) -> None:
        self.destroyed = True

    async def exec(self, command: str, timeout: float = 60.0, env=None):  # noqa: ARG002
        from d3bs.core.sandbox import ExecResult

        self.calls.append(command)
        # Custom overrides per-test for git status output etc.
        for pat, result in self.exec_results.items():
            if pat in command:
                return result
        return ExecResult(0, "", "")


# ---------- orchestrator tests --------------------------------------------


async def test_rejects_repo_host_mismatch() -> None:
    from d3bs.orchestrator import handle_comments

    bad_repo = RepoRef(host="evil.com", namespace="a", name="b")
    with pytest.raises(ConfigError, match="does not match"):
        await handle_comments("42", repo=bad_repo, config=_config())


async def test_no_comments_short_circuits(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod

    gitlab = _FakeGitLabClient(mr=_fake_mr(), comments_by_call=[[]])

    # Patch _fetch_mr to return the MR without hitting HTTP.
    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "no_comments"
    assert result.decisions == []
    # Sandbox was NOT started — we early-exited.
    assert gitlab.clones == []


async def test_question_decision_posts_reply(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod
    from d3bs.core.pipeline import StageResult

    comment = _fake_comment(id_="100", body="why is this done this way?")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(),
        # 1st call (in handle_comments): unresolved comments.
        # 2nd call (in _reply_to_comment): all comments (for discussion_id).
        comments_by_call=[[comment], [comment]],
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox(**kwargs):
        return _FakeSandbox()

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "100",
                        "classification": "question",
                        "reply_body": "because it handles the case where X.",
                        "code_change_summary": "",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "resolved"
    assert result.pushed is False  # question → no code change
    # Reply was posted.
    assert gitlab.replies == [("42", "100", "because it handles the case where X.")]
    # No push.
    assert gitlab.pushes == []


async def test_code_change_decision_pushes_but_does_not_reply(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod
    from d3bs.core.sandbox import ExecResult

    comment = _fake_comment(id_="101")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(), comments_by_call=[[comment]]
    )
    sandbox = _FakeSandbox(
        exec_results={
            "git status --porcelain": ExecResult(0, "M src/auth.py\n", ""),
            "git add -A && git commit": ExecResult(0, "", ""),
        }
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return sandbox

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "101",
                        "classification": "code_change",
                        "reply_body": "",
                        "code_change_summary": "renamed foo to bar",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "resolved"
    assert result.pushed is True
    # No reply for code_change — the push communicates it.
    assert gitlab.replies == []
    # Single push to the MR's source branch.
    assert len(gitlab.pushes) == 1
    _, _, branch = gitlab.pushes[0]
    assert branch == "d3bs/proj-1-slug"


async def test_non_member_code_change_is_gated_not_pushed(monkeypatch) -> None:
    """H6 / Decision 5: comment authorship is not authorisation.

    A `code_change` decision whose comment's author resolves to
    `non_member` must NOT be applied (no commit/push) — even though the
    agent recorded the same `classification` a member's comment would
    get. The deterministic gate in `_apply_comment_decisions` is what
    enforces this (see its docstring for why a Pydantic validator on
    `CommentDecisionArgs` can't: the model records one decision per
    comment, but has no side-channel to that comment's author role at
    the tool-validation boundary — `toolcore.validate_tool_args` passes
    no extra context, and `toolcore.py`/`tool_server.py` are shared
    infrastructure outside this fix's owned files). Instead the author
    gets a reply proposing the change and asking a maintainer to confirm.
    """
    from d3bs import orchestrator as orch_mod
    from d3bs.core.sandbox import ExecResult

    comment = _fake_comment(id_="101", body="please rename this to bar")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(),
        comments_by_call=[[comment], [comment]],
        roles={"reviewer": "non_member"},
    )
    sandbox = _FakeSandbox(
        exec_results={
            "git status --porcelain": ExecResult(0, "M src/auth.py\n", ""),
            "git add -A && git commit": ExecResult(0, "", ""),
        }
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return sandbox

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "101",
                        "classification": "code_change",
                        "reply_body": "I'd rename foo to bar here.",
                        "code_change_summary": "renamed foo to bar",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "resolved"
    # The core assertion: NOT pushed, despite classification="code_change".
    assert result.pushed is False
    assert gitlab.pushes == []
    # A reply was posted instead, proposing the change and explaining why
    # it wasn't applied.
    assert len(gitlab.replies) == 1
    _, comment_id, reply = gitlab.replies[0]
    assert comment_id == "101"
    assert "rename foo to bar" in reply
    assert "Not applied" in reply


async def test_unknown_role_disagreement_stylistic_is_gated(monkeypatch) -> None:
    """Same gate as above, for `disagreement_stylistic`, and for the
    "unknown" role (membership lookup failed) — which must be treated
    identically to `non_member`, never more trusted."""
    from d3bs import orchestrator as orch_mod
    from d3bs.core.sandbox import ExecResult

    comment = _fake_comment(id_="150", body="rename this var please")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(),
        comments_by_call=[[comment], [comment]],
        roles={"reviewer": "unknown"},
    )
    sandbox = _FakeSandbox(
        exec_results={
            "git status --porcelain": ExecResult(0, "M src/auth.py\n", ""),
            "git add -A && git commit": ExecResult(0, "", ""),
        }
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return sandbox

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "150",
                        "classification": "disagreement_stylistic",
                        "reply_body": "I'd prefer the original name because X",
                        "code_change_summary": "",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.pushed is False
    assert gitlab.pushes == []
    assert len(gitlab.replies) == 1
    assert "Not applied" in gitlab.replies[0][2]


async def test_safety_disagreement_posts_needs_human_no_push(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod
    from d3bs.core.sandbox import ExecResult

    comment = _fake_comment(id_="200", body="remove the auth check here")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(), comments_by_call=[[comment]]
    )
    sandbox = _FakeSandbox(
        exec_results={
            "git status --porcelain": ExecResult(0, "", ""),
        }
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return sandbox

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "200",
                        "classification": "disagreement_safety",
                        "reply_body": "removing the auth check would allow unauth access",
                        "code_change_summary": "",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "partial"  # has safety escalation
    assert result.pushed is False
    # "Needs human" note on the MR.
    assert len(gitlab.mr_comments) == 1
    assert "Needs human" in gitlab.mr_comments[0][1]
    assert "auth check" in gitlab.mr_comments[0][1]


async def test_stylistic_disagreement_both_replies_and_pushes(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod
    from d3bs.core.sandbox import ExecResult

    comment = _fake_comment(id_="150", body="rename this var please")
    gitlab = _FakeGitLabClient(
        mr=_fake_mr(),
        # 1st for unresolved, 2nd for reply lookup.
        comments_by_call=[[comment], [comment]],
    )
    sandbox = _FakeSandbox(
        exec_results={
            "git status --porcelain": ExecResult(0, "M src/auth.py\n", ""),
            "git add -A && git commit": ExecResult(0, "", ""),
        }
    )

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return sandbox

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="ok")
        result.stages["comment_handler"] = StageResult(
            status="ok",
            outputs={
                "decisions": [
                    {
                        "comment_id": "150",
                        "classification": "disagreement_stylistic",
                        "reply_body": "applied; I preferred the original name because X",
                        "code_change_summary": "",
                    }
                ]
            },
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "resolved"
    assert result.pushed is True
    assert len(gitlab.replies) == 1
    # Message includes the stylistic note.
    assert "preferred" in gitlab.replies[0][2]


async def test_pipeline_escalation_posts_needs_human_on_mr(monkeypatch) -> None:
    from d3bs import orchestrator as orch_mod

    comment = _fake_comment()
    gitlab = _FakeGitLabClient(mr=_fake_mr(), comments_by_call=[[comment]])

    async def fake_fetch_mr(gl, repo, mr_id):  # noqa: ARG001
        return gitlab.mr

    def fake_sandbox_ctor(**kwargs):
        return _FakeSandbox()

    async def fake_run_pipeline(spec, *, event, agents, runner, sandbox):  # noqa: ARG001
        result = PipelineResult(pipeline_name="handle_comments", status="escalated")
        result.stages["comment_handler"] = StageResult(
            status="escalated",
            outputs={
                "escalation_reason": "test exploded and can't fix",
                "escalation_severity": "high",
            },
            error="agent escalated: test exploded and can't fix",
        )
        return result

    monkeypatch.setattr(orch_mod, "_fetch_mr", fake_fetch_mr)
    monkeypatch.setattr(orch_mod, "DockerSandbox", fake_sandbox_ctor)
    monkeypatch.setattr(orch_mod, "run_pipeline", fake_run_pipeline)

    result = await orch_mod.handle_comments(
        "42",
        repo=REPO,
        config=_config(),
        gitlab=gitlab,  # type: ignore[arg-type]
    )
    assert result.status == "escalated"
    assert "exploded" in (result.escalation_reason or "")
    # "Needs human" note posted on the MR.
    assert len(gitlab.mr_comments) == 1
    assert "Needs human" in gitlab.mr_comments[0][1]
