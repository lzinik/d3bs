"""Orchestrator wiring tests.

Everything external is mocked:
  - `JiraClient` / `GitLabClient` are fake objects with minimal API
  - `DockerSandbox` is monkey-patched to a record-only stand-in
  - Pipeline runner is injected to return canned stage results

We verify:
  - Happy path → branch pushed, MR created, Jira comment posted
  - Escalated → needs-human comment posted, no MR created
  - mr_author metadata flows into the GitLab create_mr call
  - Sandbox is destroyed even on failure (try/finally)
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

from dataclasses import dataclass, field
from pathlib import Path

import pytest

from d3bs import orchestrator as orch_mod
from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig, SandboxConfig
from d3bs.core.pipeline import PipelineResult, StageResult
from d3bs.core.providers import MR, RepoRef, Ticket
from d3bs.core.sandbox import ExecResult, Sandbox
from d3bs.orchestrator import solve_ticket

# ---------- fakes ---------------------------------------------------------


@dataclass
class FakeJira:
    ticket: Ticket
    posted: list[tuple[str, str]] = field(default_factory=list)
    closed: bool = False

    async def fetch(self, ticket_id: str) -> Ticket:
        assert ticket_id == self.ticket.id
        return self.ticket

    async def post_comment(self, ticket_id: str, body: str) -> None:
        self.posted.append((ticket_id, body))

    async def aclose(self) -> None:
        self.closed = True


@dataclass
class FakeGitLab:
    clones: list[tuple[RepoRef, Path]] = field(default_factory=list)
    pushes: list[tuple[RepoRef, Path, str]] = field(default_factory=list)
    created_mrs: list[dict] = field(default_factory=list)
    mr_to_return: MR | None = None
    closed: bool = False

    def branch_name(self, ticket: Ticket, max_slug_len: int = 40) -> str:
        return f"d3bs/{ticket.id.lower()}-slug"

    async def clone(self, repo: RepoRef, dest: Path, branch: str | None = None) -> None:
        self.clones.append((repo, dest))

    async def push_branch(self, repo: RepoRef, workspace: Path, branch: str) -> None:
        self.pushes.append((repo, workspace, branch))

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
        self.created_mrs.append(
            {
                "repo": repo,
                "source": source_branch,
                "target": target_branch,
                "title": title,
                "body": body,
                "draft": draft,
                "labels": list(labels) if labels else [],
            }
        )
        return self.mr_to_return or MR(
            id="42",
            url="https://gitlab.example.com/team/foo/app/-/merge_requests/42",
            title=title,
            body=body,
            source_branch=source_branch,
            target_branch=target_branch,
            state="opened",
        )

    async def aclose(self) -> None:
        self.closed = True


class FakeSandbox(Sandbox):
    """Record every exec call; return configured results by pattern."""

    def __init__(self, responses: dict[str, ExecResult] | None = None) -> None:
        self.calls: list[str] = []
        self.responses = responses or {}
        self.started = False
        self.destroyed = False

    async def start(self) -> str:
        self.started = True
        return "fake-container-id"

    async def exec(self, command: str, timeout: float = 60.0, env=None) -> ExecResult:
        self.calls.append(command)
        for pattern, result in self.responses.items():
            if pattern in command:
                return result
        # Default: success with empty output.
        return ExecResult(0, "", "")

    def workspace_path(self) -> str:
        return "/tmp/ws-fake"

    @property
    def container_id(self) -> str | None:
        return "fake-container-id"

    async def destroy(self) -> None:
        self.destroyed = True


# ---------- config helper -------------------------------------------------


def _config() -> DevflowConfig:
    return DevflowConfig(
        default_model="claude-sonnet-5",
        log_level="INFO",
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="j-token"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="g-token"),
            ),
        },
    )


def _ticket() -> Ticket:
    return Ticket(
        id="PROJ-1",
        title="Fix login timeout",
        body="Users see a timeout",
        labels=["bug"],
        status="Open",
    )


REPO = RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")


# ---------- runner scenarios ----------------------------------------------


def _make_fake_pipeline_runner(pipeline_result: PipelineResult):
    """Replace `run_pipeline` in the orchestrator with a fake that returns
    a pre-baked PipelineResult."""

    async def fake_run(spec, *, event, agents, runner, sandbox=None, **_kwargs):
        return pipeline_result

    return fake_run


# ---------- happy path ----------------------------------------------------


async def test_happy_path_creates_mr_and_links_on_jira(monkeypatch) -> None:
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox(
        responses={
            "git status --porcelain": ExecResult(0, " M src/foo.py\n", ""),
        }
    )

    # Replace DockerSandbox with our stub.
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    # Replace run_pipeline with a canned success.
    #
    # `branch_name` and `commit_message` are now REQUIRED mr_author outputs
    # (post-mr_author-owned-branch refactor — see MRMetadataArgs in
    # core/tools/__init__.py). The orchestrator's _finalize_mr reads these
    # two fields to create the branch inside the sandbox and write the
    # single conventional-commit subject. Test fixtures must supply them;
    # the real tool call validator rejects metadata missing either.
    pipeline_result = PipelineResult(
        pipeline_name="solve_ticket",
        status="ok",
        stages={
            "mr_author": StageResult(
                status="ok",
                outputs={
                    "title": "Fix login timeout",
                    "body": "## Summary\nfixed\n\n## Ticket\nCloses PROJ-1",
                    "branch_name": "d3bs/fix-proj-1-login-timeout",
                    "commit_message": "fix(proj-1): restore 30s login timeout",
                    "labels": ["d3bs", "bug"],
                    "draft": False,
                },
            ),
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(pipeline_result)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
    )

    assert result.status == "merged-ready"
    assert result.mr is not None
    assert result.mr.url.endswith("/42")

    # GitLab saw the create_mr call with mr_author's metadata. The branch
    # name is whatever mr_author emitted (fixture above) — NOT the old
    # deterministic `gitlab.branch_name(ticket)` helper. Target is still
    # `repo.default_branch` (hardcoded to "main" in the fixture).
    assert len(gitlab.created_mrs) == 1
    mr_call = gitlab.created_mrs[0]
    assert mr_call["title"] == "Fix login timeout"
    assert mr_call["source"] == "d3bs/fix-proj-1-login-timeout"
    assert mr_call["target"] == "main"
    assert mr_call["draft"] is False
    # A7 regression: labels from mr_author flow through to create_mr.
    # `d3bs` is prepended by the orchestrator if missing; `bug` came
    # from the mr_author output in the fixture above.
    assert "d3bs" in mr_call["labels"]
    assert "bug" in mr_call["labels"]

    # Jira got the MR-link comment.
    assert len(jira.posted) == 1
    ticket_id, body = jira.posted[0]
    assert ticket_id == "PROJ-1"
    assert "merge_requests/42" in body

    # Sandbox lifecycle was clean.
    assert sandbox.started is True
    assert sandbox.destroyed is True

    # Branch was created inside the sandbox — but now by _finalize_mr
    # using mr_author's `branch_name`, NOT pre-implementer. We check for
    # the exact branch name mr_author emitted.
    assert any(
        "git checkout -b d3bs/fix-proj-1-login-timeout" in c
        for c in sandbox.calls
    )
    # The commit inside the sandbox uses mr_author's Conventional-Commits
    # `commit_message` verbatim (escaped via shlex). The `D3bs-Run-Id:`
    # trailer is appended separately by `_finalize_mr`.
    assert any(
        "fix(proj-1): restore 30s login timeout" in c for c in sandbox.calls
    ), f"expected conventional-commit subject in commit call; got: {sandbox.calls}"
    # ...but the push runs on the HOST (H2 fix: keep the PAT out of the container).
    # The sandbox must NOT have executed `git push`.
    assert not any("git push" in c for c in sandbox.calls)
    assert gitlab.pushes == [
        (REPO, Path(sandbox.workspace_path()), "d3bs/fix-proj-1-login-timeout")
    ]

    # Git identity was configured.
    assert any("git config user.email" in c for c in sandbox.calls)

    # T5 fix: orchestrator does NOT close caller-supplied provider clients;
    # they belong to the caller. (A separate test below exercises the
    # owned-client path where we DO close them.)
    assert jira.closed is False
    assert gitlab.closed is False


# ---------- escalation path -----------------------------------------------


async def test_escalated_pipeline_posts_needs_human_and_skips_mr(monkeypatch) -> None:
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox()

    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)
    escalated = PipelineResult(
        pipeline_name="solve_ticket",
        status="escalated",
        error="implementer refused to disable auth",
        stages={
            "implementer": StageResult(
                status="escalated",
                error="asked to disable auth",
                outputs={"escalation_reason": "safety"},
            )
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(escalated)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
    )

    assert result.status == "escalated"
    assert result.mr is None
    # No MR was attempted.
    assert gitlab.created_mrs == []
    # Jira received a needs-human comment, not an MR link.
    assert len(jira.posted) == 1
    _, body = jira.posted[0]
    assert "could not complete" in body.lower()

    # Sandbox still destroyed.
    assert sandbox.destroyed is True


# ---------- warm-clone cache dispatch (regression for M4) ----------------


async def test_no_cache_flag_bypasses_warm_clone(monkeypatch) -> None:
    """With ``use_cache=False`` the orchestrator skips the cache code path
    entirely — no ``ensure_warm_clone`` / ``copy_into`` call — and falls
    back to the original ``gitlab.clone`` into the sandbox workspace.
    """
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox(
        responses={
            "git status --porcelain": ExecResult(0, " M f.py\n", ""),
        }
    )
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    # If the cache path is taken, these will be recorded.
    cache_calls: list[str] = []

    async def fake_ensure(*_a, **_kw):
        cache_calls.append("ensure_warm_clone")
        raise AssertionError("cache was consulted despite use_cache=False")

    async def fake_copy(*_a, **_kw):
        cache_calls.append("copy_into")
        raise AssertionError("cache was consulted despite use_cache=False")

    monkeypatch.setattr(orch_mod, "_ensure_warm_clone", fake_ensure)
    monkeypatch.setattr(orch_mod, "_copy_cache_into", fake_copy)

    pipeline_result = PipelineResult(
        pipeline_name="solve_ticket",
        status="ok",
        stages={
            "mr_author": StageResult(
                status="ok",
                outputs={
                    "title": "t",
                    "body": "b",
                    "branch_name": "d3bs/fix-proj-1-no-cache",
                    "commit_message": "fix(proj-1): no-cache path",
                    "labels": ["d3bs"],
                    "draft": False,
                },
            ),
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(pipeline_result)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
        use_cache=False,
    )

    assert result.status == "merged-ready"
    # Cache path was never touched.
    assert cache_calls == []
    # Cold clone was called once against the sandbox workspace directly.
    assert len(gitlab.clones) == 1
    assert gitlab.clones[0][1] == Path(sandbox.workspace_path())


async def test_cache_failure_falls_back_to_cold_clone(monkeypatch) -> None:
    """When the cache layer raises, the orchestrator must log + fall
    through to ``gitlab.clone`` rather than propagate the exception.
    Broken cache = degraded performance, never a failed solve.
    """
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox(
        responses={"git status --porcelain": ExecResult(0, " M f.py\n", "")}
    )
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    async def failing_ensure(*_a, **_kw):
        raise RuntimeError("disk full / corrupt cache / whatever")

    monkeypatch.setattr(orch_mod, "_ensure_warm_clone", failing_ensure)

    pipeline_result = PipelineResult(
        pipeline_name="solve_ticket",
        status="ok",
        stages={
            "mr_author": StageResult(
                status="ok",
                outputs={
                    "title": "t",
                    "body": "b",
                    "branch_name": "d3bs/fix-proj-1-fallback",
                    "commit_message": "fix(proj-1): fallback path",
                    "labels": ["d3bs"],
                    "draft": False,
                },
            ),
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(pipeline_result)
    )

    # Must complete successfully despite cache raising.
    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
        use_cache=True,
    )

    assert result.status == "merged-ready"
    # Cold clone happened as the fallback.
    assert len(gitlab.clones) == 1


# ---------- correlation-id log adapter (regression for A6 fix) -----------


def test_ticket_log_adapter_prefixes_messages(caplog) -> None:
    """`_ticket_log(ticket_id)` should prepend ``[<ticket_id>]`` to every
    message. Critical for daemon mode where interleaved worker logs would
    otherwise be unusable.
    """
    import logging

    from d3bs.orchestrator import _mr_log, _ticket_log

    with caplog.at_level(logging.INFO, logger="d3bs.orchestrator"):
        log = _ticket_log("ABC-928")
        log.info("fetching ticket")
        log.info("starting sandbox")

        mr_log = _mr_log("4321")
        mr_log.warning("slow fetch: %s", "5s")

    messages = [r.getMessage() for r in caplog.records]
    assert "[ABC-928] fetching ticket" in messages
    assert "[ABC-928] starting sandbox" in messages
    assert "[MR#4321] slow fetch: 5s" in messages


# ---------- requires_human=true path (regression for A1+A2 fix) ----------


async def test_requires_human_true_escalates_without_crashing(monkeypatch) -> None:
    """Regression test for the skip_if hardening pass.

    When `ticket_reader.requires_human=true`, every downstream stage is
    skipped via skip_if. pipeline.status stays "ok" (no actual failures)
    BUT mr_author never ran — `_finalize_mr` would crash on missing
    outputs. The orchestrator must detect this case and escalate cleanly
    via `_post_needs_human` instead.

    Before the fix this test would either (a) crash inside
    ``_resolve_inputs`` when mr_author's inputs tried to resolve
    ``$stages.diff_capture.outputs.diff``, or (b) crash inside
    ``_finalize_mr`` reading a missing mr_author stage result.
    """
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox()
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    # Simulate what run_pipeline would produce: ticket_reader succeeded with
    # requires_human=true, every subsequent stage was skipped.
    pipeline_result = PipelineResult(
        pipeline_name="solve_ticket",
        status="ok",
        stages={
            "ticket_reader": StageResult(
                status="ok",
                outputs={
                    "summary": "Ticket is uninterpretable",
                    "acceptance_criteria": [],
                    "entities": [],
                    "requires_human": True,
                    "requires_human_reason": "ticket body is empty and title is 'TBD'",
                },
            ),
            "context_gatherer": StageResult(status="skipped"),
            "implementer": StageResult(status="skipped"),
            "diff_capture": StageResult(status="skipped"),
            "validator": StageResult(status="skipped"),
            "mr_author": StageResult(status="skipped"),
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(pipeline_result)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
    )

    # Escalated, no MR created, Jira comment posted with the reason.
    assert result.status == "escalated"
    assert result.mr is None
    assert gitlab.created_mrs == []
    assert len(jira.posted) == 1
    _, body = jira.posted[0]
    # The ticket_reader's reason flowed through verbatim.
    assert "ticket body is empty" in body.lower() or "tbd" in body.lower()
    # Sandbox lifecycle still clean.
    assert sandbox.destroyed is True


# ---------- failure path --------------------------------------------------


async def test_generic_failure_posts_needs_human(monkeypatch) -> None:
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox()
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    failed = PipelineResult(
        pipeline_name="solve_ticket",
        status="failed",
        error="ticket_reader crashed",
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(failed)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
    )

    assert result.status == "failed"
    assert gitlab.created_mrs == []
    assert any("could not complete" in body.lower() for _, body in jira.posted)
    assert sandbox.destroyed is True


# ---------- sandbox cleanup on unexpected exception -----------------------


async def test_sandbox_destroyed_even_on_unexpected_exception(monkeypatch) -> None:
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox()
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    async def boom(*args, **kwargs):
        raise RuntimeError("fake crash inside pipeline")

    monkeypatch.setattr(orch_mod, "run_pipeline", boom)

    with pytest.raises(RuntimeError, match="fake crash"):
        await solve_ticket(
            "PROJ-1",
            repo=REPO,
            config=_config(),
            jira=jira,  # type: ignore[arg-type]
            gitlab=gitlab,  # type: ignore[arg-type]
        )
    # The key guarantee: `finally` block ran.
    assert sandbox.destroyed is True


# ---------- draft MR path -------------------------------------------------


async def test_draft_mr_when_validation_failed(monkeypatch) -> None:
    jira = FakeJira(ticket=_ticket())
    gitlab = FakeGitLab()
    sandbox = FakeSandbox(
        responses={"git status --porcelain": ExecResult(0, "", "")}  # nothing to commit
    )
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **kwargs: sandbox)

    pipeline_result = PipelineResult(
        pipeline_name="solve_ticket",
        status="ok",
        stages={
            "mr_author": StageResult(
                status="ok",
                outputs={
                    "title": "Fix login (WIP)",
                    "body": "tests did not pass",
                    # Same required fields as above; see comment there.
                    "branch_name": "d3bs/fix-proj-1-login",
                    "commit_message": "fix(proj-1): guard login against timeout",
                    "labels": ["d3bs", "needs-human"],
                    "draft": True,
                },
            ),
        },
    )
    monkeypatch.setattr(
        orch_mod, "run_pipeline", _make_fake_pipeline_runner(pipeline_result)
    )

    result = await solve_ticket(
        "PROJ-1",
        repo=REPO,
        config=_config(),
        jira=jira,  # type: ignore[arg-type]
        gitlab=gitlab,  # type: ignore[arg-type]
    )

    assert result.status == "merged-ready"
    assert gitlab.created_mrs[0]["draft"] is True
    # Jira comment mentions draft status.
    _, body = jira.posted[0]
    assert "draft" in body.lower()


# ---------- config_from_env missing vars ---------------------------------


def test_config_from_env_raises_when_missing() -> None:
    from d3bs.core.config import ConfigError, config_from_env

    with pytest.raises(ConfigError, match="Missing required"):
        config_from_env(env={})


def test_config_from_env_builds_config_from_full_env() -> None:
    from d3bs.core.config import config_from_env

    cfg = config_from_env(
        env={
            "JIRA_URL": "https://jira.x",
            "JIRA_EMAIL": "me@x.com",
            "JIRA_TOKEN": "tok",
            "GITLAB_URL": "https://gitlab.x",
            "GITLAB_TOKEN": "gtok",
        }
    )
    assert cfg.providers["jira"].auth.type == "basic"
    assert cfg.providers["gitlab"].auth.token == "gtok"


def test_config_from_env_bearer_auth_when_no_email() -> None:
    from d3bs.core.config import config_from_env

    cfg = config_from_env(
        env={
            "JIRA_URL": "https://jira.x",
            "JIRA_TOKEN": "pat",
            "GITLAB_URL": "https://gitlab.x",
            "GITLAB_TOKEN": "gtok",
        }
    )
    assert cfg.providers["jira"].auth.type == "bearer"
    assert cfg.providers["jira"].auth.token == "pat"


# ===========================================================================
#  S1 (round-2 audit) — repo.host validated against the configured GitLab
#  host (credential-exfil defence)
#  T5 (round-2 audit) — orchestrator only closes clients it created itself
#  (folded from test_audit_round2.py — Phase 4.4 / M22 test-file fold)
# ===========================================================================


async def test_s1_rejects_repo_host_not_matching_gitlab_url() -> None:
    from d3bs.core.config import ConfigError

    config = _config()
    bad_repo = RepoRef(host="evil.com", namespace="a", name="b")
    with pytest.raises(ConfigError, match="does not match configured GitLab host"):
        await solve_ticket("X-1", repo=bad_repo, config=config)


def test_s1_accepts_matching_host_with_port_in_config() -> None:
    """A URL `https://gitlab.example.com:8443` with repo `gitlab.example.com`
    matches — port is stripped for comparison."""
    from d3bs.orchestrator import _host_of, _normalize_host

    assert _host_of("https://gitlab.example.com:8443") == "gitlab.example.com"
    assert _normalize_host("gitlab.example.com") == "gitlab.example.com"
    assert _normalize_host("https://gitlab.example.com") == "gitlab.example.com"


async def test_t5_orchestrator_closes_only_its_own_clients(monkeypatch) -> None:
    """When jira/gitlab are NOT supplied by caller, orchestrator builds them
    and MUST close them. When supplied (test_happy_path_* above), MUST NOT
    close — `closed is False` for the caller-supplied `FakeJira`/`FakeGitLab`
    is already asserted there; this covers the owned-client path."""
    config = _config()

    # Track every Jira / GitLab client the orchestrator creates.
    created_clients: list[object] = []

    class _TrackedJira:
        closed = False

        def __init__(self, _cfg) -> None:
            created_clients.append(self)
            self.closed = False

        async def fetch(self, _id):
            return Ticket(id="PROJ-1", title="t", body="", labels=[], status="O")

        async def post_comment(self, _id, _body):
            pass

        async def aclose(self):
            self.closed = True

    class _TrackedGitLab:
        closed = False

        def __init__(self, _cfg) -> None:
            created_clients.append(self)
            self.closed = False

        def branch_name(self, _ticket, max_slug_len=40):
            return "d3bs/t-slug"

        async def clone(self, _repo, dest, branch=None):
            pass

        async def aclose(self):
            self.closed = True

    monkeypatch.setattr(orch_mod, "JiraClient", _TrackedJira)
    monkeypatch.setattr(orch_mod, "GitLabClient", _TrackedGitLab)
    monkeypatch.setattr(orch_mod, "DockerSandbox", lambda **_kw: FakeSandbox())
    monkeypatch.setattr(
        orch_mod,
        "run_pipeline",
        _make_fake_pipeline_runner(PipelineResult(pipeline_name="solve_ticket", status="ok")),
    )

    # Scenario: no jira/gitlab passed → orchestrator creates them → must close.
    # Pipeline returns `ok` with NO stage results; orchestrator's
    # "mr_author missing / skipped → escalate" branch (post-A1+A2 hardening)
    # routes cleanly through `_post_needs_human` + returns status="escalated".
    # The finally block runs regardless, closing owned clients.
    result = await solve_ticket("PROJ-1", repo=REPO, config=config)
    assert result.status == "escalated", (
        "missing mr_author stage should route to requires_human escalation, "
        "not to _finalize_mr"
    )

    # Exactly one Jira and one GitLab should have been created, both closed.
    assert len(created_clients) == 2
    assert all(getattr(c, "closed", None) is True for c in created_clients)
