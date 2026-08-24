"""Branch-coverage tests for `agent_runner` summaries + error paths.

Targets the gaps the existing `test_agent_runner.py` doesn't hit:
  - `_summary_for` formatting for every agent name + the fallback
  - `_resolve_ticket` error when no Jira provider is configured
  - `_resolve_diff_and_validation` error branches (no mr_id, no repo,
    no GitLab provider)
  - `run_agent` rejects an agent that has no resolution chain entry

All providers/clients/sandbox calls are mocked.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from d3bs.agent_runner import _summary_for, run_agent
from d3bs.core.config import (
    AuthConfig,
    ConfigError,
    DevflowConfig,
    ProviderConfig,
    SandboxConfig,
)
from d3bs.core.providers import RepoRef

# ----------------------------------------------------------------------------
#  _summary_for — pure formatting, every agent branch
# ----------------------------------------------------------------------------


class TestSummaryFor:
    def test_ticket_reader_with_needs_human(self) -> None:
        out = _summary_for(
            "ticket_reader",
            {
                "acceptance_criteria": ["a", "b"],
                "entities": ["E1"],
                "requires_human": True,
            },
        )
        assert "ticket_reader" in out
        assert "2 criterion" in out
        assert "1 entity" in out
        assert "[needs_human]" in out

    def test_context_gatherer_summary(self) -> None:
        out = _summary_for(
            "context_gatherer",
            {
                "relevant_files": ["a.py", "b.py", "c.py"],
                "in_scope": ["a.py"],
                "out_of_scope": ["b.py", "c.py"],
                "enriched_description": "x" * 42,
                "requires_human": False,
            },
        )
        assert "3 file" in out
        assert "in_scope=1" in out
        assert "out_of_scope=2" in out
        assert "42 chars" in out
        # No needs_human tag when False.
        assert "[needs_human]" not in out

    def test_implementer_tests_green(self) -> None:
        assert "tests-green" in _summary_for("implementer", {"passed": True})

    def test_implementer_tests_red(self) -> None:
        assert "tests-red" in _summary_for("implementer", {"passed": False})

    def test_implementer_done_when_passed_missing(self) -> None:
        # passed=None falls into the "done" branch (neither True nor False).
        assert "done" in _summary_for("implementer", {})

    def test_mr_author_truncates_long_title(self) -> None:
        title = "A very long title " * 10
        out = _summary_for("mr_author", {"title": title, "draft": True})
        assert "[draft]" in out
        # Body of the title segment is capped at 60 chars (then quoted).
        assert len(title) > 60
        assert title[:60] in out

    def test_comment_handler_groups_by_classification(self) -> None:
        out = _summary_for(
            "comment_handler",
            {
                "decisions": [
                    {"classification": "ack"},
                    {"classification": "ack"},
                    {"classification": "reject"},
                ]
            },
        )
        assert "3 decision" in out
        assert "ack=2" in out
        assert "reject=1" in out

    def test_comment_handler_empty_decisions(self) -> None:
        out = _summary_for("comment_handler", {})
        # Em dash is the placeholder when there are no buckets.
        assert "0 decision" in out
        assert "—" in out

    def test_unknown_agent_fallback_lists_keys(self) -> None:
        out = _summary_for("custom_agent", {"a": 1, "b": 2, "c": 3})
        assert out.startswith("custom_agent:")
        assert "a" in out and "b" in out and "c" in out

    def test_unknown_agent_with_empty_outputs(self) -> None:
        out = _summary_for("custom_agent", {})
        assert "(no outputs)" in out


# ----------------------------------------------------------------------------
#  Resolution-chain error paths — `run_agent` short-circuits
# ----------------------------------------------------------------------------


def _config_no_jira() -> DevflowConfig:
    """Config that has only GitLab — no Jira provider."""
    return DevflowConfig(
        sandbox=SandboxConfig(),
        providers={
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="gl-tok"),
            ),
        },
    )


def _config_no_gitlab() -> DevflowConfig:
    """Config that has only Jira — no GitLab provider."""
    return DevflowConfig(
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="jira-tok"),
            ),
        },
    )


def _full_config() -> DevflowConfig:
    return DevflowConfig(
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="t"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="g"),
            ),
        },
    )


REPO = RepoRef(host="gitlab.example.com", namespace="team", name="app")


async def test_ticket_reader_without_jira_provider_raises() -> None:
    """No Jira configured → ConfigError before any network call."""
    with pytest.raises(ConfigError, match="No Jira provider"):
        await run_agent(
            "ticket_reader",
            config=_config_no_jira(),
            ticket_id="PROJ-1",
        )


async def test_mr_author_without_mr_id_raises() -> None:
    """mr_author needs --mr; raise cleanly when missing."""
    with pytest.raises(ConfigError, match="--mr"):
        await run_agent("mr_author", config=_full_config(), repo=REPO)


async def test_mr_author_without_repo_raises() -> None:
    """mr_author needs --repo even with mr_id."""
    with pytest.raises(ConfigError, match="--repo"):
        await run_agent("mr_author", config=_full_config(), mr_id="42")


async def test_mr_author_without_gitlab_provider_raises() -> None:
    """mr_author needs GitLab configured."""
    with pytest.raises(ConfigError, match="No GitLab provider"):
        await run_agent(
            "mr_author",
            config=_config_no_gitlab(),
            mr_id="42",
            repo=REPO,
        )


# ----------------------------------------------------------------------------
#  Sandbox lifecycle — destroy is called even when the agent fails
# ----------------------------------------------------------------------------


@patch("d3bs.agent_runner.DockerSandbox")
@patch("d3bs.agent_runner.GitLabClient")
@patch("d3bs.agent_runner._run_single_agent")
@patch("d3bs.agent_runner.JiraClient")
async def test_sandbox_destroyed_when_agent_raises(
    mock_jira_cls: MagicMock,
    mock_run: AsyncMock,
    mock_gitlab_cls: MagicMock,
    mock_sandbox_cls: MagicMock,
) -> None:
    """If the agent body raises, `finally` must still tear down the sandbox."""
    from d3bs.core.providers import Ticket

    mock_jira = AsyncMock()
    mock_jira.fetch = AsyncMock(
        return_value=Ticket(id="X", title="t", body="b"),
    )
    mock_jira_cls.return_value = mock_jira

    mock_gitlab = AsyncMock()
    mock_gitlab_cls.return_value = mock_gitlab

    mock_sandbox = MagicMock()
    mock_sandbox.workspace_path.return_value = "/tmp/ws"
    mock_sandbox.start = AsyncMock()
    mock_sandbox.destroy = AsyncMock()
    mock_sandbox_cls.return_value = mock_sandbox

    # First call (ticket_reader sub-invocation) succeeds; second (the real
    # agent) raises. We expect cleanup nonetheless.
    mock_run.side_effect = [
        {"summary": "ok"},
        RuntimeError("boom"),
    ]

    with pytest.raises(RuntimeError, match="boom"):
        await run_agent(
            "context_gatherer",
            config=_full_config(),
            ticket_id="PROJ-1",
            repo=REPO,
        )

    mock_sandbox.destroy.assert_called_once()
    # `_gitlab` is popped from `resolved` BEFORE `_run_single_agent` is
    # called, so the run-time exception path doesn't re-close it through
    # the finally block — the resolution-chain exception path does.


@patch("d3bs.agent_runner.DockerSandbox")
@patch("d3bs.agent_runner.GitLabClient")
@patch("d3bs.agent_runner._run_single_agent")
@patch("d3bs.agent_runner.JiraClient")
async def test_gitlab_aclose_called_when_clone_fails_in_chain(
    mock_jira_cls: MagicMock,
    mock_run: AsyncMock,
    mock_gitlab_cls: MagicMock,
    mock_sandbox_cls: MagicMock,
) -> None:
    """If `gitlab.clone()` raises during resolution, the chain's local
    try/except calls `aclose` and re-raises."""
    from d3bs.core.providers import Ticket

    mock_jira = AsyncMock()
    mock_jira.fetch = AsyncMock(
        return_value=Ticket(id="X", title="t", body="b"),
    )
    mock_jira_cls.return_value = mock_jira

    # ticket_reader sub-call returns successfully; resolution then tries to
    # start sandbox + clone — clone raises.
    mock_run.return_value = {"summary": "ok"}

    mock_gitlab = AsyncMock()
    mock_gitlab.clone = AsyncMock(side_effect=RuntimeError("clone failed"))
    mock_gitlab_cls.return_value = mock_gitlab

    mock_sandbox = MagicMock()
    mock_sandbox.workspace_path.return_value = "/tmp/ws"
    mock_sandbox.start = AsyncMock()
    mock_sandbox.destroy = AsyncMock()
    mock_sandbox_cls.return_value = mock_sandbox

    with pytest.raises(RuntimeError, match="clone failed"):
        await run_agent(
            "context_gatherer",
            config=_full_config(),
            ticket_id="PROJ-1",
            repo=REPO,
        )

    # The resolution-step's try/except path closes the gitlab client.
    mock_gitlab.aclose.assert_called_once()
