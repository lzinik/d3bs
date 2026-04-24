"""Tests for agent_runner.py — single-agent invocations with resolution chains.

All tests mock providers + sandbox + DefaultStageRunner so they run
instantly with no network, no Docker, no Claude tokens.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from d3bs.agent_runner import run_agent
from d3bs.core.config import (
    AuthConfig,
    ConfigError,
    DevflowConfig,
    ProviderConfig,
    SandboxConfig,
)
from d3bs.core.pipeline import StageResult
from d3bs.core.providers import RepoRef, Ticket


def _config() -> DevflowConfig:
    return DevflowConfig(
        sandbox=SandboxConfig(),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="jira-tok"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="gl-tok"),
            ),
        },
    )


REPO = RepoRef(host="gitlab.example.com", namespace="team", name="app")


def _fake_ticket() -> Ticket:
    return Ticket(
        id="PROJ-1",
        title="Fix login",
        body="Timeout issue",
        labels=["bug"],
        status="Open",
    )


# ---------- ticket_reader --------------------------------------------------


@patch("d3bs.agent_runner._run_single_agent")
@patch("d3bs.agent_runner.JiraClient")
async def test_ticket_reader_fetches_ticket_and_runs(
    mock_jira_cls: MagicMock,
    mock_run: AsyncMock,
) -> None:
    """ticket_reader resolution: fetch ticket from Jira → run agent."""
    mock_jira = AsyncMock()
    mock_jira.fetch = AsyncMock(return_value=_fake_ticket())
    mock_jira_cls.return_value = mock_jira
    mock_run.return_value = {"summary": "fix login", "requires_human": False}

    result = await run_agent(
        "ticket_reader",
        config=_config(),
        ticket_id="PROJ-1",
    )

    assert result["summary"] == "fix login"
    mock_jira.fetch.assert_called_once_with("PROJ-1")
    mock_jira.aclose.assert_called_once()


@patch("d3bs.agent_runner._run_single_agent")
async def test_ticket_reader_json_override_skips_jira(mock_run: AsyncMock) -> None:
    """If ticket is in json_overrides, Jira is never called."""
    mock_run.return_value = {"summary": "from override"}

    result = await run_agent(
        "ticket_reader",
        config=_config(),
        json_overrides={"ticket": {"id": "X", "title": "override"}},
    )

    assert result["summary"] == "from override"


async def test_ticket_reader_no_ticket_id_raises() -> None:
    with pytest.raises(ConfigError, match="--ticket"):
        await run_agent("ticket_reader", config=_config())


# ---------- context_gatherer -----------------------------------------------


@patch("d3bs.agent_runner.DockerSandbox")
@patch("d3bs.agent_runner.GitLabClient")
@patch("d3bs.agent_runner._run_single_agent")
@patch("d3bs.agent_runner.JiraClient")
async def test_context_gatherer_full_resolution_chain(
    mock_jira_cls: MagicMock,
    mock_run: AsyncMock,
    mock_gitlab_cls: MagicMock,
    mock_sandbox_cls: MagicMock,
) -> None:
    """context_gatherer needs: ticket → ticket_reader → sandbox → clone."""
    # Jira returns a ticket.
    mock_jira = AsyncMock()
    mock_jira.fetch = AsyncMock(return_value=_fake_ticket())
    mock_jira_cls.return_value = mock_jira

    # GitLab clone succeeds.
    mock_gitlab = AsyncMock()
    mock_gitlab_cls.return_value = mock_gitlab

    # Sandbox starts. workspace_path() is sync; use MagicMock for it.
    mock_sandbox = MagicMock()
    mock_sandbox.workspace_path.return_value = "/tmp/ws"
    mock_sandbox.start = AsyncMock()
    mock_sandbox.destroy = AsyncMock()
    mock_sandbox_cls.return_value = mock_sandbox

    # First _run_single_agent call = ticket_reader; second = context_gatherer.
    mock_run.side_effect = [
        {"summary": "ticket analysis", "requires_human": False},
        {"relevant_files": ["/tmp/ws/a.py"], "proposed_approach": "edit a.py"},
    ]

    result = await run_agent(
        "context_gatherer",
        config=_config(),
        ticket_id="PROJ-1",
        repo=REPO,
    )

    assert result["relevant_files"] == ["/tmp/ws/a.py"]
    # Two _run_single_agent calls (ticket_reader + context_gatherer).
    assert mock_run.call_count == 2
    # Sandbox started and destroyed.
    mock_sandbox.start.assert_called_once()
    mock_sandbox.destroy.assert_called_once()


# ---------- mr_author ------------------------------------------------------


@patch("d3bs.agent_runner._run_single_agent")
@patch("d3bs.agent_runner.GitLabClient")
async def test_mr_author_fetches_diff_from_gitlab(
    mock_gitlab_cls: MagicMock,
    mock_run: AsyncMock,
) -> None:
    """mr_author resolution: fetch MR diff from GitLab → run agent."""
    import httpx

    mock_gitlab = MagicMock()
    mock_client = AsyncMock()
    mock_gitlab._get_client.return_value = mock_client
    mock_gitlab.aclose = AsyncMock()
    mock_gitlab_cls.return_value = mock_gitlab

    # Mock the /changes endpoint — include `request=` so raise_for_status works.
    mock_resp = httpx.Response(
        200,
        json={
            "title": "Fix login",
            "description": "Closes PROJ-1",
            "web_url": "https://gitlab.example.com/team/app/-/merge_requests/42",
            "changes": [
                {"diff": "--- a/auth.py\n+++ b/auth.py\n+fix"},
            ],
        },
        request=httpx.Request("GET", "https://gitlab.example.com/"),
    )
    mock_client.get = AsyncMock(return_value=mock_resp)
    mock_run.return_value = {"title": "Fix login timeout", "body": "## Summary\n..."}

    result = await run_agent(
        "mr_author",
        config=_config(),
        mr_id="42",
        repo=REPO,
    )

    assert result["title"] == "Fix login timeout"
    mock_gitlab.aclose.assert_called_once()


# ---------- unknown agent --------------------------------------------------


async def test_unknown_agent_raises() -> None:
    with pytest.raises(ConfigError, match="Unknown agent"):
        await run_agent("nonexistent", config=_config())


# ---------- json_overrides short-circuits everything ----------------------


@patch("d3bs.agent_runner._run_single_agent")
async def test_full_json_override_skips_all_resolution(mock_run: AsyncMock) -> None:
    """Passing all needed keys in json_overrides should skip provider calls."""
    mock_run.return_value = {"title": "manual", "body": "b"}

    result = await run_agent(
        "mr_author",
        config=_config(),
        json_overrides={
            "ticket": {"id": "X", "title": "t"},
            "diff": "some diff",
            "validation": {"passed": True},
        },
    )
    assert result["title"] == "manual"


# ---------- mini-pipelines registered -------------------------------------


def test_mini_pipelines_in_registry() -> None:
    from d3bs.pipelines import BUILTIN_PIPELINES

    assert "analyze" in BUILTIN_PIPELINES
    assert "explore" in BUILTIN_PIPELINES
    assert "enrich_mr" in BUILTIN_PIPELINES
    assert len(BUILTIN_PIPELINES["analyze"]["stages"]) == 1
    assert len(BUILTIN_PIPELINES["explore"]["stages"]) == 2
    assert len(BUILTIN_PIPELINES["enrich_mr"]["stages"]) == 1
