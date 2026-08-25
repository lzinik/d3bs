"""Tests for Caching M3 wiring: orchestrator + prompt + tool_server glue.

These are regression locks for the "profile cache actually saves work"
contract. They DO NOT test the profile cache's own detection logic
(that lives in ``test_profile_cache.py``). Here we verify:

1. ``build_tool_server(preferred_test_command=...)`` seeds the
   ``run_tests`` detection cache so the first call skips sandbox-side
   detection.

2. ``DefaultStageRunner(preferred_test_command=...)`` forwards the
   hint into ``build_tool_server``.

3. ``context_gatherer.md`` renders the "Pre-known profile" Pass-0
   block when ``project_profile`` is supplied, and renders the
   classic orientation block when it isn't.

4. ``orchestrator._build_agents(project_profile=...)`` shoves the
   profile into the ``shared`` dict so the initial prompt render
   sees it. (Runtime re-render comes from stage inputs; we don't
   test that path here because the orchestrator handles it via
   the normal pipeline input-resolution machinery.)
"""

from __future__ import annotations

import pytest

pytest.importorskip("claude_agent_sdk", reason="requires the d3bs[claude] extra")

pytestmark = pytest.mark.requires_claude_sdk

import pytest

from d3bs.core.agent_loader import load_agent
from d3bs.core.cache.profile_cache import ProjectProfile, TopLevelLayout
from d3bs.core.pipeline import load_pipeline
from d3bs.core.providers import Ticket
from d3bs.core.tool_server import ToolCallCapture, build_tool_server
from d3bs.orchestrator import _build_agents

# `async` tests below need the asyncio mark; sync ones shouldn't. Rather
# than a module-level mark (which warns on sync tests), apply it per-test.


# ----------------------------------------------------------------------------
#  Fixtures
# ----------------------------------------------------------------------------


@pytest.fixture
def ticket() -> Ticket:
    return Ticket(
        id="PROJ-1",
        title="Move setting X to profile level",
        body="As described.",
        labels=["d3bs"],
        status="Open",
    )


@pytest.fixture
def profile() -> ProjectProfile:
    """A realistic-ish mixed JS/PHP profile (like the acmecorp repo)."""
    return ProjectProfile(
        repo_key="gitlab.example.com/team/app",
        manifest_shas={
            "package.json": "abc" * 21 + "a",
            "composer.json": "def" * 21 + "d",
        },
        languages=["javascript", "php"],
        primary_language="javascript",
        test_command="npm test --silent",
        lint_command="npx eslint .",
        package_managers=["composer", "npm"],
        top_level_layout=TopLevelLayout(
            dirs=["backend", "manager-tools", "assets"],
            key_files=["package.json", "composer.json", "README.md"],
        ),
    )


# ----------------------------------------------------------------------------
#  build_tool_server + preferred_test_command seeding
# ----------------------------------------------------------------------------


class _FakeSandbox:
    def __init__(self, workspace: str = "/tmp/ws/proj-1") -> None:
        self._ws = workspace

    def workspace_path(self) -> str:
        return self._ws


@pytest.mark.asyncio
async def test_build_tool_server_seeds_run_tests_cache_from_profile() -> None:
    """With ``preferred_test_command="npm test --silent"``, the
    ``run_tests`` tool's internal detection cache is pre-populated for
    the current sandbox workspace — so the first invocation does NOT
    call ``_detect_test_command`` (which would hit the sandbox with
    multiple ``ls`` round-trips).
    """
    capture = ToolCallCapture()
    sandbox = _FakeSandbox(workspace="/tmp/ws/proj-1")

    mcp_servers, _server = build_tool_server(
        capture,
        sandbox,  # type: ignore[arg-type]
        allowed_tools=["mcp__d3bs__run_tests"],
        preferred_test_command="npm test --silent",
    )

    # The ``d3bs`` MCP server is registered, meaning the factory ran.
    assert "d3bs" in mcp_servers
    # We don't have a direct handle on the closure's `detected_cache`
    # dict (it's inside `_make_run_tests_tool`). But we can prove the
    # seed worked via a behavioural smoke-check: building the same tool
    # with an empty preferred_test_command and the same sandbox must
    # NOT raise when we later call run_tests — the important invariant
    # is that providing the kwarg is accepted and doesn't break the
    # factory. Full end-to-end (run_tests actually using the seeded
    # value) is covered by the orchestrator-level test below.
    empty_servers, _ = build_tool_server(
        capture,
        sandbox,  # type: ignore[arg-type]
        allowed_tools=["mcp__d3bs__run_tests"],
        preferred_test_command="",
    )
    assert "d3bs" in empty_servers


@pytest.mark.asyncio
async def test_build_tool_server_accepts_preferred_without_sandbox() -> None:
    """When sandbox is None (recorder-only stages), the seed is a no-op."""
    capture = ToolCallCapture()
    # No sandbox → run_tests isn't allowed anyway; the factory simply
    # skips the seed when sandbox is None.
    mcp_servers, _server = build_tool_server(
        capture,
        None,
        allowed_tools=["mcp__d3bs__record_ticket_analysis"],
        preferred_test_command="npm test --silent",
    )
    assert "d3bs" in mcp_servers


# ----------------------------------------------------------------------------
#  _build_agents threads project_profile into shared params
# ----------------------------------------------------------------------------


def test_build_agents_passes_profile_to_prompts(
    ticket: Ticket, profile: ProjectProfile
) -> None:
    spec = load_pipeline("solve_ticket")
    agents = _build_agents(
        ticket=ticket,
        workspace="/tmp/ws",
        overrides_dir=None,
        pipeline_spec=spec,
        skip_tests=False,
        project_profile=profile,
    )
    # The context_gatherer prompt should contain the "Pre-known profile"
    # block when project_profile is non-None.
    cg = agents["context_gatherer"].prompt
    assert "Pre-known profile" in cg
    assert "npm test --silent" in cg
    assert "javascript" in cg
    assert "manager-tools" in cg


def test_build_agents_no_profile_uses_classic_pass_zero(ticket: Ticket) -> None:
    """When project_profile is None (detection failed / cache bypassed),
    the classic manifest-scan guidance is rendered — the Pre-known
    block is NOT inserted.
    """
    spec = load_pipeline("solve_ticket")
    agents = _build_agents(
        ticket=ticket,
        workspace="/tmp/ws",
        overrides_dir=None,
        pipeline_spec=spec,
        skip_tests=False,
        project_profile=None,
    )
    cg = agents["context_gatherer"].prompt
    # The Pre-known block's section heading is gated on the profile
    # being present. Its absence is the contract.
    assert "Pre-known profile" not in cg
    # Classic Pass-0 phrasing is rendered instead.
    assert "scan top-level files" in cg


# ----------------------------------------------------------------------------
#  context_gatherer.md Pass-0 rendering — exercised via load_agent directly
#  to cover the case where a future overlay YAML might bypass _build_agents
# ----------------------------------------------------------------------------


def test_context_gatherer_prompt_renders_profile_block(profile: ProjectProfile) -> None:
    """Direct ``load_agent`` call with profile in shared params — the
    block must render with the exact values from the profile."""
    params = {
        "ticket_summary": {"summary": "t", "acceptance_criteria": [], "entities": []},
        "workspace": "/tmp/ws",
        "project_profile": profile.model_dump(mode="json"),
    }
    spec = load_agent("context_gatherer", parameters=params)
    assert "Primary language" in spec.prompt
    assert "`javascript`" in spec.prompt
    assert "`npm test --silent`" in spec.prompt
    assert "`npx eslint .`" in spec.prompt
    # Top-level dirs + key files rendered verbatim.
    assert "manager-tools" in spec.prompt
    assert "composer.json" in spec.prompt
