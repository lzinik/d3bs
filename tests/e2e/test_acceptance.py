"""End-to-end acceptance test — requires real Jira + GitLab + Docker + Claude.

This is the final gate for Phase 1 milestone 1. It is NOT run in CI; opt in
via:

    D3BS_E2E_ACCEPTANCE=1 \
        JIRA_URL=... JIRA_EMAIL=... JIRA_TOKEN=... \
        GITLAB_URL=... GITLAB_TOKEN=... \
        D3BS_E2E_TICKET=PROJ-123 \
        D3BS_E2E_REPO=team/foo/app \
        .venv/bin/pytest tests/e2e/test_acceptance.py -v -s

What it does:
  1. Instantiate real `JiraClient` + `GitLabClient` against the configured
     staging instances.
  2. Fetch the ticket; abort if it doesn't exist.
  3. Run the full solve pipeline.
  4. Assert `result.status == "merged-ready"` and an MR URL is returned.
  5. Post-test: the opened MR remains on the staging GitLab for human review;
     this test intentionally does NOT clean it up.

What it proves:
  - The end-to-end path from ticket id to opened MR works with real services.
  - Zero-YAML bootstrap (env-only config) produces a runnable system.
  - The Docker sandbox, hook redirection, Claude agents, tool server,
    structured-return contract, and side-effect wiring all cooperate.
"""

from __future__ import annotations

import os

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("D3BS_E2E_ACCEPTANCE") != "1",
    reason=(
        "E2E acceptance test is opt-in via D3BS_E2E_ACCEPTANCE=1 "
        "(consumes Claude tokens, hits real Jira/GitLab)."
    ),
)


@pytest.mark.slow
async def test_solve_real_ticket_opens_real_mr() -> None:
    from d3bs.core.config import config_from_env
    from d3bs.core.providers import RepoRef
    from d3bs.orchestrator import solve_ticket

    ticket_id = os.environ.get("D3BS_E2E_TICKET")
    repo_str = os.environ.get("D3BS_E2E_REPO")
    if not ticket_id or not repo_str:
        pytest.fail(
            "Set D3BS_E2E_TICKET=<key> and D3BS_E2E_REPO=<group/name>"
        )

    # Parse repo into RepoRef. For the acceptance test we only support
    # the `group/name` form plus GITLAB_URL-derived host.
    parts = repo_str.strip("/").split("/")
    if len(parts) < 2:
        pytest.fail(f"D3BS_E2E_REPO must be `group/name`, got {repo_str!r}")
    host = (
        os.environ["GITLAB_URL"]
        .replace("https://", "")
        .replace("http://", "")
        .rstrip("/")
    )
    repo = RepoRef(
        host=host,
        namespace="/".join(parts[:-1]),
        name=parts[-1],
    )

    config = config_from_env()

    result = await solve_ticket(ticket_id, repo=repo, config=config)

    print(f"\n[acceptance] status={result.status}")
    if result.mr:
        print(f"[acceptance] MR: {result.mr.url}")
    if result.error:
        print(f"[acceptance] error: {result.error}")

    assert result.status == "merged-ready", (
        f"Expected merged-ready; got {result.status}. error={result.error}"
    )
    assert result.mr is not None
    assert result.mr.url.startswith("http")
