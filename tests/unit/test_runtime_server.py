"""d3bs-runtime MCP server: in-memory Client round-trips for every tool family."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from mcp import Client

from d3bs.core.config import AuthConfig, DevflowConfig, ProviderConfig
from d3bs.runtime.server import build_server
from d3bs.runtime.state import RunStateFile

# ---------------------------------------------------------------------------
#  Helpers
# ---------------------------------------------------------------------------


def _config() -> DevflowConfig:
    return DevflowConfig(
        providers={
            "github": ProviderConfig(
                url="https://api.github.com",
                auth=AuthConfig(type="bearer", token="gh-test"),
            ),
        }
    )


def _github_mock() -> Any:
    gh = MagicMock()
    gh.fetch_mr_state = AsyncMock(
        return_value={"state": "merged", "has_conflicts": False,
                      "merge_status": "clean", "approved": None}
    )
    gh.latest_pipeline_status = AsyncMock(return_value="success")
    gh.post_mr_comment = AsyncMock(return_value=None)
    return gh


def _server(tmp_path: Path, providers: dict[str, Any] | None = None):
    return build_server(
        config=_config(),
        providers=providers if providers is not None else {"github": _github_mock()},
        state=RunStateFile(tmp_path / ".d3bs-run.json"),
        # Pin the workspace root to tmp_path so tests' own repo dirs
        # (always under tmp_path) resolve as "inside the root" (C1).
        workspace_root=tmp_path,
    )


def _text(result: Any) -> str:
    return "".join(b.text for b in result.content if getattr(b, "type", "") == "text")


DIAG_ARGS = {
    "summary": "CI is red because the branch has merge conflicts with main.",
    "likely_cause": "conflicts",
    "suggested_commands": [],
    "confidence": "high",
}


# ---------------------------------------------------------------------------
#  Surface + validate_output
# ---------------------------------------------------------------------------


async def test_tool_inventory(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:
        tools = {t.name for t in (await client.list_tools()).tools}
    assert {
        "validate_output", "checkpoint_init", "checkpoint_node", "checkpoint_read",
        "repo_check_mr", "repo_post_mr_comment", "jira_fetch_ticket",
        "jira_post_comment", "jira_link_mr", "git_create_branch",
        "git_commit_all", "gitlab_push_branch", "gitlab_create_mr",
    } <= tools
    # C1: the run_action escape hatch (raw action name + args forwarded
    # straight to the registry) is gone — every action a pack needs is one
    # of the 9 curated tools above.
    assert "run_action" not in tools


async def test_validate_output_ok_and_exact_bounce(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:
        ok = await client.call_tool("validate_output",
                                    {"tool": "record_ci_diagnosis", "args": DIAG_ARGS})
        assert _text(ok) == "Valid record_ci_diagnosis output. Persist it with checkpoint_node."
        assert not ok.is_error

        # full mcp__d3bs__ name equivalent
        ok2 = await client.call_tool(
            "validate_output",
            {"tool": "mcp__d3bs__record_ci_diagnosis", "args": DIAG_ARGS},
        )
        assert not ok2.is_error

        bounce = await client.call_tool(
            "validate_output", {"tool": "record_ci_diagnosis", "args": {"summary": "x"}}
        )
        text = _text(bounce)
        assert not bounce.is_error  # bounce is a RESULT the model retries against
        assert text.startswith("Invalid arguments — fix these and retry:")
        assert "Do NOT call with the same arguments again." in text

        unknown = await client.call_tool(
            "validate_output", {"tool": "record_nothing", "args": {}}
        )
        assert unknown.is_error
        assert "unknown recorder" in _text(unknown)


# ---------------------------------------------------------------------------
#  Checkpoint protocol over MCP
# ---------------------------------------------------------------------------


async def test_checkpoint_cycle_over_mcp(tmp_path: Path) -> None:
    server = _server(tmp_path)
    async with Client(server) as client:
        init = await client.call_tool(
            "checkpoint_init",
            {"workflow": "ci_babysitter", "inputs": {"mr_id": "7"},
             "limits": {"max_node_executions": 2}},
        )
        state = init.structured_content
        assert state["status"] == "running" and state["trigger"] == {"mr_id": "7"}

        node = await client.call_tool(
            "checkpoint_node",
            {"node_id": "check", "status": "ok", "outputs": {"mr_state": "merged"}},
        )
        assert node.structured_content["recorded"] is True

        node2 = await client.call_tool(
            "checkpoint_node",
            {"node_id": "check", "status": "ok", "run_status": "done"},
        )
        sc = node2.structured_content
        assert sc["budget_exceeded"] is True and "stop now" in sc["warning"]
        assert sc["run_status"] == "done"

        view = await client.call_tool("checkpoint_read", {})
        assert view.structured_content["nodes"]["check"]["executions"] == 2
        assert view.structured_content["status"] == "done"


async def test_checkpoint_errors_pass_through(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "checkpoint_node", {"node_id": "check", "status": "ok"}
        )
        assert result.is_error
        assert "checkpoint_init first" in _text(result)


async def test_checkpoint_next_legacy_mode(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:
        no_run = await client.call_tool("checkpoint_next", {})
        assert no_run.structured_content["status"] == "no_run"
        assert no_run.structured_content["eligible"] == []

        await client.call_tool("checkpoint_init", {"workflow": "wf"})
        await client.call_tool("checkpoint_node", {"node_id": "check", "status": "ok"})
        view = await client.call_tool("checkpoint_next", {})
        sc = view.structured_content
        assert sc["status"] == "running"
        assert sc["last_node"] == "check"
        assert sc["eligible"] == []  # no graph loaded -> nothing to derive


# ---------------------------------------------------------------------------
#  Graph mode (--workflow) over MCP
# ---------------------------------------------------------------------------


def _graph_server(tmp_path: Path):
    from d3bs.core.workflow.schema import load_workflow_doc
    from d3bs.runtime.graph import GraphGuide
    from tests.unit.test_runtime_graph import DEMO_DOC

    guide = GraphGuide(load_workflow_doc(DEMO_DOC))
    return build_server(
        config=_config(),
        providers={"github": _github_mock()},
        state=RunStateFile(tmp_path / ".d3bs-run.json", guide=guide),
        workspace_root=tmp_path,
    )


async def test_graph_mode_checkpoint_cycle_over_mcp(tmp_path: Path) -> None:
    async with Client(_graph_server(tmp_path)) as client:
        init = await client.call_tool(
            "checkpoint_init", {"workflow": "graph_demo", "inputs": {"target": "t"}}
        )
        assert init.structured_content["eligible"] == ["check"]

        # out-of-order: `fix` is not eligible before `check` has been recorded
        bad = await client.call_tool("checkpoint_node", {"node_id": "fix", "status": "ok"})
        assert bad.is_error
        # the refusal names a concrete recovery call, not just a fact
        assert "node_id='check'" in _text(bad)
        assert "eligible node id(s): ['check']" in _text(bad)

        ok = await client.call_tool(
            "checkpoint_node",
            {"node_id": "check", "status": "ok", "outputs": {"state": "merged"}},
        )
        sc = ok.structured_content
        assert sc["next"] == ["done"]
        assert sc["run_status"] == "done"  # terminal sentinel auto-detected

        nxt = await client.call_tool("checkpoint_next", {})
        assert nxt.structured_content["status"] == "done"
        assert nxt.structured_content["eligible"] == []


async def test_graph_mode_init_rejects_missing_required_input(tmp_path: Path) -> None:
    async with Client(_graph_server(tmp_path)) as client:
        result = await client.call_tool("checkpoint_init", {"workflow": "graph_demo"})
        assert result.is_error
        assert "missing required trigger inputs" in _text(result)


# ---------------------------------------------------------------------------
#  Action wrappers
# ---------------------------------------------------------------------------


async def test_repo_check_mr_through_mcp(tmp_path: Path) -> None:
    gh = _github_mock()
    async with Client(_server(tmp_path, providers={"github": gh})) as client:
        result = await client.call_tool(
            "repo_check_mr",
            {"repo_host": "github.com", "repo_path": "lzinik/d3bs", "mr_id": "7"},
        )
        sc = result.structured_content
    assert sc["mr_state"] == "merged" and sc["ci_status"] == "success"
    assert sc["provider"] == "github"
    gh.fetch_mr_state.assert_awaited_once()


async def test_missing_provider_clear_error(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:  # github-only providers
        result = await client.call_tool("jira_fetch_ticket", {"ticket_id": "PROJ-1"})
    assert result.is_error
    assert "provider 'jira' is not configured" in _text(result)


async def test_git_tools_against_real_repo(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    import subprocess

    def git(*args: str) -> None:
        subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)

    git("init", "-q")
    git("config", "user.email", "t@example.com")
    git("config", "user.name", "T")
    (repo / "f.txt").write_text("v1")
    git("add", "-A")
    git("commit", "-q", "-m", "init")

    server = _server(tmp_path)
    async with Client(server) as client:
        await client.call_tool("checkpoint_init", {"workflow": "wf"})
        run_id = (await client.call_tool("checkpoint_read", {})).structured_content["run_id"]

        branch = await client.call_tool(
            "git_create_branch", {"workspace": str(repo), "branch": "d3bs/x-1"}
        )
        assert branch.structured_content["branch"] == "d3bs/x-1"

        (repo / "f.txt").write_text("v2")
        commit = await client.call_tool(
            "git_commit_all", {"workspace": str(repo), "message": "fix: x"}
        )
        assert commit.structured_content == {"committed": True, "already_committed": False}

        log = subprocess.run(
            ["git", "log", "-1", "--pretty=%B"], cwd=repo, capture_output=True, text=True
        ).stdout
        assert f"D3bs-Run-Id: {run_id}" in log  # trailer keys on the EXPORT run id

        again = await client.call_tool(
            "git_commit_all", {"workspace": str(repo), "message": "fix: x"}
        )
        assert again.structured_content["already_committed"] is True


async def test_run_action_is_not_a_callable_tool(tmp_path: Path) -> None:
    """C1: the run_action escape hatch (raw action name + args forwarded
    to the registry — how an attacker-controlled run_id reached
    git_commit_all's shell string) was removed outright, not allowlisted."""
    gh = _github_mock()
    async with Client(_server(tmp_path, providers={"github": gh})) as client:
        result = await client.call_tool(
            "run_action",
            {"action": "repo.post_mr_comment",
             "args": {"repo_host": "github.com", "repo_path": "a/b",
                      "mr_id": "1", "body": "hi"}},
        )
    assert result.is_error
    assert "Unknown tool" in _text(result) or "run_action" in _text(result)


async def test_git_tool_workspace_outside_pinned_root_refused(tmp_path: Path) -> None:
    """C1: the sidecar pins a workspace root at startup; a workspace path
    outside that root — however the harness's model came up with it — is
    refused, not executed."""
    root = tmp_path / "pack"
    root.mkdir()
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    import subprocess

    subprocess.run(["git", "init", "-q"], cwd=outside, check=True, capture_output=True)

    server = build_server(
        config=_config(),
        providers={"github": _github_mock()},
        state=RunStateFile(root / ".d3bs-run.json"),
        workspace_root=root,
    )
    async with Client(server) as client:
        result = await client.call_tool(
            "git_create_branch", {"workspace": str(outside), "branch": "b"}
        )
    assert result.is_error
    assert "outside the pinned root" in _text(result)


async def test_git_tool_bad_workspace_path(tmp_path: Path) -> None:
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "git_create_branch",
            {"workspace": str(tmp_path / "ghost"), "branch": "b"},
        )
    assert result.is_error
    assert "not an existing directory" in _text(result)


# ---------------------------------------------------------------------------
#  Generic actions (PR 5.3 -> PR 5.7 sidecar wrappers): http_fetch,
#  http_request, shell_run. Loopback-only local http.server, same knobs
#  core/urlpolicy.py documents (see test_workflow_generic_actions.py).
#  No mcp_call wrapper exists (out of scope) — checked via tool_inventory.
# ---------------------------------------------------------------------------

class _EchoHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _send(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _route(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        if self.path == "/ok-json":
            self._send(200, b'{"hello": "world"}', {"Content-Type": "application/json"})
        elif self.path == "/echo-request":
            payload = {"method": self.command, "body": body.decode("utf-8", "replace")}
            self._send(200, json.dumps(payload).encode(), {"Content-Type": "application/json"})
        else:
            self._send(404, b"unrouted")

    do_GET = _route
    do_HEAD = _route
    do_POST = _route


@pytest.fixture
def http_server() -> Any:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _EchoHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        thread.join(timeout=5)


@pytest.fixture(autouse=True)
def _egress_allow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HTTP", "1")
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "127.0.0.1,localhost")


async def test_http_fetch_through_mcp(tmp_path: Path, http_server: int) -> None:
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "http_fetch", {"url": f"http://127.0.0.1:{http_server}/ok-json"}
        )
    assert not result.is_error
    sc = result.structured_content
    assert sc["status"] == 200
    assert sc["json"] == {"hello": "world"}


async def test_http_request_post_through_mcp(tmp_path: Path, http_server: int) -> None:
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "http_request",
            {
                "url": f"http://127.0.0.1:{http_server}/echo-request",
                "method": "POST",
                "json": {"a": 1},
            },
        )
    assert not result.is_error
    sc = result.structured_content
    assert sc["json"] == {"method": "POST", "body": '{"a": 1}'}


async def test_http_fetch_egress_blocked_without_allowlist(
    tmp_path: Path, http_server: int, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("D3BS_EGRESS_ALLOW_HTTP", raising=False)
    monkeypatch.delenv("D3BS_EGRESS_ALLOW_HOSTS", raising=False)
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "http_fetch", {"url": f"http://127.0.0.1:{http_server}/ok-json"}
        )
    assert result.is_error


async def test_shell_run_through_mcp(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "shell_run", {"workspace": str(workspace), "argv": ["echo", "hi-from-shell-run"]}
        )
    assert not result.is_error
    sc = result.structured_content
    assert sc["exit_code"] == 0
    assert "hi-from-shell-run" in sc["stdout"]


async def test_shell_run_denied_env_var_rejected(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with Client(_server(tmp_path)) as client:
        result = await client.call_tool(
            "shell_run",
            {"workspace": str(workspace), "argv": ["echo", "hi"], "env": {"PATH": "/evil"}},
        )
    assert result.is_error
    assert "not allowed" in _text(result)


async def test_mcp_call_has_no_sidecar_wrapper(tmp_path: Path) -> None:
    """Deliberate: a second hop of opaque, operator-configured MCP tool
    calls proxied through export mode is out of scope (unlike the other
    three PR 5.3 generic actions, which all got sidecar wrappers)."""
    async with Client(_server(tmp_path)) as client:
        tools = {t.name for t in (await client.list_tools()).tools}
    assert {"http_fetch", "http_request", "shell_run"} <= tools
    assert "mcp_call" not in tools
