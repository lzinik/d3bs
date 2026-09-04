"""PR 5.3: the generic actions `http.fetch` / `http.request` / `shell.run`
/ `mcp.call` — idempotency classes, per-hop egress policy, sandbox-only
shell, operator-configured MCP servers.

`http.fetch`/`http.request` are exercised against a real local
`http.server` fixture (loopback only, `D3BS_EGRESS_ALLOW_HTTP=1` +
`D3BS_EGRESS_ALLOW_HOSTS=127.0.0.1,localhost` — the same knobs
`core/urlpolicy.py` documents for exactly this "make my local endpoint
work" case). `mcp.call`'s stdio transport is exercised against a real,
separate MCP server process (`tests/unit/_mcp_echo_server.py`) — not a
mock; a second interpreter actually speaks MCP over stdin/stdout.
"""

from __future__ import annotations

import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from d3bs.core.config import DevflowConfig, MCPServerConfig
from d3bs.core.sandbox import ExecResult
from d3bs.core.workflow.actions import ActionContext, ActionError, ProviderRouter
from d3bs.core.workflow.builtin_actions import (
    http_fetch,
    http_request,
    mcp_call,
    shell_run,
)

_ECHO_SERVER = Path(__file__).parent / "_mcp_echo_server.py"

# ---------------------------------------------------------------------------
#  Shared helpers
# ---------------------------------------------------------------------------


class FakeSandbox:
    def __init__(self, exec_map: dict[str, ExecResult] | None = None) -> None:
        self.cmds: list[tuple[str, float, dict[str, str] | None]] = []
        self.exec_map = exec_map or {}
        self.destroyed = False
        self.started = False

    async def start(self) -> str:
        self.started = True
        return "cid-generic"

    async def destroy(self) -> None:
        self.destroyed = True

    def workspace_path(self) -> str:
        return "/tmp/fake-ws"

    @property
    def container_id(self) -> str:
        return "cid-generic"

    async def exec(
        self, command: str, timeout: float = 60.0, env: Any = None
    ) -> ExecResult:
        self.cmds.append((command, timeout, env))
        for pattern, result in self.exec_map.items():
            if pattern in command:
                return result
        return ExecResult(0, "", "")


def _ctx(*, config: DevflowConfig | None = None, workspace: FakeSandbox | None = None) -> ActionContext:
    cfg = config or DevflowConfig()
    return ActionContext(
        run_id="run-1",
        node_id="n",
        config=cfg,
        providers={},
        router=ProviderRouter({}, cfg),
        workspace=workspace,
        sandbox_factory=lambda: FakeSandbox(),  # type: ignore[arg-type, return-value]
    )


# ---------------------------------------------------------------------------
#  http.fetch / http.request — real loopback http.server fixture
# ---------------------------------------------------------------------------


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    port: int = 0  # patched in by the `http_server` fixture once bound

    def log_message(self, fmt: str, *args: Any) -> None:
        pass  # silence per-request logging in test output

    def _body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""

    def _send(
        self, status: int, body: bytes, headers: dict[str, str] | None = None
    ) -> None:
        self.send_response(status)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _route(self) -> None:
        body = self._body()
        path = self.path
        if path == "/ok-json":
            self._send(
                200,
                b'{"hello": "world"}',
                {"Content-Type": "application/json", "Set-Cookie": "session=abc"},
            )
        elif path == "/notfound":
            self._send(404, b"nope, not found here")
        elif path == "/big":
            self._send(200, b"x" * 5000, {"Content-Type": "text/plain"})
        elif path == "/redirect-ssrf":
            self._send(302, b"", {"Location": "http://169.254.169.254/secret"})
        elif path == "/redirect-cross-host":
            self._send(
                302, b"", {"Location": f"http://localhost:{_Handler.port}/echo-headers"}
            )
        elif path == "/echo-headers":
            hdrs = {k: v for k, v in self.headers.items()}
            self._send(200, json.dumps(hdrs).encode(), {"Content-Type": "application/json"})
        elif path == "/slow":
            time.sleep(2.0)
            self._send(200, b"done")
        elif path == "/echo-request":
            payload = {"method": self.command, "body": body.decode("utf-8", "replace")}
            self._send(200, json.dumps(payload).encode(), {"Content-Type": "application/json"})
        else:
            self._send(404, b"unrouted")

    do_GET = _route
    do_HEAD = _route
    do_POST = _route
    do_PUT = _route
    do_PATCH = _route
    do_DELETE = _route


@pytest.fixture
def http_server() -> Any:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    _Handler.port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        thread.join(timeout=5)


@pytest.fixture(autouse=True)
def _egress_allow(monkeypatch: pytest.MonkeyPatch) -> None:
    # The knobs core/urlpolicy.py documents for "make my local endpoint
    # work": http:// allowed, loopback names allowlisted. A deployment-
    # level env var (never tenant-settable) — see EgressPolicy.from_env.
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HTTP", "1")
    monkeypatch.setenv("D3BS_EGRESS_ALLOW_HOSTS", "127.0.0.1,localhost")


async def test_http_fetch_200_json_parsed(http_server: int) -> None:
    out = await http_fetch(_ctx(), {"url": f"http://127.0.0.1:{http_server}/ok-json"})
    assert out["status"] == 200
    assert out["json"] == {"hello": "world"}
    assert out["truncated"] is False
    assert "set-cookie" not in out["headers"]


async def test_http_fetch_404_is_action_error(http_server: int) -> None:
    with pytest.raises(ActionError, match="404"):
        await http_fetch(_ctx(), {"url": f"http://127.0.0.1:{http_server}/notfound"})


async def test_http_fetch_body_cap_truncates(http_server: int) -> None:
    out = await http_fetch(
        _ctx(), {"url": f"http://127.0.0.1:{http_server}/big", "max_bytes": 100}
    )
    assert out["truncated"] is True
    assert len(out["body_text"].encode("utf-8")) <= 100


async def test_http_fetch_redirect_to_denied_host_rejected(http_server: int) -> None:
    with pytest.raises(ActionError):
        await http_fetch(
            _ctx(), {"url": f"http://127.0.0.1:{http_server}/redirect-ssrf"}
        )


async def test_http_fetch_drops_authorization_on_cross_host_redirect(
    http_server: int,
) -> None:
    out = await http_fetch(
        _ctx(),
        {
            "url": f"http://127.0.0.1:{http_server}/redirect-cross-host",
            "headers": {"Authorization": "Bearer super-secret"},
        },
    )
    forwarded = json.loads(out["body_text"])
    assert "Authorization" not in forwarded
    assert "authorization" not in {k.lower() for k in forwarded}


async def test_http_fetch_timeout_is_action_error(http_server: int) -> None:
    with pytest.raises(ActionError, match="timed out"):
        await http_fetch(
            _ctx(),
            {"url": f"http://127.0.0.1:{http_server}/slow", "timeout_seconds": 0.2},
        )


async def test_http_fetch_rejects_unsafe_method() -> None:
    with pytest.raises(ActionError):
        await http_fetch(_ctx(), {"url": "http://127.0.0.1:1/x", "method": "POST"})


async def test_http_request_rejects_unsafe_method_shape() -> None:
    with pytest.raises(ActionError):
        await http_request(_ctx(), {"url": "http://127.0.0.1:1/x", "method": "CONNECT"})


async def test_http_request_post_json_body(http_server: int) -> None:
    out = await http_request(
        _ctx(),
        {
            "url": f"http://127.0.0.1:{http_server}/echo-request",
            "method": "POST",
            "json": {"a": 1},
        },
    )
    forwarded = json.loads(out["body_text"])
    assert forwarded["method"] == "POST"
    assert json.loads(forwarded["body"]) == {"a": 1}


async def test_http_request_json_and_body_mutually_exclusive() -> None:
    with pytest.raises(ActionError, match="mutually exclusive"):
        await http_request(
            _ctx(),
            {
                "url": "http://127.0.0.1:1/x",
                "method": "POST",
                "json": {"a": 1},
                "body": "raw",
            },
        )


# ---------------------------------------------------------------------------
#  shell.run — fake sandbox
# ---------------------------------------------------------------------------


async def test_shell_run_argv_passed_verbatim_no_shell() -> None:
    sandbox = FakeSandbox()
    await shell_run(
        _ctx(workspace=sandbox), {"argv": ["echo", "hello; rm -rf /", "$HOME"]}
    )
    command, _, _ = sandbox.cmds[0]
    # shlex-quoted — the semicolon/`$HOME` are inert data inside a single
    # quoted token, never shell syntax `sh -c` would reinterpret.
    assert "'hello; rm -rf /'" in command
    assert "'$HOME'" in command


async def test_shell_run_cwd_escape_rejected() -> None:
    sandbox = FakeSandbox()
    with pytest.raises(ActionError, match="escapes"):
        await shell_run(_ctx(workspace=sandbox), {"argv": ["ls"], "cwd": "../../etc"})


async def test_shell_run_cwd_absolute_rejected() -> None:
    sandbox = FakeSandbox()
    with pytest.raises(ActionError):
        await shell_run(_ctx(workspace=sandbox), {"argv": ["ls"], "cwd": "/etc"})


async def test_shell_run_cwd_relative_is_used() -> None:
    sandbox = FakeSandbox()
    await shell_run(_ctx(workspace=sandbox), {"argv": ["ls"], "cwd": "sub/dir"})
    command, _, _ = sandbox.cmds[0]
    assert command.startswith("cd ")
    assert "sub/dir" in command


@pytest.mark.parametrize("bad_name", ["PATH", "HOME", "SHELL", "D3BS_SECRET", "LD_PRELOAD"])
async def test_shell_run_env_denylist_enforced(bad_name: str) -> None:
    sandbox = FakeSandbox()
    with pytest.raises(ActionError):
        await shell_run(
            _ctx(workspace=sandbox), {"argv": ["ls"], "env": {bad_name: "x"}}
        )


async def test_shell_run_env_allowed_name_passed_through() -> None:
    sandbox = FakeSandbox()
    await shell_run(_ctx(workspace=sandbox), {"argv": ["ls"], "env": {"MY_VAR": "1"}})
    _, _, env = sandbox.cmds[0]
    assert env == {"MY_VAR": "1"}


async def test_shell_run_nonzero_exit_routes_as_action_error_by_default() -> None:
    sandbox = FakeSandbox({"boom": ExecResult(7, "", "it broke")})
    with pytest.raises(ActionError, match="exit 7"):
        await shell_run(_ctx(workspace=sandbox), {"argv": ["boom"]})


async def test_shell_run_nonzero_exit_carried_in_outputs_when_fail_on_nonzero_false() -> None:
    sandbox = FakeSandbox({"boom": ExecResult(7, "", "it broke")})
    out = await shell_run(
        _ctx(workspace=sandbox), {"argv": ["boom"], "fail_on_nonzero": False}
    )
    assert out["exit_code"] == 7
    assert out["stderr"] == "it broke"


async def test_shell_run_output_cap_honored() -> None:
    sandbox = FakeSandbox({"big": ExecResult(0, "x" * 10_000, "")})
    out = await shell_run(
        _ctx(workspace=sandbox), {"argv": ["big"], "max_output_bytes": 100}
    )
    assert out["truncated"] is True
    assert len(out["stdout"].encode("utf-8")) <= 100


async def test_shell_run_no_workspace_is_action_error() -> None:
    with pytest.raises(ActionError, match="no live workspace"):
        await shell_run(_ctx(workspace=None), {"argv": ["ls"]})


async def test_shell_run_rejects_shell_string_form() -> None:
    with pytest.raises(ActionError):
        await shell_run(_ctx(workspace=FakeSandbox()), {"argv": "echo hi"})  # type: ignore[dict-item]


# ---------------------------------------------------------------------------
#  mcp.call — real in-process stdio MCP server
# ---------------------------------------------------------------------------


def _stdio_config(**overrides: Any) -> DevflowConfig:
    server = MCPServerConfig(
        transport="stdio",
        command=sys.executable,
        args=[str(_ECHO_SERVER)],
        env={"FOO": "bar"},
        **overrides,
    )
    return DevflowConfig(mcp_servers={"echo": server})


async def test_mcp_call_stdio_round_trip_success() -> None:
    cfg = _stdio_config()
    out = await mcp_call(
        _ctx(config=cfg), {"server": "echo", "tool": "echo", "arguments": {"text": "hi"}}
    )
    assert out["is_error"] is False
    assert out["structured"]["echo"] == "hi"
    assert out["content"][0]["text"]


async def test_mcp_call_unknown_tool_lists_available() -> None:
    cfg = _stdio_config()
    with pytest.raises(ActionError, match="echo") as exc_info:
        await mcp_call(_ctx(config=cfg), {"server": "echo", "tool": "nope", "arguments": {}})
    assert "unknown tool" in str(exc_info.value)


async def test_mcp_call_is_error_result_raises_action_error() -> None:
    cfg = _stdio_config()
    with pytest.raises(ActionError):
        await mcp_call(
            _ctx(config=cfg),
            {"server": "echo", "tool": "boom", "arguments": {"message": "kaboom"}},
        )


async def test_mcp_call_unknown_server_is_action_error() -> None:
    cfg = _stdio_config()
    with pytest.raises(ActionError, match="echo"):
        await mcp_call(
            _ctx(config=cfg), {"server": "nope", "tool": "echo", "arguments": {}}
        )


async def test_mcp_call_output_cap_honored() -> None:
    cfg = _stdio_config(max_output_bytes=10)
    out = await mcp_call(
        _ctx(config=cfg),
        {"server": "echo", "tool": "echo", "arguments": {"text": "x" * 1000}},
    )
    assert out["truncated"] is True
    total = sum(len(json.dumps(c).encode("utf-8")) for c in out["content"])
    assert total <= 10 + 200  # generous slack for the item's own JSON envelope


async def test_mcp_call_stdio_child_env_does_not_leak_host_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The child's env is the mcp SDK's own small safe-inherit set
    (PATH/HOME/USER/…) union the operator's configured allowlist — see
    MCPServerConfig.env's docstring. This test checks the property that
    actually matters: an arbitrary secret-shaped var in THIS process's
    env never reaches the child, regardless of that fixed safe set."""
    monkeypatch.setenv("D3BS_TEST_SECRET_PROBE", "must-not-leak")
    cfg = _stdio_config()
    out = await mcp_call(
        _ctx(config=cfg), {"server": "echo", "tool": "echo", "arguments": {"text": "hi"}}
    )
    env_keys = set(out["structured"]["env_keys"])
    assert "FOO" in env_keys
    assert "D3BS_TEST_SECRET_PROBE" not in env_keys


async def test_mcp_call_streamable_http_denied_url_no_connection() -> None:
    server = MCPServerConfig(transport="streamable-http", url="ftp://example.com/mcp")
    cfg = DevflowConfig(mcp_servers={"remote": server})
    with pytest.raises(ActionError):
        await mcp_call(
            _ctx(config=cfg), {"server": "remote", "tool": "anything", "arguments": {}}
        )


# ---------------------------------------------------------------------------
#  MCPServerConfig — transport-specific required fields, cap clamping
# ---------------------------------------------------------------------------


def test_mcp_server_config_stdio_requires_command() -> None:
    with pytest.raises(Exception, match="command"):
        MCPServerConfig(transport="stdio")


def test_mcp_server_config_streamable_http_requires_url() -> None:
    with pytest.raises(Exception, match="url"):
        MCPServerConfig(transport="streamable-http")


def test_mcp_server_config_timeout_clamped_to_cap() -> None:
    server = MCPServerConfig(transport="stdio", command="true", timeout_seconds=99999)
    assert server.timeout_seconds == 300.0


# ---------------------------------------------------------------------------
#  Builder catalog: the four new actions show up the way
#  api/builder.py::_context_for builds its `actions` catalog list (read-only
#  replication of that code path — api/builder.py itself is out of this
#  PR's ownership and is not touched).
# ---------------------------------------------------------------------------


def test_generic_actions_appear_in_builder_catalog() -> None:
    from d3bs.core.workflow.actions import ActionRegistry
    from d3bs.core.workflow.builtin_actions import register_builtin_actions

    registry = ActionRegistry()
    register_builtin_actions(registry)
    actions = [
        {
            "name": n,
            "description": registry.get(n).description,
            "idempotent": registry.get(n).idempotent,
        }
        for n in registry.names()
    ]
    by_name = {a["name"]: a for a in actions}
    for name in ("http.fetch", "http.request", "shell.run", "mcp.call"):
        assert name in by_name, name
        assert by_name[name]["description"], f"{name} has no catalog description"
    assert by_name["http.fetch"]["idempotent"] is True
    assert by_name["http.request"]["idempotent"] is False
    assert by_name["shell.run"]["idempotent"] is True
    assert by_name["mcp.call"]["idempotent"] is False
