"""A scriptable fake OpenAI-compatible LLM endpoint for the exit harness.

Implements ``POST /v1/chat/completions`` just well enough for
``d3bs.core.drivers.openai_compat.OpenAICompatDriver`` when a REAL
``d3bs serve`` process drives the AI builder against it:

- the first request of a drive (no ``tool`` message in the transcript
  yet) answers with exactly one tool call — ``record_workflow_graph``
  carrying the scripted IR when the builder advertises that recorder,
  the scripted copilot canvas call (e.g. ``add_node``) when the chat
  turn advertises it, else any tool scripted via ``tool_replies`` (e.g.
  ``record_ci_diagnosis`` for a workflow ``agent`` node — see the Phase
  2 durability checks in ``phase5_exit.py``, which is the only caller
  that reaches this branch);
- the follow-up request (the tool result is now in the transcript)
  answers with a plain assistant message, ending the drive;
- every request's ``Authorization`` header is recorded verbatim so the
  harness can prove per-tenant credential isolation ON THE WIRE (each
  tenant's calls must carry that tenant's sentinel key and no other);
- ``delay_marker``/``delay_seconds`` optionally sleep the handler
  thread before answering the FIRST request of a drive whose request
  body contains ``delay_marker`` — the Phase 2 C3/H8/H9 checks use this
  to make one node's LLM turn run far longer than a queue/run lease,
  entirely on this fake (no product-code change needed).

Stdlib only (``http.server`` on a daemon thread): the harness's asyncio
loop stays free, and the server outlives it — the requests come from
the separate serve process, not from the harness.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

CHAT_COMPLETIONS_PATH = "/v1/chat/completions"


@dataclass(frozen=True)
class RecordedCall:
    """One ``/v1/chat/completions`` request as the fake saw it."""

    path: str
    #: The verbatim ``Authorization`` header ("" when absent).
    authorization: str
    #: Which scripted branch answered: graph | chat_tool | final | none.
    kind: str
    model: str


class FakeOpenAIServer:
    """Threaded fake of an OpenAI-compatible chat-completions endpoint.

    ``graph_ir`` scripts the builder-generate drive (served as the
    arguments of one ``record_workflow_graph`` call); ``chat_tool_call``
    scripts one copilot canvas edit as ``(tool_name, arguments)``;
    ``tool_replies`` scripts any other recorder tool call as
    ``{short_tool_name: arguments}`` (checked after ``graph_ir``/
    ``chat_tool_call``, first advertised match wins); ``final_text`` is
    the plain assistant message that ends every drive.

    ``delay_marker``: when set, the handler sleeps ``delay_seconds``
    before answering the FIRST request of a drive (no ``tool`` message
    yet) whose JSON body contains this substring anywhere — e.g. in a
    rendered agent prompt's ``repo_path``. Sleeping happens on the
    per-connection handler thread (``ThreadingHTTPServer``), so it never
    blocks other concurrent tenants' calls.
    """

    def __init__(
        self,
        *,
        graph_ir: dict[str, Any] | None = None,
        chat_tool_call: tuple[str, dict[str, Any]] | None = None,
        tool_replies: dict[str, dict[str, Any]] | None = None,
        final_text: str = "Done.",
        delay_marker: str | None = None,
        delay_seconds: float = 0.0,
    ) -> None:
        self._graph_ir = graph_ir
        self._chat_tool_call = chat_tool_call
        self._tool_replies = tool_replies or {}
        self._final_text = final_text
        self._delay_marker = delay_marker
        self._delay_seconds = delay_seconds
        self._lock = threading.Lock()
        self.calls: list[RecordedCall] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                del fmt, args  # keep harness output clean

            def do_POST(self) -> None:  # noqa: N802 — http.server API
                length = int(self.headers.get("Content-Length") or 0)
                try:
                    body = json.loads(self.rfile.read(length) or b"{}")
                except json.JSONDecodeError:
                    body = {}
                if self.path != CHAT_COMPLETIONS_PATH:
                    self._send(404, {"error": f"unknown path {self.path!r}"})
                    return
                outer._maybe_delay(body)
                kind, payload = outer._reply_for(body)
                with outer._lock:
                    outer.calls.append(
                        RecordedCall(
                            path=self.path,
                            authorization=self.headers.get("Authorization") or "",
                            kind=kind,
                            model=str(body.get("model") or ""),
                        )
                    )
                self._send(200, payload)

            def _send(self, status: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever, name="fake-llm", daemon=True
        )

    # ------------------------------------------------------------------

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    # ------------------------------------------------------------------

    @staticmethod
    def _tool_call(name: str, args: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": "call_1",
            "type": "function",
            "function": {"name": name, "arguments": json.dumps(args)},
        }

    def _maybe_delay(self, body: dict[str, Any]) -> None:
        """Sleep before the FIRST request of a drive whose body carries
        ``self._delay_marker`` — see the class docstring."""
        if not self._delay_marker or self._delay_seconds <= 0:
            return
        messages = body.get("messages") or []
        if any(m.get("role") == "tool" for m in messages):
            return  # follow-up request — the slow turn already happened
        if self._delay_marker in json.dumps(body):
            time.sleep(self._delay_seconds)

    def _reply_for(self, body: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        messages = body.get("messages") or []
        advertised = {
            (t.get("function") or {}).get("name") for t in (body.get("tools") or [])
        }
        message: dict[str, Any] = {"role": "assistant", "content": None}
        matched_tool = next(
            (name for name in self._tool_replies if name in advertised), None
        )
        if any(m.get("role") == "tool" for m in messages):
            kind = "final"  # this drive already ran its tool call — stop
            message["content"] = self._final_text
        elif self._graph_ir is not None and "record_workflow_graph" in advertised:
            kind = "graph"
            message["tool_calls"] = [
                self._tool_call("record_workflow_graph", self._graph_ir)
            ]
        elif self._chat_tool_call and self._chat_tool_call[0] in advertised:
            kind = "chat_tool"
            message["tool_calls"] = [self._tool_call(*self._chat_tool_call)]
        elif matched_tool is not None:
            kind = "tool"
            message["tool_calls"] = [
                self._tool_call(matched_tool, self._tool_replies[matched_tool])
            ]
        else:
            kind = "none"
            message["content"] = self._final_text
        return kind, {
            "choices": [{"message": message}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 5},
        }
