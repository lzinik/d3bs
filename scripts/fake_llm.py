"""A scriptable fake OpenAI-compatible LLM endpoint for the exit harness.

Implements ``POST /v1/chat/completions`` just well enough for
``d3bs.core.drivers.openai_compat.OpenAICompatDriver`` when a REAL
``d3bs serve`` process drives the AI builder against it:

- the first request of a drive (no ``tool`` message in the transcript
  yet) answers with exactly one tool call — ``record_workflow_graph``
  carrying the scripted IR when the builder advertises that recorder,
  else the scripted copilot canvas call (e.g. ``add_node``) when the
  chat turn advertises it;
- the follow-up request (the tool result is now in the transcript)
  answers with a plain assistant message, ending the drive;
- every request's ``Authorization`` header is recorded verbatim so the
  harness can prove per-tenant credential isolation ON THE WIRE (each
  tenant's calls must carry that tenant's sentinel key and no other).

Stdlib only (``http.server`` on a daemon thread): the harness's asyncio
loop stays free, and the server outlives it — the requests come from
the separate serve process, not from the harness.
"""

from __future__ import annotations

import json
import threading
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
    ``final_text`` is the plain assistant message that ends every drive.
    """

    def __init__(
        self,
        *,
        graph_ir: dict[str, Any] | None = None,
        chat_tool_call: tuple[str, dict[str, Any]] | None = None,
        final_text: str = "Done.",
    ) -> None:
        self._graph_ir = graph_ir
        self._chat_tool_call = chat_tool_call
        self._final_text = final_text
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

    def _reply_for(self, body: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        messages = body.get("messages") or []
        advertised = {
            (t.get("function") or {}).get("name") for t in (body.get("tools") or [])
        }
        message: dict[str, Any] = {"role": "assistant", "content": None}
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
        else:
            kind = "none"
            message["content"] = self._final_text
        return kind, {
            "choices": [{"message": message}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 5},
        }
