"""LIVE exit leg B: a generic MCP harness + a non-Anthropic model runs the pack.

The ~100-line loop below IS the deliverable: it demonstrates that any
MCP-capable harness can run an exported pack — an `mcp.client` stdio
session to the real spawned d3bs-runtime process, launched exactly the
way the pack tells ANY MCP-capable harness to (`mcp.generic.json`'s
`command`/`args` — PR 5.7 added `--workflow workflow.json` to those, so
this exercises graph mode, not just legacy checkpointing), tools
converted to OpenAI function defs, and qwen2.5:3b (via Ollama) as the
operating model, following the pack's own runbook.

Mechanics-only assertions on the state file (Phase-2 convention: a 3B
model's judgment is out of scope): the non-Anthropic model must drive at
least one decide→act→checkpoint cycle through the sidecar.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

pytestmark = [pytest.mark.requires_ollama, pytest.mark.slow]

OLLAMA_BASE = "http://localhost:11434/v1"
MODEL = "qwen2.5:3b"


def _ollama_available() -> bool:
    try:
        resp = httpx.get(f"{OLLAMA_BASE}/models", timeout=2.0)
        return resp.status_code == 200 and MODEL in resp.text
    except Exception:
        return False


if not _ollama_available():
    pytest.skip(f"no Ollama server with {MODEL}", allow_module_level=True)


from ._helpers import github_token, harness_env, merged_pr

TOKEN = github_token()
if not TOKEN:
    pytest.skip("no GitHub token available", allow_module_level=True)

from mcp import Client, StdioServerParameters

from d3bs.core.workflow.schema import load_workflow
from d3bs.export import export_pack


async def _chat(client: httpx.AsyncClient, messages: list[dict[str, Any]],
                tools: list[dict[str, Any]]) -> dict[str, Any]:
    resp = await client.post(
        f"{OLLAMA_BASE}/chat/completions",
        json={"model": MODEL, "messages": messages, "tools": tools,
              "tool_choice": "auto"},
        timeout=120.0,
    )
    resp.raise_for_status()
    message: dict[str, Any] = resp.json()["choices"][0]["message"]
    return message


async def test_generic_mcp_harness_with_qwen_runs_the_pack(tmp_path: Path) -> None:
    repo, pr = merged_pr()
    pack = tmp_path / "pack"
    export_pack(load_workflow("ci_babysitter"), pack, formats={"generic"})
    state_path = pack / ".d3bs-run.json"

    # The generic harness: spawn the REAL sidecar over REAL stdio, using
    # the pack's OWN shipped launch contract (mcp.generic.json) rather
    # than hand-built args — this is what makes it graph mode: that file
    # carries `--workflow workflow.json` (see export/mcp_config.py).
    generic_cfg = json.loads((pack / "mcp.generic.json").read_text())
    server_cfg = generic_cfg["servers"][0]
    assert server_cfg["name"] == "d3bs"
    assert "--workflow" in server_cfg["args"], (
        "mcp.generic.json no longer ships --workflow — this test would "
        "silently stop exercising graph mode"
    )
    params = StdioServerParameters(
        command=server_cfg["command"],
        args=server_cfg["args"],
        env=harness_env(TOKEN),
        cwd=str(pack),
    )
    runbook = (pack / "runbook.md").read_text()

    async with Client(params) as mcp_client:
        listed = (await mcp_client.list_tools()).tools
        # ... convert its tools to OpenAI function defs (the "any harness
        # can do this" demonstration) ...
        tools = [
            {
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description or "",
                    "parameters": t.input_schema,
                },
            }
            for t in listed
        ]
        assert {"checkpoint_init", "repo_check_mr"} <= {t.name for t in listed}

        # ... and drive a non-Anthropic model with the pack's own runbook.
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": runbook},
            {
                "role": "user",
                "content": (
                    "Execute exactly one decision cycle of this runbook for "
                    f"inputs repo_host=github.com repo_path={repo} mr_id={pr}. "
                    "Start with checkpoint_init, then the check node, then "
                    "checkpoint the result and apply the routing rule. Then stop."
                ),
            },
        ]
        def _check_recorded() -> bool:
            if not state_path.is_file():
                return False
            data = json.loads(state_path.read_text())
            return "check" in data.get("nodes", {})

        nudges = 0
        # (tool name, args, was it a sidecar-reported error, result text)
        # for every call — so a failure can tell "the model never tried
        # the right tool" apart from "it tried (with these args) and the
        # sidecar refused it".
        tool_call_log: list[tuple[str, dict[str, Any], bool, str]] = []
        async with httpx.AsyncClient() as llm:
            for _turn in range(16):
                message = await _chat(llm, messages, tools)
                tool_calls = message.get("tool_calls") or []
                messages.append(
                    {"role": "assistant", "content": message.get("content"),
                     **({"tool_calls": tool_calls} if tool_calls else {})}
                )
                if not tool_calls:
                    # A small model stopping early is expected harness
                    # reality; auto-continue is standard harness behavior.
                    if not _check_recorded() and nudges < 3:
                        nudges += 1
                        messages.append(
                            {
                                "role": "user",
                                "content": (
                                    "You have not completed the cycle. Per the "
                                    "runbook: call repo_check_mr with "
                                    f"repo_host=github.com repo_path={repo} "
                                    f"mr_id={pr}, then checkpoint_node "
                                    '{node_id: "check", status: "ok", outputs: '
                                    "<the tool result>}, then apply the routing "
                                    "rule. Continue now."
                                ),
                            }
                        )
                        continue
                    break
                for tc in tool_calls:
                    fn = tc.get("function") or {}
                    name = str(fn.get("name") or "")
                    raw = fn.get("arguments")
                    args: dict[str, Any] = {}
                    try:
                        args = json.loads(raw) if isinstance(raw, str) else (raw or {})
                        if not isinstance(args, dict):
                            raise ValueError("args must be an object")
                    except (json.JSONDecodeError, ValueError) as e:
                        result_text = f"Error: tool arguments were not valid JSON: {e}"
                        tool_call_log.append((name, {}, True, result_text))
                    else:
                        if name not in {t.name for t in listed}:
                            result_text = (
                                f"Error: unknown tool {name!r}; use only the "
                                "provided tools."
                            )
                            tool_call_log.append((name, args, True, result_text))
                        else:
                            outcome = await mcp_client.call_tool(name, args)
                            result_text = "".join(
                                b.text for b in outcome.content
                                if getattr(b, "type", "") == "text"
                            ) or json.dumps(outcome.structured_content or {})
                            tool_call_log.append((name, args, outcome.is_error, result_text))
                    messages.append(
                        {"role": "tool", "tool_call_id": tc.get("id") or "",
                         "content": result_text}
                    )

    # Mechanics on the state file: the non-Anthropic model drove a real
    # decide→act→checkpoint cycle through the sidecar.
    calls = " | ".join(
        f"{n}({json.dumps(a)}){' -> ERROR: ' + r[:200] if err else ''}"
        for n, a, err, r in tool_call_log
    )
    trace = f"tool calls: {calls or '(none)'}"
    print(f"\n{trace}")  # visible with `pytest -s`; always in the failure detail below
    assert state_path.is_file(), f"checkpoint_init never happened; {trace}"
    state = json.loads(state_path.read_text())
    detail = json.dumps(state, indent=1)[:2000] + f"\n{trace}"
    assert state["workflow"] == "ci_babysitter", detail
    check = state["nodes"].get("check")
    assert check is not None, f"the check node was never checkpointed: {detail}"
    assert check["status"] in ("ok", "failed"), detail
    # the real API call happened iff the model echoed a real mr_state or the
    # sidecar recorded it; tolerate a 3B model's checkpoint variance
    mr_state = (check.get("outputs") or {}).get("mr_state")
    assert mr_state in (None, "merged"), detail
