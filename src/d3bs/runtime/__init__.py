"""d3bs-runtime — the export-mode MCP sidecar.

Launched by the user's harness over stdio (see an exported pack's
`.mcp.json`). Keeps "LLM decides, orchestrator acts" true inside foreign
harnesses: the harness's model follows the pack's runbook; this process
performs the deterministic side effects, validates structured outputs,
and holds the checkpoint state.

Console entry point: ``d3bs-runtime`` (or ``python -m d3bs.runtime``).
Vendor-neutral by construction — never imports claude_agent_sdk.
"""

from __future__ import annotations


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(
        prog="d3bs-runtime",
        description="MCP sidecar for exported d3bs workflow packs (stdio).",
    )
    parser.add_argument(
        "--state-file",
        default=".d3bs-run.json",
        help="Checkpoint state file (default: ./.d3bs-run.json in the launch cwd).",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Explicit d3bs YAML config path (default: lenient env resolution).",
    )
    parser.add_argument(
        "--workspace",
        default=None,
        help=(
            "Pin every workspace=<path> tool argument to this directory and "
            "its subtree (default: the launch cwd, i.e. run d3bs-runtime "
            "from the pack directory as the README instructs)."
        ),
    )
    parser.add_argument("--verbose", action="store_true")
    ns = parser.parse_args()

    from pathlib import Path

    from .server import build_server
    from .state import RunStateFile

    config = None
    if ns.config is not None:
        from .. import workflow_runtime

        config = workflow_runtime.resolve_config_lenient(config_path=Path(ns.config))

    workspace_root = Path(ns.workspace).resolve() if ns.workspace is not None else None

    server = build_server(
        config=config,
        state=RunStateFile(Path(ns.state_file).resolve()),
        workspace_root=workspace_root,
        log_level="INFO" if ns.verbose else "ERROR",
    )
    server.run("stdio")


__all__ = ["main"]
