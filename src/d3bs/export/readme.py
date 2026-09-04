"""The pack's README — how to run it in any harness, credential-less pack."""

from __future__ import annotations

from ..core.workflow.schema import WorkflowDoc


def _required_env(doc: WorkflowDoc) -> list[str]:
    actions = {n.action for n in doc.nodes if n.action}
    lines: list[str] = []
    if any(a.startswith("jira.") for a in actions):
        lines.append(
            "- `JIRA_URL`, `JIRA_TOKEN` (and `JIRA_EMAIL` for Jira Cloud)"
        )
    if any(a.startswith("gitlab.") for a in actions):
        lines.append("- `GITLAB_URL`, `GITLAB_TOKEN`")
    if any(a.startswith("repo.") for a in actions):
        lines.append(
            "- the provider matching your `repo_host` input: `GITHUB_TOKEN` "
            "for github.com, or `GITLAB_URL` + `GITLAB_TOKEN` for a GitLab host"
        )
    return lines or ["- (none — this workflow performs no provider actions)"]


def build_readme(doc: WorkflowDoc, *, formats: set[str]) -> str:
    parts = [
        f"# Exported d3bs workflow — `{doc.workflow}`",
        "",
        doc.description.strip(),
        "",
        "This pack runs inside **your own AI harness**: your model follows "
        "`runbook.md`; the bundled `d3bs-runtime` MCP sidecar performs every "
        "side effect, validates structured output, and keeps the checkpoint "
        "state (`.d3bs-run.json` — also your resume point). The sidecar is "
        "launched with `--workflow workflow.json` (see the MCP config "
        "files) — it knows the graph and enforces it: an out-of-order "
        "`checkpoint_node` is refused, routing (`next`/`eligible`) is "
        "computed from the real edge conditions, terminal sentinels are "
        "detected automatically, and the execution budget is a hard stop. "
        "Agent-node *work* is still your harness's model, following the "
        "runbook and its agent cards — the runbook states this fidelity "
        "contract up front.",
        "",
        "## Prerequisites",
        "",
        "- `d3bs-runtime` on PATH: `pipx install d3bs` (or "
        "`uv tool install d3bs`).",
        "- Environment variables (the pack contains **no credentials** — the "
        "sidecar reads your environment):",
        *_required_env(doc),
        "",
        "## Run it",
        "",
        "Always run **from this pack directory** — the sidecar, the state "
        "file, and `workflow.json` (passed as `--workflow workflow.json`) "
        "all resolve relative to it.",
        "",
    ]
    if "claude" in formats:
        parts += [
            "### Claude Code",
            "",
            "Interactive: open Claude Code in this directory and say "
            "\"Follow runbook.md\" with your run inputs.",
            "",
            "Headless:",
            "",
            "```bash",
            'claude -p "Read runbook.md and execute it for inputs <key>=<value> ..." \\',
            "  --mcp-config .mcp.json --strict-mcp-config \\",
            '  --allowedTools "mcp__d3bs" --output-format json',
            "```",
            "",
        ]
    if "codex" in formats:
        parts += [
            "### Codex CLI",
            "",
            "Append `mcp.codex.toml` to `~/.codex/config.toml` (or a "
            "dedicated `CODEX_HOME`), then run Codex in this directory — "
            "`AGENTS.md` is read automatically.",
            "",
            "Headless:",
            "",
            "```bash",
            'codex exec --skip-git-repo-check \\',
            '  "Read runbook.md and execute it for inputs <key>=<value> ..." \\',
            "  < /dev/null   # codex waits on stdin when it is not a tty",
            "```",
            "",
            "Pick a sandbox/approval mode that lets the `d3bs-runtime` "
            "sidecar reach the network (e.g. `--sandbox danger-full-access` "
            "in an already-sandboxed environment).",
            "",
        ]
    if "gemini" in formats:
        parts += [
            "### Gemini CLI",
            "",
            "`.gemini/settings.json` registers the `d3bs-runtime` server "
            "for this directory; `GEMINI.md` is auto-loaded context. Trust "
            "the folder when prompted.",
            "",
            "Headless:",
            "",
            "```bash",
            'gemini -p "Read runbook.md and execute it for inputs <key>=<value> ..." \\',
            "  --skip-trust --approval-mode yolo --allowed-mcp-server-names d3bs",
            "```",
            "",
        ]
    if "generic" in formats:
        parts += [
            "### Any other MCP-capable harness",
            "",
            "Point your harness at the stdio server described in "
            "`mcp.generic.json` (command `d3bs-runtime`, launched in this "
            "directory), give the model `runbook.md` as its operating "
            "instructions, and provide the run inputs.",
            "",
        ]
    parts += [
        "## Notes",
        "",
        "- Commits made through the sidecar's git tools are authored under "
        "**your** git identity, on your machine.",
        "- A killed session resumes: re-run and the runbook's "
        "`checkpoint_init` picks up the recorded state.",
        "- Timer nodes: a chat harness is not a daemon — the runbook tells "
        "the model to stop and ask you to re-run later when it cannot wait.",
        "",
    ]
    return "\n".join(parts)
