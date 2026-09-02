# Export packs — run a d3bs workflow inside YOUR OWN AI harness

Export mode is for the case where the company holds the AI keys but you
have an AI seat (Claude Code, or any MCP-capable harness): d3bs authors
the workflow; the **pack** runs it in your harness, with the
**d3bs-runtime** MCP sidecar keeping "LLM decides, orchestrator acts"
true on your machine.

```bash
d3bs workflow export ci_babysitter --out ./pack
```

## Pack anatomy

| File | Role |
|---|---|
| `runbook.md` | The workflow as operator instructions: node procedure, routing rules, budgets, the checkpoint protocol |
| `agents/*.md` | One card per agent node: the prompt **template** verbatim + input sources + the export-mode output contract (`validate_output` → `checkpoint_node`) |
| `.mcp.json` / `mcp.generic.json` | How the harness launches `d3bs-runtime` over stdio (Claude Code rendering / any-harness rendering) |
| `AGENTS.md` + `mcp.codex.toml` (`--format codex`) | Codex CLI: auto-read instructions doc (runbook + agent cards inlined) + the `[mcp_servers.d3bs]` snippet to append to `~/.codex/config.toml` |
| `GEMINI.md` + `.gemini/settings.json` (`--format gemini`) | Gemini CLI: auto-loaded context doc + the project-scoped server registration (verified: this is what actually loads — a root-level extension manifest registers nothing) |
| `workflow.json` | The machine-readable document |
| `README.md` | Prerequisites (env vars derived from the doc's actions), run instructions |
| `.d3bs-run.json` | Created at run time by the sidecar — the checkpoint state and resume point |

## The fidelity ladder (stated honestly)

- **In the engine** (`d3bs workflow run`): control flow is ENFORCED —
  edges, caps, and budgets are code.
- **In a pack**: control flow is INSTRUCTED — the harness's model
  follows the runbook — but every side effect, structured-output
  validation, and checkpoint is **mediated by the sidecar**, in
  deterministic code, with your credentials never leaving your machine.
- **Runner nodes** (`builtin:diff_capture`, `builtin:validator`) have no
  sidecar backing: the runbook renders them as explicit manual
  procedures. One rung lower; marked in the runbook.
- **Timer nodes**: a chat harness is not a daemon. The runbook instructs
  the model to stop and ask you to re-run later when it cannot wait;
  state persists and the run resumes.

## Verified harness matrix

| Harness | Status |
|---|---|
| Claude Code (headless + interactive) | **Verified live** — a real merged-PR check through the sidecar, run terminated `done` per the routing rules |
| Generic MCP client + non-Anthropic model (qwen2.5:3b/Ollama) | **Verified live** — the same pack, stdio sidecar, one full decide→act→checkpoint cycle |
| Codex CLI | **Integration verified live** (v0.150: config discovery in a throwaway `CODEX_HOME`, session in the pack dir against a local provider; two gotchas found and encoded — `codex exec` blocks on non-tty stdin, and 3B-class local models loop on malformed tool calls). Model-driven run: `CODEX_LIVE=1` + `ANTHROPIC_API_KEY` (custom OpenAI-compatible provider) or `CODEX_LIVE_PROVIDER=ollama` with a capable model — `tests/live/test_export_codex_harness.py` |
| Gemini CLI | **Integration verified live** (v0.57: the shipped `.gemini/settings.json` registers the sidecar out of the box — the previous root-level `gemini-extension.json` registered NOTHING and was replaced; `--skip-trust`/`--approval-mode yolo` flags mapped). Model-driven run: `GEMINI_LIVE=1` + `GEMINI_API_KEY` (Google retired the individual OAuth tier) — `tests/live/test_export_gemini_harness.py` |

## Guarantees

- **No secrets in packs** — enforced by test: env-var *names* only; the
  sidecar reads your environment at run time.
- Git commits made through the sidecar carry a `D3bs-Run-Id` trailer and
  your own git identity.
- Budgets are restated as instructions and the sidecar **warns loudly**
  when the execution budget is exhausted (it never bricks mid-run).
- **The sidecar's action surface is a fixed, curated set of tools** —
  `repo_check_mr`, `repo_post_mr_comment`, `jira_fetch_ticket`,
  `jira_post_comment`, `jira_link_mr`, `git_create_branch`,
  `git_commit_all`, `gitlab_push_branch`, `gitlab_create_mr` — plus
  `validate_output` and the `checkpoint_*` state tools. There is no
  general "run any action by name" escape hatch: a workflow node whose
  action isn't one of the above is not reachable in export mode, and the
  runbook says so explicitly at that node instead of silently routing
  around it.
- `git_create_branch` / `git_commit_all` / `gitlab_push_branch` only ever
  touch the directory `d3bs-runtime` was launched in (or the directory
  named by its `--workspace` flag) and its subtree — a `workspace` path
  outside that root is refused.
