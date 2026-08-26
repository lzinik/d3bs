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
| Codex CLI | **Renderer shipped** (`--formats codex` → `AGENTS.md` + `mcp.codex.toml`); live verification pending an authenticated install |
| Gemini CLI | **Renderer shipped** (`--formats gemini` → `GEMINI.md` + `gemini-extension.json`); live verification pending an authenticated install |

## Guarantees

- **No secrets in packs** — enforced by test: env-var *names* only; the
  sidecar reads your environment at run time.
- Git commits made through the sidecar carry a `D3bs-Run-Id` trailer and
  your own git identity.
- Budgets are restated as instructions and the sidecar **warns loudly**
  when the execution budget is exhausted (it never bricks mid-run).
