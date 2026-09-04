# `tests/live/` — opt-in, real-service verification

These tests are **manual by design**. They spend real money or tokens
(a subscription, an API key's quota), talk to real external services
(a GitHub repo via `gh`, a locally-running foreign CLI harness), and are
not deterministic in the way `tests/unit`/`tests/integration` are. They
are not run on every PR, not run nightly, and not part of any required
merge gate — see `.github/workflows/live.yml`, which runs them only on
`workflow_dispatch` (a human clicking "Run workflow").

Every leg follows the same shape (`_helpers.py`): export the
`ci_babysitter` workflow pack, point it at the most recently **merged**
PR in this repo (deterministic and side-effect-free — the pack's first
routing rule is `mr_state in ['merged','closed'] -> done`, so no comment
or action can legitimately be posted), drive a real foreign harness
process against it, then assert on the **state file**
(`.d3bs-run.json`) the `d3bs-runtime` sidecar wrote — never on model
prose, which is not a reproducible signal.

Every module skips itself (`pytest.skip(..., allow_module_level=True)`)
the moment its opt-in env var or a required tool is missing, so an
ordinary `pytest tests/live` (or the same run inside CI without secrets)
is silent and green — it collects nothing. All six are additionally
tagged `@pytest.mark.slow` (and the two Ollama-backed ones also
`@pytest.mark.requires_ollama`), so `pytest tests/ -m "not slow"` skips
them structurally too, on top of the opt-in guards.

## The legs

| File | What it drives | Opt-in / requirement | Approx. cost |
|---|---|---|---|
| `test_export_claude_harness.py` | Claude Code CLI (`claude`), headless (`-p`) | `CLAUDE_LIVE=1` + the `claude` CLI on `PATH`, already authenticated (a GitHub token via `$GITHUB_TOKEN` or `gh auth token`) | Spends the invoking user's/CI service account's **Claude subscription** tokens — not billed per-token the way an API key is, but still real usage against a real account. |
| `test_export_codex_harness.py` | OpenAI Codex CLI (`codex exec`), throwaway `CODEX_HOME` | `CODEX_LIVE=1`; by default routes through a custom OpenAI-compatible provider pointed at `ANTHROPIC_API_KEY` (model `$CODEX_LIVE_MODEL` or `claude-sonnet-5`) — set `CODEX_LIVE_PROVIDER=ollama` + `CODEX_LIVE_MODEL=<model>` instead to drive a local model with no key | A handful of `claude-sonnet-5`-class API calls (or free, if using the Ollama override). |
| `test_export_gemini_harness.py` | Gemini CLI (`gemini`, or `npx @google/gemini-cli`) | `GEMINI_LIVE=1` + `GEMINI_API_KEY` (an AI Studio key — Google retired the OAuth Code Assist tier this CLI used) | A handful of Gemini API calls against the key's quota. |
| `test_export_generic_harness.py` | A ~100-line hand-rolled MCP client loop (the actual deliverable being demonstrated: any MCP-capable harness can run an exported pack), driving `qwen2.5:3b` via a local Ollama server | Needs a local Ollama server at `localhost:11434` with `qwen2.5:3b` pulled — auto-skips (`@pytest.mark.requires_ollama`) when absent; no cloud secret | Free (local inference), but needs a machine with Ollama running — not runnable as-is on a bare GitHub-hosted runner. |
| `test_ollama_driver.py` | `OpenAICompatDriver` directly against Ollama (no export/harness involved — the Phase-2 "a real non-Anthropic model, mechanics only" exit criterion) | Same as above: local Ollama + `qwen2.5:3b`, auto-skips when absent | Free, same runner caveat as above. |
| `test_anthropic_messages.py` | `AnthropicMessagesDriver` directly against the real Anthropic Messages API (PR 3.4 / decision #11 — the generic loop's second HTTP provider; no SDK/OAuth involved, that's the Claude harness's job) — one recorder-tool turn, one native-tool (Read) turn | `ANTHROPIC_LIVE=1` + `ANTHROPIC_API_KEY` (or `D3BS_API_KEY`); `ANTHROPIC_LIVE_MODEL` overrides the default model | A handful of `claude-sonnet-5`-class API calls. |
| `test_export_codex_harness.py` / `test_export_gemini_harness.py` / `test_export_claude_harness.py` all also need `gh` (or `$GITHUB_TOKEN`) to look up a merged PR and let the sidecar make one real, read-only GitHub API call. | | | |

`GITHUB_TOKEN` (used by every non-Ollama leg to find a merged PR and let
the sidecar's check action run) needs no special scope beyond reading
this repo — a default `gh auth login` token or the workflow's own
`GITHUB_TOKEN` both work.

## Running locally

```bash
# One leg:
CLAUDE_LIVE=1 pytest tests/live/test_export_claude_harness.py -q -s

# The two that need a local Ollama:
ollama pull qwen2.5:3b   # once
pytest tests/live/test_ollama_driver.py tests/live/test_export_generic_harness.py -q -s

# The Anthropic Messages driver leg (plain HTTP, no SDK/OAuth):
ANTHROPIC_LIVE=1 ANTHROPIC_API_KEY=... pytest tests/live/test_anthropic_messages.py -q -s

# Everything with a live var set (still individually skips whatever
# it's missing a tool/key for):
CLAUDE_LIVE=1 CODEX_LIVE=1 GEMINI_LIVE=1 GEMINI_API_KEY=... ANTHROPIC_LIVE=1 \
  pytest tests/live -q -s
```

`-s` is worth keeping — these talk to real processes and real APIs, and
seeing the harness's own stdout while it runs is the fastest way to
diagnose a leg that hangs or times out rather than cleanly failing.

## Running via `.github/workflows/live.yml`

`workflow_dispatch` only, from the Actions tab, with an input selecting
which leg(s) to run (`all`, or one of `claude`/`codex`/`gemini`/
`generic`/`ollama`/`anthropic-messages`). Secrets (`ANTHROPIC_API_KEY`,
`GEMINI_API_KEY`, `GITHUB_TOKEN`) are referenced by name from
repository secrets — `anthropic-messages` reuses the same
`ANTHROPIC_API_KEY` secret the `codex` leg's default provider already
references, no new secret needed; a leg
whose secret isn't configured skips itself the same way it would
locally — the workflow does not fail because a key is absent, only if a
leg that DID get everything it needed still fails. The Ollama-backed
legs (`generic`, `ollama`) will skip on a plain GitHub-hosted runner —
there is no Ollama server there — unless a self-hosted runner with
Ollama already running is targeted.
