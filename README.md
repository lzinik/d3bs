# d3bs

**Multi-agent developer workflow automation.** `d3bs` reads a Jira
ticket, works inside a throwaway Docker sandbox, and opens a merge
request on GitLab — with a strict separation between what LLM agents
decide and what the orchestrator deterministically does.

Current status: private, active development. Hosted at
[`github.com/lzinik/d3bs`](https://github.com/lzinik/d3bs).

---

## What it does, in 30 seconds

You give it a ticket id. It:

1. **Reads the ticket** from Jira, produces a structured analysis.
2. **Explores the codebase** in a sandboxed clone — classifies the task
   (`feat` / `fix` / `refactor` / `chore`), picks relevant files,
   writes an enriched spec, and splits the work into **what can be
   automated now** vs **what needs a human**.
3. **Modifies code** in the sandbox to satisfy the automatable parts.
4. **Snapshots the diff**, runs lint + tests (optional), and writes
   the MR metadata — branch name, Conventional Commits subject, body,
   labels, optional follow-up comment.
5. **Pushes the branch** and opens the merge request on GitLab.
6. **Links the MR back** on the Jira ticket.

A full run on a 60k-file monorepo takes ~5-10 min fresh, ~3-5 min
warm (clone + profile cache). Every action that leaves the process
(network, commit, push) is performed by deterministic code, never by
an LLM tool call — which keeps the system both flexible and
production-safe.

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the full design, the
6-stage pipeline, the security boundary, and the three-tier cache.

---

## Install

### For teammates (private-repo install)

`d3bs` is a private package. Anyone on the repo's access list can
install via `pipx`. Two auth paths, pick whichever matches your
GitHub setup.

**SSH (if you already have SSH keys for GitHub):**

```bash
pipx install "git+ssh://git@github.com/lzinik/d3bs.git"
```

**HTTPS with a personal access token:**

```bash
# Generate a fine-grained PAT with `Contents: read` on lzinik/d3bs
export GH_TOKEN=<your_token>
pipx install "git+https://${GH_TOKEN}@github.com/lzinik/d3bs.git"
```

Either way, after install:

```bash
d3bs --help                    # should print the CLI surface
d3bs auth login                # one-time; stores Jira + GitLab creds in your OS keyring
```

### For the maintainer (editable install from a local clone)

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
pipx install -e .
# now `d3bs` is on PATH, and code changes in this checkout take effect
# on the next invocation (no reinstall)
```

If you don't have `pipx`: `brew install pipx && pipx ensurepath`.

### Prerequisites

- **Python 3.12+** on the host running `d3bs`.
- **Docker** running locally — the sandbox is a per-run container.
- **`git`** on PATH (used for the warm-clone cache and the push).
- **Jira API token** — [create one](https://id.atlassian.com/manage-profile/security/api-tokens).
- **GitLab Personal Access Token** with scopes `api`,
  `read_repository`, `write_repository` — create at
  `<your-gitlab>/-/profile/personal_access_tokens`.

No other dependencies; everything else is vendored via `pyproject.toml`.

---

## Quickstart

```bash
# 1. Store your provider credentials in the OS keyring (one time)
d3bs auth login

#    Prompts for Jira URL + email + token, then GitLab URL + token.
#    If your terminal blocks paste into hidden prompts (macOS Terminal),
#    pass --show-input or use --jira-token / --gitlab-token flags.

# 2. From any Git working copy whose `origin` points at the target repo:
cd ~/work/my-project
d3bs solve PROJ-123

#    That's it. d3bs auto-detects the repo from `git remote get-url origin`,
#    runs the 6-stage pipeline, pushes a `d3bs/feat-proj-123-<slug>` branch,
#    opens the MR, and posts the link back on PROJ-123.

# 3. For repos whose test runtime isn't in the sandbox image (e.g. a
#    Node/PHP repo with the default Python sandbox), skip tests and
#    open the MR as a draft for a human reviewer:
d3bs solve PROJ-123 --skip-tests
```

See every command's options with `d3bs <cmd> --help`.

---

## Command reference

```
d3bs solve <ticket-id>              Run the full pipeline; open an MR.
d3bs comments <mr-id>               Process unresolved review comments on an MR.
d3bs run <preset> <target>          Run a named mini-pipeline:
                                      analyze <ticket>    (ticket_reader only)
                                      explore <ticket>    (+ context_gatherer)
                                      enrich-mr <mr-id>   (mr_author only)
d3bs agent run <agent> --ticket X   Invoke one agent in isolation.
d3bs agents                         List built-in agents.
d3bs pipelines                      List built-in pipelines.
d3bs auth login / status / logout   Manage provider credentials.
d3bs config-check                   Validate configuration without running anything.
```

All commands accept `--repo <ns/name>` to override the auto-detected
repository, `--config <path>` to point at a `config.yaml`, and
`-v/--verbose` for DEBUG-level logs.

---

## Key design decisions

Short list — the [architecture doc](ARCHITECTURE.md) has the full story.

- **LLM decides, orchestrator acts.** Agents return structured
  Pydantic-validated data via recorder tools (`record_ticket_analysis`,
  `record_context`, `record_mr_metadata`, `record_comment_decision`,
  `record_escalation_decision`). Deterministic code performs every
  network write: commit, push, MR creation, Jira comments.
- **Docker sandbox with 1:1 path mapping.** Host
  `/tmp/d3bs-run-<uuid>/workspace` is bind-mounted to the identical
  path inside the container, so native `Read`/`Write`/`Edit` tools
  work without hook rewriting.
- **PAT never enters the sandbox.** Clone embeds the token in the URL
  and scrubs it immediately; `git fetch` / `git push` use
  `http.extraHeader` from the host. The in-container `.git/config` is
  always credential-free.
- **`scrub_secrets` PostToolUse hook.** Every native + MCP tool output
  is filtered against known provider tokens and pattern-based detectors
  (GitLab PATs, GitHub PATs, JWTs, etc.) before it re-enters the LLM's
  context.
- **Content-addressed cache invalidation.** Profiles invalidated by
  manifest SHA-256, clone cache refreshed via `git fetch` on every
  access. No TTLs, no "why didn't my change take effect?" surprises.
- **Scope split, not all-or-nothing escalation.** The context gatherer
  splits a ticket into `in_scope` (automated this run) and
  `out_of_scope` (flagged for a human). The MR body surfaces both; a
  follow-up comment cc's the suggested owner. `requires_human=true` is
  reserved for tickets that are **entirely** inexecutable.

---

## Contributing

Currently a solo project. If you have repo access, the usual
workflow:

```bash
git clone git@github.com:lzinik/d3bs.git
cd d3bs
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Run the test suite + linter before pushing:
pytest tests/unit -q
ruff check src tests

# Run the full suite including e2e (needs Docker + real Jira/GitLab creds):
pytest tests/ -q
```

Tests must stay green on every commit. The repo convention:

- Every non-trivial edit gets a rationale comment (L6 in
  [`tasks/lessons.md`](tasks/lessons.md)).
- Every prompt change must render cleanly against the `SandboxedEnvironment`
  with `StrictUndefined` — use `|default(false)` / `|default({})` on any
  optional reference (L8).
- New user-visible behaviours update `ARCHITECTURE.md` in the same
  commit.

---

## Roadmap

- **Phase 3 — daemon mode.** FastAPI webhook ingress + async queue +
  N worker tasks. Drops the "human invokes `d3bs solve` per ticket"
  ceremony.
- **Caching tier 3 — per-ticket context cache.** Skips the whole
  `context_gatherer` stage on retries / daemon re-events.
- **GitHub provider.** `RepoProvider` ABC exists; `GitHubClient` is
  the missing concrete implementation.
- **Hosted web-app + tiered SaaS** (Free / Pro / Max). A UI for
  triggering runs, browsing history, managing credentials, and
  billing. Also the public documentation site that mirrors
  `ARCHITECTURE.md` + per-command reference.

Details on each in [`ARCHITECTURE.md` §11](ARCHITECTURE.md) and
[`tasks/lessons.md`](tasks/lessons.md).

---

## License

All rights reserved. See [LICENSE](LICENSE).
