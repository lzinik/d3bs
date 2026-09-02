# d3bs — The legacy pipeline engine (deep dive)

> **Status:** this documents the original v0.1 **fixed 6-stage pipeline
> engine** behind `d3bs solve` / `d3bs comments` / `d3bs daemon`. It is
> still supported and still accurate for that path — but it is no longer
> the platform. The current system — the durable graph-workflow engine,
> vendor-neutral drivers, web control plane, hosted mode, export packs —
> is documented in [`../ARCHITECTURE.md`](../ARCHITECTURE.md). The
> ticket→MR flow described here also exists as a graph workflow
> (`ticket_to_mr`) on the new engine.
>
> **Audience:** engineers working on the legacy `d3bs solve` path or the
> shared subsystems it pioneered (recorder tools, security boundary,
> caching) that the platform inherited.

---

## Table of contents

1. [What d3bs does](#1-what-d3bs-does)
2. [The 6-stage `solve_ticket` pipeline](#2-the-6-stage-solve_ticket-pipeline)
3. [Agent vs orchestrator responsibility split — the core invariant](#3-agent-vs-orchestrator-responsibility-split--the-core-invariant)
4. [Security boundary](#4-security-boundary)
5. [The data-flow language (`$event`, `$stages`, `skip_if`)](#5-the-data-flow-language-event-stages-skip_if)
6. [Branch + commit conventions (2026-04 refactor)](#6-branch--commit-conventions-2026-04-refactor)
7. [`--skip-tests` mode](#7---skip-tests-mode)
8. [Scope-split flow](#8-scope-split-flow)
9. [Error handling](#9-error-handling)
10. [Where to extend](#10-where-to-extend)
11. [What's planned, not shipped](#11-whats-planned-not-shipped)
12. [Caching (Tier 2 shipped, Tiers 1 & 3 planned)](#12-caching-tier-2-shipped-tiers-1--3-planned)

---

## 1. What d3bs does

**One sentence:** d3bs reads a Jira ticket, works inside a throwaway
Docker sandbox, and opens a merge request on GitLab — with a strict
separation between what LLM agents decide and what the orchestrator
deterministically does.

Unpacked:

- A **pipeline** (`solve_ticket`) runs six stages in sequence, most of them
  backed by a single-responsibility **LLM agent** (see
  [`src/d3bs/pipelines/__init__.py`](../src/d3bs/pipelines/__init__.py)
  and
  [`src/d3bs/agents/__init__.py`](../src/d3bs/agents/__init__.py)).
- Agents are **narrow**: each owns one cognitive task — reading the
  ticket, exploring the repo, editing code, writing the MR description —
  and talks back to the pipeline through **Pydantic-validated "recorder"
  tools** (`record_ticket_analysis`, `record_context`, `record_mr_metadata`,
  `record_comment_decision`, `record_escalation_decision`) plus exactly
  one **executor tool**, `run_tests`. The recorder tools have no side
  effects; they just validate structured output from the LLM.
- The **orchestrator** ([`src/d3bs/orchestrator.py`](../src/d3bs/orchestrator.py))
  performs every action that leaves the process: cloning the repo, commit,
  push, creating the MR, posting comments on Jira and GitLab. Agents never
  touch the network.

The agents live on code the orchestrator did not write; the orchestrator
acts on decisions the agents did not execute. That split is the invariant
that keeps the system both LLM-flexible and production-safe.

The CLI surface is in
[`src/d3bs/cli.py`](../src/d3bs/cli.py). `d3bs solve ABC-928 --repo
group/app` is the primary entry point.

---

## 2. The 6-stage `solve_ticket` pipeline

Source of truth: the `_SOLVE_TICKET` dict literal at
[`src/d3bs/pipelines/__init__.py:19`](../src/d3bs/pipelines/__init__.py).
The pipeline runs exactly the six stages below, in order, never branching
beyond `skip_if`. Sequential by design — parallel stages were deliberately
ruled out to keep reasoning about state trivial (see the "non-goals"
section in [`src/d3bs/core/pipeline.py:8`](../src/d3bs/core/pipeline.py)).

### 2.1 `ticket_reader` — LLM agent

- **Job:** Read the ticket body, produce a structured summary.
- **Inputs:** `$event.ticket` (the fetched `Ticket` dataclass from Jira).
- **Outputs:** `summary`, `acceptance_criteria`, `entities`,
  `requires_human`, `requires_human_reason`
  (recorder tool: `record_ticket_analysis`).
- **Sandbox:** not needed (no file access).
- **Retry budget:** `retry.max=2`, `on_failure: escalate`.
- **Source:** prompt at
  [`src/d3bs/agents/prompts/ticket_reader.md`](../src/d3bs/agents/prompts/ticket_reader.md);
  built-in defaults at
  [`src/d3bs/agents/__init__.py:62`](../src/d3bs/agents/__init__.py).

### 2.2 `context_gatherer` — LLM agent

- **Job:** Explore the repo, pick a `task_type`, build an enriched
  description, and **split work into `in_scope` vs `out_of_scope`**.
- **Inputs:** `$stages.ticket_reader.outputs` (ticket summary),
  `$event.workspace` (sandbox path).
- **Outputs:** `task_type`, `relevant_files`, `architectural_pattern`,
  `enriched_description`, `repo_map_excerpt`, `proposed_approach`,
  `in_scope`, `out_of_scope`, `requires_human`, `requires_human_reason`
  (recorder tool: `record_context`).
- **Sandbox:** required (`needs_sandbox: true`) — uses `Read`/`Grep`/`Glob`
  through file-tool guard hooks.
- **skip_if:** `stages.ticket_reader.outputs.requires_human` — if the
  ticket itself is a total block, no point exploring the repo.
- **Retry budget:** `retry.max=1`, `on_failure: escalate`.
- **Source:** prompt at
  [`src/d3bs/agents/prompts/context_gatherer.md`](../src/d3bs/agents/prompts/context_gatherer.md).

The server-side validator
[`ContextArgs._enforce_scope_discipline`](../src/d3bs/core/tools/__init__.py)
blocks common "cop-out" responses (empty fields, plan without scope
split, `requires_human=true` with non-empty `in_scope`). See
[`src/d3bs/core/tools/__init__.py:175`](../src/d3bs/core/tools/__init__.py).

### 2.3 `implementer` — LLM agent

- **Job:** Actually modify files in the sandbox to satisfy the ticket.
- **Inputs:** `$event.ticket`, `$stages.context_gatherer.outputs`,
  `$event.workspace`, `$event.skip_tests`.
- **Outputs:** `diff`, `passed` — **but note:** the implementer is
  native-tool-driven and does NOT call a recorder, so these keys are
  not populated. The pipeline's declared-output check logs a warning
  but does not fail
  ([`src/d3bs/core/pipeline.py:562`](../src/d3bs/core/pipeline.py)).
  The real diff is captured by the next stage (see below).
- **Sandbox:** required. Uses `Read`/`Write`/`Edit`/`Grep`/`Glob`/`Bash`/
  `run_tests`/`record_escalation_decision`.
- **skip_if:**
  `stages.ticket_reader.outputs.requires_human or stages.context_gatherer.outputs.requires_human`.
- **Retry budget:** `retry.max=0`. The implementer has its own **inner**
  retry loop — when `run_tests` fails, it edits and retries until it
  escalates at its own 4-attempt ceiling (see the prompt). Outer retry is
  disabled because a fresh sandbox start would cost more than the agent's
  own feedback loop buys.
- **Source:** prompt at
  [`src/d3bs/agents/prompts/implementer.md`](../src/d3bs/agents/prompts/implementer.md).

### 2.4 `diff_capture` — non-LLM runner

- **Job:** Snapshot `git diff HEAD` from the sandbox, plus any untracked
  files, into a single unified diff string.
- **Inputs:** `$event.workspace`.
- **Outputs:** `diff`, `files_changed`, `stat`, `diff_truncated`.
- **Sandbox:** required.
- **Why a separate stage?** The implementer uses native `Edit`/`Write`
  tools, so it has no structured output. `$stages.implementer.outputs.diff`
  would never resolve otherwise. Also: making this a standalone stage lets
  `validator` (skippable via `--skip-tests`) and `mr_author` (never
  skipped) both read `$stages.diff_capture.outputs.diff` — orthogonal
  skip control.
- **Retry budget:** `retry.max=0`. If `git diff` itself fails, something
  catastrophic has happened to the working tree; retrying won't help.
- **Source:**
  [`src/d3bs/core/runners/diff_capture.py`](../src/d3bs/core/runners/diff_capture.py).
  Output is size-capped at 256 KiB; see
  [`src/d3bs/core/runners/diff_capture.py:62`](../src/d3bs/core/runners/diff_capture.py).

### 2.5 `validator` — non-LLM runner

- **Job:** Run the project's linter + test suite inside the sandbox,
  after the implementer is done. Structured pass/fail report.
- **Inputs:** `$stages.diff_capture.outputs.diff`, `$event.workspace`.
- **Outputs:** `lint_report`, `security_report` (stubbed; Phase 4),
  `test_report`, `passed`.
- **Sandbox:** required.
- **skip_if:** `event.skip_tests or not stages.diff_capture.outputs`.
  Skipping when `skip_tests` is set is the whole point of that mode
  (see §7).
- **Retry budget:** `retry.max=2`, `on_failure: escalate`,
  **`feedback_to: implementer`**. On failure, the pipeline re-enters
  the implementer stage with the failure report injected as
  `inputs.feedback`; the implementer fixes, then the validator runs again.
  Max 2 round-trips; then escalate.
- **Source:**
  [`src/d3bs/core/runners/validator.py`](../src/d3bs/core/runners/validator.py).
  The feedback loop lives in
  [`src/d3bs/core/pipeline.py::_run_feedback`](../src/d3bs/core/pipeline.py).

### 2.6 `mr_author` — LLM agent

- **Job:** Produce ALL the MR metadata from the diff + validation report
  + scope split: title, body, **branch name**, **commit message**,
  labels, draft flag, optional follow-up comment.
- **Inputs:** `$event.ticket`, `$stages.diff_capture.outputs.diff`,
  `$stages.validator.outputs`, `$stages.context_gatherer.outputs`,
  `$event.skip_tests`.
- **Outputs:** `title`, `body`, `branch_name`, `commit_message`, `labels`,
  `draft`, `follow_up_comment` (recorder tool: `record_mr_metadata`).
- **Sandbox:** not needed — the agent consumes the diff, doesn't
  re-read the repo.
- **Retry budget:** `retry.max=2`, `on_failure: escalate`.
- **Source:** prompt at
  [`src/d3bs/agents/prompts/mr_author.md`](../src/d3bs/agents/prompts/mr_author.md).

After `mr_author` succeeds, the orchestrator's `_finalize_mr` (see §3)
is what actually creates the branch, commits, pushes, opens the MR, and
posts the follow-up comment. It also forwards the agent's `labels` to
`GitLabClient.create_mr(labels=...)` (comma-separated), guaranteeing
`"d3bs"` is always present so daemon webhook filtering works.
([`src/d3bs/orchestrator.py::_finalize_mr`](../src/d3bs/orchestrator.py)).

### Pipeline terminal actions

After the six stages run, control returns to
[`solve_ticket`](../src/d3bs/orchestrator.py). Possible paths:

| Pipeline status | Action |
| --- | --- |
| `ok` | `_finalize_mr` (clone was in sandbox, branch + commit + push + create MR + link on Jira). |
| `escalated` | `_post_needs_human` on the Jira ticket. Returns `SolveResult(status="escalated")`. |
| `failed` | Same needs-human comment; returns `SolveResult(status="failed")`. |

---

## 3. Agent vs orchestrator responsibility split — the core invariant

> **Agents decide. The orchestrator acts.**

This is the single most important design decision in d3bs. The LLM
agents never perform networked side effects. Every network write —
*create branch, push, open MR, post Jira comment, post MR comment* — is
the orchestrator's responsibility, in plain deterministic Python, using
data the agents returned.

### Why this split?

1. **Reliability.** A recorder tool's contract is a Pydantic schema. If
   the LLM returns malformed output, the tool call errors out inside the
   sandbox and the LLM is invited to retry. By contrast, if a networked
   tool like `post_comment` lived under LLM control, a validation failure
   *after* posting is already too late — the comment is on the ticket.
2. **Auditability.** Every action d3bs takes is visible in one file
   (`orchestrator.py`). You don't have to wonder whether a particular
   LLM turn decided to open a random issue — it couldn't have.
3. **Security.** Provider tokens never need to be in an agent's
   execution environment. See §4.

### The recorder tools

All defined in [`src/d3bs/core/tools/__init__.py`](../src/d3bs/core/tools/__init__.py)
and assembled into the SDK MCP server by
[`src/d3bs/core/tool_server.py`](../src/d3bs/core/tool_server.py).

| Tool | Pydantic model | Used by |
| --- | --- | --- |
| `record_ticket_analysis` | `TicketAnalysisArgs` | `ticket_reader` |
| `record_context` | `ContextArgs` | `context_gatherer` |
| `record_mr_metadata` | `MRMetadataArgs` | `mr_author` |
| `record_comment_decision` | `CommentDecisionArgs` | `comment_handler` |
| `record_escalation_decision` | `EscalationArgs` | `implementer`, `comment_handler` |
| `run_tests` (executor) | `RunTestsArgs` | `implementer`, `comment_handler` |

`run_tests` is the only tool that runs anything. It `docker exec`s a
test command inside the sandbox and returns the structured outcome. It
is scoped (whitelist of command prefixes:
[`src/d3bs/core/tool_server.py:291`](../src/d3bs/core/tool_server.py))
so it cannot be used as a general-purpose shell — `Bash` exists for
that, and `Bash` itself is intercepted by a hook (§4).

### The 2026-04 mr_author refactor

Before this refactor, the orchestrator computed a deterministic branch
name (something like `d3bs/proj-123`) from the ticket id alone, and
the commit message was a template the orchestrator constructed from the
ticket title. This was brittle — the commit message didn't describe
what was actually changed, it described what the ticket *wanted*.

The refactor moved both decisions under `mr_author`:

- `mr_author` now emits `branch_name` **and** `commit_message` as part of
  `record_mr_metadata`.
- Both fields are **regex-validated on the schema** (see §6). The LLM
  cannot return garbage here.
- The orchestrator's `_finalize_mr`
  ([`src/d3bs/orchestrator.py:398`](../src/d3bs/orchestrator.py))
  reads those fields and runs `git checkout -b`, `git commit`, and
  pushes via GitLab.

Critically, **the orchestrator still owns every git operation**. The
agent just proposes; the orchestrator disposes. The separation is
preserved even though the agent's surface area grew.

```python
# Orchestrator reads mr_author's outputs and acts
branch_name = meta.get("branch_name", "").strip()
commit_message = meta.get("commit_message", "").strip()
# ...
await sandbox.exec(f"git checkout -b {shlex.quote(branch_name)}")
await sandbox.exec(
    f"git add -A && git commit -m {shlex.quote(commit_message)} "
    f"-m 'D3bs-Run-Id: {sandbox.container_id}'"
)
await gitlab.push_branch(repo, workspace=Path(sandbox.workspace_path()), branch=branch_name)
```

See [`src/d3bs/orchestrator.py:449-501`](../src/d3bs/orchestrator.py).

---

## 4. Security boundary

d3bs runs arbitrary code that an LLM generated against a real repo.
That is a big surface. The security story has five layers.

### 4.1 Docker sandbox with 1:1 bind mount

Source: [`src/d3bs/core/sandbox/docker.py`](../src/d3bs/core/sandbox/docker.py).

Every `solve_ticket` run spins up a fresh container from `DevflowConfig.sandbox.image`
(default `python:3.12-slim`). The host path `/tmp/d3bs-run-<uuid>/workspace`
is bind-mounted to the **same absolute path** inside the container. This
"1:1 mapping" is what lets the SDK's native `Read`/`Write`/`Edit`/`Glob`/
`Grep` tools work without rewriting — a path that exists on the host
also exists in the container.

The run directory is created with mode `0o700` — readable only by the
user running d3bs; neighbour users on the host cannot peek at the
cloned source or tokens left on disk.

Hardening flags on the container:

- `--rm` — container is destroyed on stop.
- `--security-opt no-new-privileges` — setuid binaries can't escalate.
- `--memory`, `--cpus`, `--pids-limit` — resource ceilings so a runaway
  agent can't DoS the host. Defaults in `SandboxConfig`: 2 GiB, 2 CPU,
  512 pids. Individually opt-out via `None`.
- Environment stripped to the minimum (`PATH`, `HOME`, Docker/Docker-
  Compose plumbing) via `_minimal_docker_env`; see
  [`src/d3bs/core/sandbox/docker.py:30`](../src/d3bs/core/sandbox/docker.py).

### 4.2 PreToolUse / PostToolUse hooks

Source: [`src/d3bs/core/hooks.py`](../src/d3bs/core/hooks.py),
[`src/d3bs/core/handler_registry.py`](../src/d3bs/core/handler_registry.py).

Three hook handlers are whitelisted in
`HANDLER_REGISTRY`
([`src/d3bs/core/handler_registry.py:145`](../src/d3bs/core/handler_registry.py)):

| Handler | Event | Job |
| --- | --- | --- |
| `route_bash_to_sandbox` | `PreToolUse` | Rewrites every `Bash` call into `docker exec -w <workspace> <cid> sh -c <original>` before the SDK runs it. The agent thinks it's running on its local machine. |
| `guard_file_tools_to_workspace` | `PreToolUse` | Rejects any `Read`/`Write`/`Edit`/`MultiEdit` (and `Glob`/`Grep` with an explicit path) whose target resolves outside the workspace. Uses `os.path.realpath` so `ln -s /etc/passwd workspace/sneaky` then reading through the symlink is caught. |
| `scrub_secrets` | `PostToolUse` | Scans every tool's output for provider tokens + common secret patterns; redacts or blocks before the LLM sees the next turn. |

The key invariant: **the agent whitelist is the only way to add a
handler.** Arbitrary Python imports via YAML overlays are impossible.
Unknown handler names raise `ConfigError` at bind time
([`src/d3bs/core/handler_registry.py:162`](../src/d3bs/core/handler_registry.py)).

### 4.3 Environment allowlists

Docker: `_minimal_docker_env`
([`src/d3bs/core/sandbox/docker.py:46`](../src/d3bs/core/sandbox/docker.py)).

Git: `_minimal_git_env`
([`src/d3bs/core/providers/gitlab.py:52`](../src/d3bs/core/providers/gitlab.py)).

Rationale: both `docker` and `git` honour a large set of environment
variables (e.g. `GIT_SSH_COMMAND`, `GIT_PROXY_COMMAND`, `GIT_EXTERNAL_DIFF`,
`GIT_PAGER`, `GIT_EDITOR`) that can **run arbitrary programs**. A
compromised CI step or a malicious `~/.bashrc` setting one of these
would otherwise be silently honoured by every subprocess call we make.
Both subprocess entry points explicitly `env=` a stripped whitelist
before exec.

### 4.4 The PAT-never-enters-sandbox invariant (H2)

Source: [`src/d3bs/core/providers/gitlab.py::clone()`](../src/d3bs/core/providers/gitlab.py)
and `push_branch()`.

The user's GitLab personal access token must never reach the LLM. If it
did — e.g. via an agent running `cat .git/config` — it would be
embedded in the conversation context sent to Anthropic.

The invariant:

1. **Clone** (host): Uses `git clone https://oauth2:<TOKEN>@host/path.git
   <dest>`. Immediately after success, rewrites `remote.origin.url` back
   to the bare HTTPS form with `git remote set-url`.
2. **Inside the sandbox:** the working tree + `.git/config` contain no
   credentials. The LLM can `cat .git/config` or `Read` any file and
   will see no token — and both file-tool guards deny `.git/` outright
   regardless (phase-0.4 hardening, below).
3. **Push** (host): targets an explicit `https://<configured-host>/<path>.git`
   URL + an explicit `refs/heads/<b>:refs/heads/<b>` refspec (never the
   `origin` remote name, whose URL lives in a file the agent could in
   principle have rewritten), with the token attached via a per-host
   `GIT_CONFIG_KEY_0=http.https://<host>/.extraHeader` **environment**
   variable — never on argv, never a bare/global `http.extraHeader`. Runs
   with `-c core.hooksPath=/dev/null -c credential.helper= -c
   core.sshCommand= -c http.proxy= -c core.fsmonitor=false` so a
   model-written `.git/hooks/pre-push` cannot run with the PAT visible.
   Runs on the host, not in the container.

See [`src/d3bs/core/providers/gitlab.py`](../src/d3bs/core/providers/gitlab.py)
(`GitLabClient.push_branch`, `_credential_env`, `_GIT_HARDENING_ARGS`).

### 4.5 `known_secrets` scrubber

Source: [`src/d3bs/core/secret_scrubber.py`](../src/d3bs/core/secret_scrubber.py).

Two layers of detection:

1. **Known literals.** At pipeline start, the orchestrator collects every
   provider token from `config.providers` into a list and passes it
   to `DefaultStageRunner(known_secrets=...)`. Each PostToolUse hook
   search-and-replaces occurrences in tool output.
   [`src/d3bs/orchestrator.py:219`](../src/d3bs/orchestrator.py).
2. **Pattern-based.** Regexes for GitLab PATs (`glpat-...`), GitHub PATs
   (`ghp_...`/`github_pat_...`), JWTs, `Authorization: Bearer ...`,
   URLs with `user:pass@host`, AWS access keys, and PEM private keys.

Behavior on detection:

- **MCP tool output** (tools starting with `mcp__`): The SDK allows
  rewriting via `updatedMCPToolOutput`. The LLM sees the redacted copy.
- **Native tool output** (`Bash`, `Read`, etc.): The SDK does not allow
  rewriting; the hook **blocks** the tool call. The LLM sees a
  "tool blocked" message instead of the leaked secret.

See [`src/d3bs/core/handler_registry.py:75-137`](../src/d3bs/core/handler_registry.py).

### 4.6 S1 host-match check

Source: [`src/d3bs/orchestrator.py:109-120`](../src/d3bs/orchestrator.py).

Before `solve_ticket` does anything with credentials, it compares
`repo.host` to the host in `config.providers["gitlab"].url`. If they
don't match, it raises `ConfigError` and refuses to proceed.

Without this check, a caller supplying `RepoRef(host="evil.com", ...)`
would cause the orchestrator to happily `git clone https://oauth2:<PAT>@evil.com/...`
— shipping the token off to an attacker-controlled host as Basic-auth.
S1 is a defence against that specific cross-host credential leak.

Identical check in `handle_comments`, see
[`src/d3bs/orchestrator.py:596-602`](../src/d3bs/orchestrator.py).

Phase 0.4 pushed the same check down into `GitLabClient`/`GitHubClient`
themselves (`_check_host`, called at the top of every method that takes a
`RepoRef`) — the orchestrator's S1 check and the workflow path's
`ProviderRouter` are still the first line of defence, but a client that
enforces its own configured host means every caller (engine actions, the
export sidecar, any future entry point) gets the guarantee even if it
forgets to check first.

### 4.7 Correlation-id logger (daemon-readiness)

Source: [`src/d3bs/orchestrator.py`](../src/d3bs/orchestrator.py) —
`_PrefixAdapter`, `_ticket_log(ticket_id)`, `_mr_log(mr_id)`.

When the daemon runs many pipelines concurrently in one asyncio loop,
naive `_log.info("Starting sandbox")` messages interleave into an
ungreppable soup. `_PrefixAdapter` is a `logging.LoggerAdapter` that
prepends `[<ticket_id>]` (or `[MR#<mr_id>]`) to every record so each
pipeline's lifecycle stays followable:

```
[ABC-928] Fetching ticket
[ABC-928] profile cache: hit (test='npm test --silent', lint='npx eslint .', langs=javascript,php)
[ABC-928] Starting sandbox
[ABC-931] Fetching ticket          ← interleaved, different ticket
[ABC-928] Cloning acmecorp/shop-monorepo at branch main into sandbox
```

Implementation note: the prefix is inserted into `msg` itself rather
than exposed via an `extra` field, so any logging handler (stderr,
`RotatingFileHandler`, a structlog bridge) sees it without
configuration. The adapter is created once per pipeline run and
passed through the solve flow; helper functions that already include
`ticket.id` in their messages (`_post_needs_human`) use the module
logger directly.

---

## 5. The data-flow language (`$event`, `$stages`, `skip_if`)

Source: [`src/d3bs/core/pipeline.py`](../src/d3bs/core/pipeline.py).

Pipeline stages never call each other directly. They read from a shared
`ctx` dict with two top-level keys:

- `event` — the event that triggered this pipeline run. For
  `solve_ticket`: `{"ticket": Ticket, "repo": RepoRef, "workspace": str,
  "skip_tests": bool}`.
- `stages` — a dict keyed by stage id; each entry has `status` and
  `outputs`. Populated as stages complete.

### `$event.*` and `$stages.*` references

Stage `inputs` are string-valued references. `$event.ticket` resolves to
the `Ticket` object; `$stages.context_gatherer.outputs.in_scope` resolves
to the list of `ScopeItem` dicts the context_gatherer recorded.

Resolution is in `_resolve_ref`
([`src/d3bs/core/pipeline.py:227`](../src/d3bs/core/pipeline.py)).
Note the defence-in-depth check: path parts starting with `_` are
rejected. Without this, a malicious pipeline YAML could write
`$event.ticket.__class__.__mro__` and reach Python internals — the
same class of attack Jinja2's `SandboxedEnvironment` blocks.

### `skip_if` expressions

`skip_if` is a **sandboxed Jinja2 expression**, not a free Python eval.
Evaluated via `_eval_skip_if`
([`src/d3bs/core/pipeline.py:292`](../src/d3bs/core/pipeline.py)).
The environment is:

```python
_jinja_env = SandboxedEnvironment(
    undefined=StrictUndefined, autoescape=False, keep_trailing_newline=False
)
```

`SandboxedEnvironment` blocks underscore attribute access
(`__class__`, `__globals__`, `__import__`, etc.). `StrictUndefined`
means a typo like `stages.tickit_reader` fails loudly instead of being
silently falsy. Compiled templates are cached per unique expression
([`src/d3bs/core/pipeline.py:289`](../src/d3bs/core/pipeline.py)).

Examples from `solve_ticket`:

```yaml
skip_if: "stages.ticket_reader.outputs.requires_human"
skip_if: "stages.ticket_reader.outputs.requires_human or stages.context_gatherer.outputs.requires_human"
skip_if: "event.skip_tests or not stages.diff_capture.outputs"
```

### Jinja2 renders the prompts too

The same sandbox discipline applies to the agent prompts themselves.
`AgentSpec.render_with` in
[`src/d3bs/core/agent_loader.py:81`](../src/d3bs/core/agent_loader.py)
uses a `SandboxedEnvironment` with a custom filter `truncate_diff`
(used by `mr_author.md` to shrink very large diffs to ~4 KiB).

---

## 6. Branch + commit conventions (2026-04 refactor)

Pre-refactor, the orchestrator made up a branch name like
`d3bs/proj-123` and a commit message like `d3bs: address ticket
PROJ-123`. The refactor moved both decisions to the `mr_author` agent
and added regex validation.

### Branch name

From `MRMetadataArgs` in
[`src/d3bs/core/tools/__init__.py:226-291`](../src/d3bs/core/tools/__init__.py):

```python
_BRANCH_NAME_RE = re.compile(r"^d3bs/[a-z0-9][a-z0-9./_-]{0,79}$")
```

- Must start with `d3bs/` — this is how d3bs recognises its own
  branches for session / branch reconciliation (relevant in Phase 3
  daemon mode, still useful today).
- Only lowercase letters, digits, `.`, `_`, `-`, `/` in the suffix.
- Total length ≤ 80 chars (git is happy above this, but GitLab's UI
  truncates around 90; 80 leaves slack for any prefix/suffix).

Suggested shape documented in the prompt:
`d3bs/<type>-<ticket-id-lower>-<kebab-slug>`, e.g.
`d3bs/feat-abc-928-move-setting-to-profile`.

### Commit message

```python
_COMMIT_SUBJECT_RE = re.compile(
    r"^(?P<type>feat|fix|refactor|chore|docs|test|perf|style|ci|build)"
    r"(?:\([a-z0-9][a-z0-9._/-]*\))?!?:\s.{1,60}$"
)
```

- Conventional Commits: `<type>(<scope>)?: <description>` with type in
  the listed subset.
- **Single line only** — multi-line is rejected by the field validator.
- Max 72 chars total (git stdlib/kernel convention).
- The orchestrator appends a second `-m` with a `D3bs-Run-Id: <uuid>`
  trailer as its own line. git separates the two `-m`s with a blank
  line, producing a clean subject/body split — see
  [`src/d3bs/orchestrator.py:472`](../src/d3bs/orchestrator.py).

### Why the D3bs-Run-Id trailer

It's a machine-readable provenance marker. In Phase 3 daemon mode (not
yet shipped), branch reconciliation reads the remote branch's recent
commits and uses the trailer to tell "did d3bs write this commit?"
vs "did a human push to our branch?" The daemon escalates on unknown
commits rather than force-pushing over the human's work.

---

## 7. `--skip-tests` mode

Set on the CLI:

```
d3bs solve ABC-928 --repo group/app --skip-tests
```

Threaded through to `solve_ticket(skip_tests=True)`
([`src/d3bs/cli.py:125`](../src/d3bs/cli.py)). Then
put on the event envelope as `$event.skip_tests`
([`src/d3bs/orchestrator.py:248`](../src/d3bs/orchestrator.py)).

What changes downstream:

1. **Validator skipped.** Its `skip_if` evaluates to `true`:
   `event.skip_tests or not stages.diff_capture.outputs`.
2. **Implementer prompt branches.** The Jinja2 template in
   `implementer.md` has `{% if skip_tests %}...{% else %}...{% endif %}`
   blocks. In skip mode the prompt tells the agent:
   - Don't call `run_tests` — it'll fail with exit 127 ("command not
     found") and burn tokens looping.
   - Make the minimal edits the proposed approach calls for.
   - Read the edited files back once to sanity-check.
   - Stop.
3. **mr_author forces caveats.** `draft=true`, `labels` includes
   `needs-human`, and the MR body includes a `## ⚠ Testing` section
   explaining that tests were not run and a human reviewer must run them
   locally.

### Why this mode exists

Sandbox images carry one toolchain. If the repo is a Node/PHP backend
and the sandbox image is `python:3.12-slim`, the validator can't run
the project's test suite and the implementer can't call `run_tests`.
Without `--skip-tests`, the pipeline would burn many retry cycles on
"command not found" errors before escalating.

With `--skip-tests`, d3bs still produces a **partial MR** for human
review — an engineer with the right local runtime picks it up, runs
tests, and merges (or iterates). Surface area: frontend JS edits in a
mostly-PHP project, tooling config changes, targeted refactors that
don't need end-to-end validation.

---

## 8. Scope-split flow

Added alongside the 2026-04 refactor. Lives in `context_gatherer`
outputs, surfaces in `mr_author` outputs, is acted on by the
orchestrator.

### In the `context_gatherer`

`ContextArgs` has two list-of-`ScopeItem` fields:

- `in_scope` — tasks the automated pipeline **CAN** handle.
- `out_of_scope` — tasks that need humans (DB migration, PHP backend
  when the sandbox is Python, cross-team API contracts, etc.). Each item
  has `task`, `reason` (why the pipeline can't do it), and
  `suggested_owner`.

See the validator at
[`src/d3bs/core/tools/__init__.py:175`](../src/d3bs/core/tools/__init__.py)
— it blocks the agent from producing an empty split when there's
actually a concrete plan, and blocks the "`requires_human=true` with
non-empty `in_scope`" inconsistency.

The `task_type` field (`feat`/`fix`/`refactor`/`chore`) is picked here
too. It drives the branch prefix and commit subject type downstream. See
the decision tree in
[`src/d3bs/agents/prompts/context_gatherer.md:146`](../src/d3bs/agents/prompts/context_gatherer.md).

### In the `mr_author`

If `out_of_scope` is non-empty, the MR body includes a `## Not covered
in this MR` section listing each item with reason + suggested owner.
The agent is also asked to emit an optional `follow_up_comment` — a
high-visibility reviewer-tagging comment the orchestrator posts on the
MR after creation.

Also forces:

- `draft = true`
- `labels += ["needs-human"]`

See [`src/d3bs/agents/prompts/mr_author.md:168-202`](../src/d3bs/agents/prompts/mr_author.md).

### In the orchestrator

`_finalize_mr` reads `follow_up_comment` and posts it via
`gitlab.post_mr_comment` as a general MR note. Failure to post is
logged as a warning — not fatal — because the MR body already has the
"Not covered" section as a fallback signal.

[`src/d3bs/orchestrator.py:522-531`](../src/d3bs/orchestrator.py).

---

## 9. Error handling

Per-stage, in the pipeline spec:

```yaml
retry:
  max: 2
  backoff: exponential
  on_failure: escalate        # or skip_remaining, or raise
  feedback_to: implementer    # (validator only)
```

From `RetryPolicy` in
[`src/d3bs/core/pipeline.py:46`](../src/d3bs/core/pipeline.py).

### Retry semantics

- `max: N` → try N+1 times total (the initial attempt + N retries).
- `backoff: exponential` → placeholder; today there's no wait between
  attempts, this lands in Phase 4 hardening.
- `on_failure: escalate` → after retries are exhausted, mark the stage
  as `escalated` and stop the pipeline. The caller's
  `on_failure.action` (e.g. `post_needs_human_comment`) runs.
- `on_failure: skip_remaining` → stop cleanly, no retry, pipeline ends
  with whatever is done so far. Not used in `solve_ticket` today.
- `on_failure: raise` → raise `PipelineError` to the caller. Used for
  unrecoverable config errors only.
- `feedback_to: <stage_id>` → after a failed attempt (before the retry
  counter increments), re-enter the named stage with the failure report
  injected as `inputs.feedback`. Used by the validator to re-enter the
  implementer with structured lint/test output.
  The implementer prompt renders a dedicated `{% if feedback %}` block
  at the top (see
  [`src/d3bs/agents/prompts/implementer.md`](../src/d3bs/agents/prompts/implementer.md),
  "⚠ Retry — previous validation failed") that surfaces
  `feedback.from_stage`, `feedback.error`, and `feedback.outputs` so
  the agent can diagnose the specific failure rather than repeating
  the same change. Without that block the feedback was dropped on the
  floor — added in the 2026-04 prompt sweep.

### Hard caps everywhere

- Pipeline stages: bounded retries.
- Implementer's inner loop: **4 attempts** to get tests green before it
  calls `record_escalation_decision` itself
  ([`src/d3bs/agents/prompts/implementer.md:74`](../src/d3bs/agents/prompts/implementer.md)).
- Validator `feedback_to: implementer`: max 2 rounds (from `retry.max: 2`).
- Agent wall clock: every agent has a `timeout_seconds` on its
  AgentSpec; the stage runner wraps the SDK query in `asyncio.wait_for`.
  ([`src/d3bs/core/stage_runner.py:158`](../src/d3bs/core/stage_runner.py)).
- Agent turn count: `max_iterations` passed to `ClaudeAgentOptions.max_turns`.

Nothing retries forever. If d3bs is stuck, the pipeline
escalates, posts a "needs human" comment on the ticket, and the CLI
exits with code 10.

### Where the needs-human comment goes

- `solve_ticket`: posts on the Jira ticket via
  [`_post_needs_human`](../src/d3bs/orchestrator.py:541).
- `handle_comments`: posts on the MR via
  [`_post_mr_needs_human`](../src/d3bs/orchestrator.py:897).

Both are best-effort: posting failures are logged at WARNING, not
raised, because the caller has no better recovery path.

---

## 10. Where to extend

### Overlay YAMLs

Both agents and pipelines have dict-literal defaults in
`BUILTIN_AGENTS` / `BUILTIN_PIPELINES`. Pass `--overrides <dir>` to
`d3bs solve` and the loaders merge user YAML on top of the defaults:

- `<dir>/agents/<name>.yaml` — overlays an agent's `prompt`, `tools`,
  `model`, `max_iterations`, `timeout_seconds`, `hooks`. Top-level keys
  replace; `hooks` merges per-event.
  ([`src/d3bs/core/agent_loader.py::load_agent`](../src/d3bs/core/agent_loader.py)).
- `<dir>/pipelines/<name>.yaml` — overlays a pipeline's `stages`,
  `on_failure`, etc.
  ([`src/d3bs/core/pipeline.py::load_pipeline`](../src/d3bs/core/pipeline.py)).

The YAMLs may use `${VAR}` / `${VAR:-default}` for env interpolation;
any unset required var raises at load time.
([`src/d3bs/core/config.py:58`](../src/d3bs/core/config.py)).

### Custom hooks

Not via free Python imports — via the **security-whitelisted
`HANDLER_REGISTRY`**
([`src/d3bs/core/handler_registry.py:145`](../src/d3bs/core/handler_registry.py)).
An agent YAML says `handler: my_hook`; the registry resolves that name
to a factory callable. If you want a new handler, add it to the
registry in code, not YAML. The registry fails loudly on unknown names.

### Custom non-LLM stage runners

The dispatcher in
[`src/d3bs/core/pipeline.py::make_runner_dispatcher`](../src/d3bs/core/pipeline.py)
routes `StageSpec.runner` strings to callables. The orchestrator wires
`builtin:validator` and `builtin:diff_capture` today:

```python
dispatcher = make_runner_dispatcher(
    llm_runner,
    non_llm_runners={
        "builtin:validator": make_validator_runner(),
        "builtin:diff_capture": make_diff_capture_runner(),
    },
)
```

See [`src/d3bs/orchestrator.py:231-237`](../src/d3bs/orchestrator.py).
To add another non-LLM stage (e.g. a `security_scanner` running Semgrep,
or a `docs_updater`), write a runner factory under
`src/d3bs/core/runners/`, register it in the dispatcher's dict, then
reference it in a pipeline with `runner: builtin:security_scanner`.

### Adding a new agent

1. Add a prompt at `src/d3bs/agents/prompts/<name>.md`.
2. Add a recorder tool + Pydantic model in
   `src/d3bs/core/tools/__init__.py` and register it in
   `src/d3bs/core/tool_server.py::_TOOL_FACTORIES`.
3. Add a `BUILTIN_AGENTS[<name>]` entry with the tool whitelist,
   `max_iterations`, `timeout_seconds`, `hooks`.
4. Reference the agent from a stage in a pipeline.

---

## 11. What's planned, not shipped

> **Status reconcile (2026-08-24):** most of what this section once listed
> as planned has shipped — all three cache tiers, daemon mode, structured
> logging, and the `scrub_secrets` hook (see `CHANGELOG.md` 0.1.0). The
> entries below are updated to reflect reality; only the warm container
> pool and the "other deferred items" remain open.

### Caching — three tiers

All three tiers have shipped. See §12 below for the live design.

1. **Warm-clone cache** (`~/.cache/d3bs/clones/<host>/<ns>/<name>/`) —
   **shipped (M4)**. Copy-on-read from a cached clone kept fresh via
   `git fetch` + `git reset --hard origin/<default>` instead of a cold
   `git clone` into a new `/tmp/d3bs-run-<uuid>` every time. On
   first access the cold clone still happens; subsequent runs drop
   from ~3 min + 300 MB network to ~3-5 s of `cp -a`. Credentials
   never land in the cache's `.git/config`. Bypassable with
   `--no-cache`; force-refresh with `--refresh-cache`.
2. **Project-profile cache** (`~/.cache/d3bs/profiles/<host>/<ns>/<name>.json`) —
   **shipped (M1+M2+M3)**. Detected tech-stack facts (languages,
   test/lint commands, top-level layout) persisted per-repo, keyed on
   SHA-256s of the top-level manifest files. See §12.
3. **Per-ticket context cache** (`~/.cache/d3bs/contexts/<host>/<ns>/<name>/<ticket>.json`) —
   **shipped (M6)**. Cache the whole `ContextArgs` dump per (repo,
   ticket), keyed on `ticket.updated_at` + SHAs of the
   `relevant_files`. Skips the entire `context_gatherer` stage on a
   hit.

Tiers 1+2 are opt-outable via `--no-cache` on `d3bs solve` today
(wired in M4); `--no-cache` on `d3bs run <preset>` and
`d3bs comments` is a small follow-up.

### Phase 3 — daemon mode

Long-running `d3bs daemon start` that accepts webhooks from Jira and
GitLab, queues events, and runs pipelines on a worker pool. Includes
session resume (SQLite session store), idempotency tracking, and
branch reconciliation. **Status:** SHIPPED (2026-04-27) — see
`src/d3bs/daemon.py`, `core/webhooks/`, `core/worker.py`, and
[`docs/deployment.md`](deployment.md) for running it in production.

### Phase 4 — warm container pool

Instead of `docker run` + `docker stop` per task, keep a small pool of
idle containers per repo and claim one on task start. Fixes the
~5–15 s cold-start latency today caused by image init + `git` install.
**Status:** planned; orthogonal to the caching plan above.

### Other deferred items

- **Security scanner stage** (Semgrep + secret scan). There's already a
  stubbed `security_report` field in `validator` outputs; the field
  is just `{"skipped": True}` today.
  ([`src/d3bs/core/runners/validator.py:85`](../src/d3bs/core/runners/validator.py)).
- **GitHub provider**. `RepoProvider` ABC exists, but today only
  `GitLabClient` implements it.

---

## 12. Caching (all three tiers shipped)

### Motivation

The first run against a fresh `acmecorp/shop-monorepo`-sized monorepo
spends roughly:

- **~3 min** on `git clone` (disk + network, 60k files).
- **~15 s** on `apt-get install git` because `python:3.12-slim`
  doesn't carry it.
- **~3-4 k tokens** on the `context_gatherer` agent's Pass 0 —
  re-discovering the same manifest files, test command, and lint
  command that never change run-to-run unless the repo itself
  changes.

None of that work is ticket-specific. The caching subsystem persists
it to `$XDG_CACHE_HOME/d3bs` (falling back to `~/.cache/d3bs`)
so subsequent runs reuse it.

### Cache root resolution

`core/cache/__init__.py::cache_root(override=None)` resolves in this
order:

1. Explicit `override` argument — tests pass `tmp_path`.
2. `D3BS_CACHE_ROOT` environment variable.
3. `$XDG_CACHE_HOME/d3bs`.
4. `~/.cache/d3bs`.

`SandboxConfig.cache_root` in `core/config.py` is the YAML /
programmatic override knob. Directories are created with mode `0o700`.

### Tier 2 — project profile (SHIPPED — M1, M2, M3)

Module: [`src/d3bs/core/cache/profile_cache.py`](../src/d3bs/core/cache/profile_cache.py).
Lock primitives: [`src/d3bs/core/cache/locks.py`](../src/d3bs/core/cache/locks.py).

**Data shape** — `ProjectProfile` (Pydantic BaseModel):

```python
class ProjectProfile(BaseModel):
    version: int            # bumped on breaking schema changes
    repo_key: str           # "<host>/<namespace>/<name>"
    detected_at: datetime   # UTC, informational
    head_sha: str | None    # current git HEAD when detected
    manifest_shas: dict[str, str]  # filename → sha256(contents)
    languages: list[str]
    primary_language: str
    test_command: str       # e.g. "npm test --silent"
    lint_command: str       # e.g. "npx eslint ."  (empty = skip)
    package_managers: list[str]
    top_level_layout: TopLevelLayout   # dirs + key_files
    architectural_notes: str            # free-form, optional
```

**Persistence path** —
`<cache_root>/profiles/<host>/<namespace>/<name>.json`. Written
atomically (tempfile → fsync → `os.replace`). Mode `0o600`.

**Invalidation** is **content-addressed, not time-based**:

- Tracked manifests: `package.json`, `pyproject.toml`,
  `composer.json`, `Cargo.toml`, `go.mod`, `pom.xml`, `build.gradle`,
  `build.gradle.kts`, `.eslintrc.{json,js,yml}`, `ruff.toml`.
- On cache load, each manifest's current SHA-256 is compared against
  the stored value.
- Any differ → stale → re-detect. Any tracked manifest newly present
  → stale. Any tracked manifest newly missing → stale.
- **Editing a source file does NOT invalidate the profile.** Only
  changes to the manifests above trigger re-detection.

**Concurrency** — `fcntl.flock` on a per-repo lockfile:

- Readers take `LOCK_SH` (shared). Multiple solves against the same
  repo can read concurrently.
- Writers (re-detect + persist) take `LOCK_EX` (exclusive).
- Timeout default 30 s. On timeout the caller falls back to "detect
  without caching" rather than blocking indefinitely.
- After acquiring `LOCK_EX`, the writer re-reads the file: a second
  process that raced on detection collapses to a cache-hit path
  instead of duplicate work.

**Where the profile is consumed** (the M3 wiring):

1. **Orchestrator** (`src/d3bs/orchestrator.py`): after the sandbox
   is up and the repo is cloned, `_load_or_detect_profile()` runs on
   the HOST (no sandbox round-trips — the 1:1 bind mount means the
   host already sees the cloned tree). The orchestrator logs
   `profile cache: <hit|miss|stale|version-mismatch|refresh>` for
   observability.
2. **Validator runner** is seeded via `make_validator_runner(
   default_test_command=profile.test_command,
   default_lint_command=profile.lint_command)`. On a cache hit the
   validator skips its own `ls`-based sandbox detection.
3. **`run_tests` MCP tool** is seeded via
   `DefaultStageRunner(preferred_test_command=...)` →
   `build_tool_server(preferred_test_command=...)` →
   `_make_run_tests_tool(preferred_test_command=...)`. The internal
   `detected_cache` dict is pre-populated for the current sandbox
   path, so the first invocation with an empty `command` field uses
   the cached value directly.
4. **`context_gatherer.md` Pass 0** has a
   `{% if project_profile|default(false) %}` block that renders a
   "Pre-known profile" section with the cached facts. The agent is
   told to skip the manifest scan and jump straight to ticket-
   specific exploration (Pass 1+). On a cache miss the classic
   Pass-0 guidance renders instead.

**Error handling** — profile detection failure (bad FS, permission,
corrupt cache even after re-detect) is logged and swallowed; the
orchestrator proceeds with `profile=None`, which fully degrades to
pre-cache behaviour. **A broken cache MUST NEVER fail a solve.**

### Tier 1 — warm clone (SHIPPED — M4)

Module: [`src/d3bs/core/cache/clone_cache.py`](../src/d3bs/core/cache/clone_cache.py).

**What it does** — keep a persistent per-repo clone at
`<cache_root>/clones/<host>/<namespace>/<name>/`. On each
`ensure_warm_clone()` call:

1. If the cache is empty or missing a `.git` dir → **cold clone**
   (via `GitLabClient.clone()` — same path as before, same credential
   scrub). Status: `miss`.
2. If the cache is present and valid → `git fetch` (via the new
   `GitLabClient.fetch_origin()`, which attaches the PAT via a per-host
   `GIT_CONFIG_*` environment triple — no credentials ever land in
   `.git/config`, and none appear on argv) + `git reset --hard
   origin/<default_branch>`. Status: `hit`. With `refresh=True`,
   status is `refresh` for observability.
3. If the cache looks valid but the fetch/reset fails mid-sync →
   **self-heal**: `rmtree` + cold clone. Status: `rebuilt`.
4. If another process holds the exclusive lock longer than
   `lock_timeout_seconds` (default 300 s) → **bypass**: return a
   status string so the caller can fall back to an un-cached
   `/tmp` clone. A broken cache must never block a solve.

Then `copy_into()` does `cp -a <cached_path>/. <dest>/` to drop the
tree into the sandbox scratch dir. ~3-5 s for a 60k-file monorepo on
APFS; the old cold-clone path was ~3 minutes over the network.

**Validity marker** — each cache directory carries a
`.d3bs-cache-marker` file whose contents are the `repo_key`
(`<host>/<namespace>/<name>`). On access, `ensure_warm_clone` reads
and compares against the expected key; mismatch (a bug in
`clone_path_for` or a user who manually swapped clones) triggers
the rebuild path.

**Security** — all three H2-related invariants hold:

- The cache's `.git/config` has the bare URL only (no PAT) — scrubbed
  by `GitLabClient.clone()`'s post-clone step.
- `fetch_origin()` injects the PAT via a per-host `GIT_CONFIG_KEY_0=
  http.https://<host>/.extraHeader` environment variable, only after
  verifying the cache dir's existing `origin` URL host matches the
  configured GitLab host.
- `copy_into()` runs on the host with a minimised env (`PATH`, `HOME`,
  `LANG`, `LC_ALL`) via explicit `asyncio.create_subprocess_exec` —
  no shell, no attacker-controllable env vars, no `LD_PRELOAD`.

**CLI flags** — added to `d3bs solve`:

- `--no-cache` — bypass the cache entirely; every run does a cold
  clone into `/tmp/d3bs-run-<uuid>/`.
- `--refresh-cache` — honour the cache but force a fetch+reset even
  if it appears up to date.

`d3bs run <preset>` and `d3bs comments` don't have the flags
yet; they always cache. Planned to backfill in a small follow-up.

**Failure policy** — the orchestrator wraps the cache call in a
top-level `try/except`: any cache failure logs a warning and falls
through to the cold-clone path (`await gitlab.clone(...)`). The
solve completes, just slower. Regression-locked by
`test_orchestrator.py::test_cache_failure_falls_back_to_cold_clone`.

### Tier 3 — per-ticket context (SHIPPED — M6)

`<cache_root>/contexts/<host>/<namespace>/<name>/<ticket_id>.json`.
Shape: the full `ContextArgs` dump + invalidation keys
(`ticket.updated_at` + SHAs of every file in `relevant_files`). On a
hit, the orchestrator synthesises a `StageResult` for the
`context_gatherer` stage and short-circuits the LLM call entirely —
the implementer still receives the full context via the normal
`$stages.context_gatherer.outputs` ref.

### CLI knobs (shipped)

`--no-cache` and `--refresh-cache` are wired on `d3bs solve`;
`--cache-root` on the `cache` subcommands (also honoured via
`D3BS_CACHE_ROOT` / `DevflowConfig.sandbox.cache_root`). Extending
`--no-cache` to `run <preset>` and `comments` remains a small
follow-up.

---

*End. If anything here is wrong, the code is authoritative; fix the doc.*
