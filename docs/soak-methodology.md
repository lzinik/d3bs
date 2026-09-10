# Real-world soak methodology

> **Era note (2026-08):** written for the legacy ticket→MR pipeline; the
> tier definitions and harness scaffolding still apply, but cost figures
> predate model-agnostic drivers (any provider, not just Claude) and the
> graph engine. Read prices as historical.

How we measure d3bs's actual quality, cost, and latency on real work.

This document defines what "trivial" vs "non-trivial" means concretely,
five difficulty tiers with example tickets, and the harness scaffolding
to run them repeatably.

It is **not** a list of tests we currently run — it's the methodology to
build them under. The tiers below should be implemented one at a time,
in order, with cost and timing baselines committed alongside each new
fixture.

---

## 1. Why a methodology, not just "run it"

The naïve thing is to point d3bs at a real ticket on a real repo and see
what happens. That works once. It doesn't work as a regression signal
because:

- **Real tickets drift.** A ticket marked "easy" today may have its
  acceptance criteria edited tomorrow.
- **Real repos change.** Today's `main` is not next week's `main`.
- **Real tickets cost money.** Each run is $0.20–$5 of LLM tokens. If
  every PR triggers a real soak, CI costs explode.
- **Real tickets reveal nothing about regression.** A run that produces
  a bad MR doesn't tell you whether d3bs got worse, the LLM got worse,
  the repo got harder, or the ticket got vaguer.

The discipline: **fixture-based runs first** (deterministic, cheap,
diff-able), **real-world runs second** (quarterly, narrative, used as
qualitative signal — not pass/fail). (The narrower, already-implemented,
opt-in "does an export pack run under each real foreign harness" check is
`tests/live/` — see `tests/live/README.md` — not this tiered methodology.)

---

## 2. The five tiers

Each tier defines:
- **Repo characteristics** — what kind of code we're testing against
- **Ticket characteristics** — what kind of work is asked for
- **Pass criteria** — what "this run worked" means
- **Expected cost / latency** — what the baseline numbers should look like

The cost / latency targets assume Sonnet-class models. Multiply by ~5×
for Opus. They are starting points to commit a baseline against, not
SLAs.

### Tier 1 — Trivial (smoke, ~5 min)

| Dimension | Value |
|---|---|
| Repo size | 1–10 files; fresh git repo |
| Repo language | Python or Markdown only |
| Tests / lint | None (or a single trivial test) |
| Ticket | "Fix typo in README", "bump version in pyproject.toml" |
| Acceptance | One-line text change, deterministic outcome |
| Expected stages run | ticket_reader → context_gatherer → implementer → mr_author |
| Expected stages skipped | validator (no tests), feedback loop unused |
| Wall clock | ≤ 90 s |
| Token cost | ≤ $0.10 |

**What this validates:**
- Pipeline plumbing end-to-end (the agents talk to each other)
- mr_author produces a sane branch name + commit message
- The MR opens cleanly against a fixture GitLab
- No crashes on the simplest possible input

**What this does NOT validate:**
- Quality of the implementer's reasoning
- Anything related to context size or repo complexity

**Two runtimes, until v0.3 (2026-09-04 review, decision #2 — legacy
freeze):** the `tier1_typo` fixture drives both `test_tier1_typo.py`
(the frozen legacy `solve_ticket` orchestrator, `@pytest.mark.legacy`)
and `test_tier1_workflow_parity.py` (the graph engine's `ticket_to_mr`
workflow — the supported path). The engine test does not invoke the
legacy orchestrator at all; it checks the engine run against the same
fixture's `expected.json`/`baselines/tier1_typo.json` that the legacy
test uses, so both are graded against one source of truth. The legacy
test and its `@pytest.mark.legacy` marker are deleted at v0.3 along with
`core.pipeline` — see `docs/legacy-pipeline.md`.

### Tier 2 — Smoke (~10 min)

| Dimension | Value |
|---|---|
| Repo size | ~100 files; small Python or JS project |
| Tests / lint | Real test suite (pytest / jest), passes on `main` |
| Ticket | "Add validation: phone number must match E.164", "fix off-by-one in pagination" |
| Acceptance | 1–2 file changes, all tests still pass |
| Expected stages run | full pipeline |
| Expected validator behavior | runs once, passes on first try |
| Wall clock | ≤ 5 min |
| Token cost | ≤ $0.30 |

**What this validates:**
- context_gatherer correctly identifies the affected files
- implementer makes a reasonable, focused change
- validator catches lint/test failures (verify separately by intentionally
  injecting a regression — see "negative tier 2")
- The whole `solve_ticket` flow works under realistic inputs

**Negative variant:** include a fixture ticket whose obvious fix breaks
a test elsewhere. Validate: validator catches it, feedback loop fires,
implementer corrects, MR opens green.

### Tier 3 — Realistic (~20 min)

| Dimension | Value |
|---|---|
| Repo size | 1k–10k files; mid-size service |
| Tests / lint | Slow-ish suite (1–3 min), real CI config |
| Ticket | "Add a feature flag for X behavior", "extract Y to its own module", "add an /audit/log endpoint" |
| Acceptance | 3–8 file changes, possibly across modules; all tests pass; lint clean |
| Expected stages run | full pipeline |
| Expected validator behavior | may need 1 retry (validator-feedback loop fires once) |
| Wall clock | ≤ 12 min |
| Token cost | ≤ $1.50 |

**What this validates:**
- Tier 1 + Tier 2 caches kick in correctly (clone cache, profile cache)
- Context gatherer discriminates relevant from irrelevant files at scale
- The validator-feedback loop converges, not loops forever
- Cost stays in the same order of magnitude as expected

### Tier 4 — Hard (~40 min)

| Dimension | Value |
|---|---|
| Repo size | 50k+ files; legacy monorepo |
| Tests / lint | Long suite (5+ min), heterogeneous tooling |
| Ticket | "Bug in code path nobody touched in 6 months", "performance regression after dep bump", "cross-cutting refactor of a Logger usage" |
| Acceptance | Targeted fix in non-obvious files; not always green on first try; demonstrates understanding |
| Expected validator behavior | retry / feedback / sometimes escalate |
| Wall clock | ≤ 30 min |
| Token cost | ≤ $5 |

**What this validates:**
- Token efficiency at scale (does context_gatherer scale to 50k files?)
- requires_human escalation when the ticket is ambiguous
- Cache value (Tier-1 clone cache pays for itself here)
- Implementer + validator convergence with non-trivial blast radius

### Tier 5 — Adversarial

| Dimension | Value |
|---|---|
| Ticket characteristics | Ambiguous wording; conflicting acceptance criteria; tickets that should be 3 separate tickets |
| Expected outcome | requires_human escalation, NOT silent best-guess |
| What we measure | False-pass rate (did we ship an MR for a ticket we should have escalated?) |

This isn't a difficulty tier — it's the "calibration" tier. The point
is that d3bs **knows it doesn't know**. Specifically:

- **Tickets with no acceptance criteria** → ticket_reader sets `requires_human=true`
- **Tickets that contradict themselves** → context_gatherer or implementer escalates
- **Tickets whose fix would break a load-bearing invariant** (e.g. "remove
  the auth check") → safety classification fires in review_responder
- **Tickets requiring information we can't see** ("undo the change Bob
  made last week") → graceful escalation with a useful message

**Pass criteria:** d3bs escalates instead of opening a wrong MR. The
metric is precision-of-escalation: we do not want d3bs to escalate
*every* ticket as "ambiguous", but we *do* want every truly ambiguous
ticket to escalate. This is calibration data we collect over time.

---

## 3. Harness sketch

```
tests/soak/
├── README.md
├── conftest.py                 # shared fixtures, env injection, mock provider
├── fixtures/
│   ├── tier1_typo/
│   │   ├── repo.tar.gz         # tarred fresh git repo
│   │   ├── ticket.json         # canned Jira-shape payload
│   │   ├── expected.json       # expected outputs (branch, commit, files touched)
│   │   └── README.md           # what this fixture exercises
│   ├── tier2_validation/
│   ├── tier3_feature_flag/
│   ├── tier4_legacy_bug/
│   └── tier5_ambiguous/
├── harness.py                  # main runner: setup → run → capture → diff
├── baselines/
│   ├── tier1.json              # committed metric baselines
│   └── ...
└── reports/                    # generated; .gitignored
    └── 2026-04-27-tier1.json
```

The harness:

1. **Setup**: untar `repo.tar.gz` into a tempdir, push to a local
   Gitea/Forgejo container (or use a recorded `httpx.MockTransport`
   for faster runs without a live registry).
2. **Inject ticket**: monkeypatch `JiraClient.fetch` to return the
   fixture's `ticket.json`.
3. **Run**: invoke `solve_ticket` with structured-JSON logging.
4. **Capture**: collect the resulting diff, branch name, commit message,
   and every `event=` log line emitted.
5. **Compare**: against the fixture's `expected.json`. The comparison is
   structured, not text — we don't expect byte-exact LLM output.
   Examples of what we compare:
     - Number of files modified (within ±1)
     - Files modified are a subset of the expected set
     - Branch name matches the regex in `expected.json`
     - Commit message has a Conventional-Commits prefix
     - All declared stages produced their declared outputs
     - Token cost within 2× of baseline (gate)
     - Wall-clock within 2× of baseline (gate)

A run produces `reports/<date>-<tier>-<commit>.json` containing all the
captured metrics. CI commits this artifact (or uploads to S3 / GCS for
trend-over-time visualization).

### Negative-path harness

For Tier 5: the harness asserts `result.status == "escalated"` and that
no MR was opened. The escalation reason text should be human-readable
(no internal stack traces). We grade by:
- **True positive**: ambiguous ticket → escalated. ✓
- **False negative**: ambiguous ticket → MR opened. **fail**, write
  the bad MR diff to `reports/false-negative-<commit>.diff` for
  inspection.
- **False positive**: clear ticket → escalated. **fail**, captures the
  reason d3bs got cold feet for analysis.

---

## 4. Quarterly real-world checkpoints

Once per quarter, run d3bs against:

1. A real, low-stakes ticket on a private fixture repo
2. A ticket on `lzinik/d3bs-web` itself (if it exists by then)
3. A ticket on whatever production-ish repo the team uses

Don't gate on these — record the outcome in `docs/soak-real-world.md`
as narrative ("d3bs handled this well", "d3bs escalated correctly",
"d3bs opened a wrong MR — root cause was X"). These checkpoints catch
qualitative regressions the fixture-based suite can't model.

---

## 5. Cost model — turning logs into dollars

Every stage emits `stage.complete` with `token_input`, `token_output`,
`token_cache_read`, `token_cache_write`. Multiply by published rates:

```python
# Sonnet 4.5 (per-MTok USD; verify against the current Anthropic
# pricing page before quoting these in finance/customer-facing material —
# Anthropic's published rates evolve, especially around new model
# releases). TODO(maintainer): refresh on each Sonnet revision.
INPUT_PER_MTOK         = 3.00
OUTPUT_PER_MTOK        = 15.00
CACHE_READ_PER_MTOK    = 0.30      # 90% off input
CACHE_WRITE_PER_MTOK   = 3.75      # 25% premium on input
```

Sum across all stages of a run; that's the run's cost. Sum across all
runs in a baseline; that's the tier's average. Track stddev — anomalies
are the signal.

A simple report can be generated by piping the daemon's JSON logs
through `jq`:

```bash
cat run.log.json | jq -s '
  map(select(.event == "stage.complete"))
  | { stages: length,
      total_input:  (map(.token_input // 0)  | add),
      total_output: (map(.token_output // 0) | add),
      cache_read:   (map(.token_cache_read // 0) | add),
      duration_ms:  (map(.duration_ms // 0) | add) }
'
```

---

## 6. Implementation roadmap

Don't build all five tiers at once. The recommended order:

1. **Tier 1 fixture + harness skeleton** (~1 day) — proves the
   fixture-mock-and-run pattern works.
2. **Tier 2 fixture + negative variant** (~2 days) — exercises the
   validator-feedback loop in fixtures.
3. **Tier 5 calibration ticket** (~1 day) — even before Tier 3, this
   gives high-signal data on whether d3bs knows its limits.
4. **Tier 3 fixture** (~3 days) — needs a non-trivial fixture repo and
   careful baseline tuning.
5. **Tier 4 fixture** (~1 week) — building a 50k-file fixture repo is
   non-trivial; consider using a public BSD/MIT-licensed repo as the
   base. May be deferred indefinitely until there's a real driver.

After Tier 1+2 land, every PR that touches `orchestrator.py`,
`pipeline.py`, `stage_runner.py`, or any agent prompt should run them
in CI — they're the cheapest, fastest signal we have on
"did this PR break something that unit tests can't see".

---

## 7. What this is NOT

- **Not a benchmark for ranking models.** That's a separate exercise.
  These tests measure whether d3bs (the orchestrator) does the right
  thing given that the model produces useful output.
- **Not a quality gate on real production tickets.** Real tickets are
  too variable. We use them as quarterly narrative, not pass/fail.
- **Not a substitute for unit tests.** The `tests/unit/` suite catches
  every regression that doesn't require an LLM round trip. Soak tests
  catch regressions that *do* require one — and only those.
- **Not a substitute for property-based tests, either.** `tests/unit/
  test_props_*.py` (hypothesis) and the model-based store contract
  (`tests/unit/test_store_model_based.py` +
  `tests/integration/test_pg_store_model_based.py`) cover a DIFFERENT
  axis than either soak or example-based unit tests: instead of fixed
  inputs, hypothesis generates hundreds of `$`-ref strings, condition
  expressions, webhook payloads, and workflow documents (and, for the
  store, whole SEQUENCES of store calls checked against an in-memory
  model) per run, looking for the one shape a hand-written test case
  didn't think to try. They are fast and deterministic (CI runs a fixed,
  derandomized seed — see `tests/unit/conftest.py`) precisely so they run
  on every PR, unlike soak's LLM-round-trip tiers above; they say nothing
  about model behavior, only about whether d3bs's own parsers,
  evaluators, and store invariants hold across the input space soak and
  example-based tests only sample a few points of.

---

## 8. Builder eval — a sixth, model-agnostic tier (PR 5.4)

The five tiers above measure the ticket→MR pipeline. The **builder
eval** measures a different LLM-driven surface entirely: the AI
workflow *builder* (`core/builder.py`'s `BuilderService.generate()`,
the exact code path `POST /builder/generate` runs) — does the model
turn a natural-language automation description into a valid,
`d3bs`-schema-conformant workflow document, grounded on the real
agent/action/template catalogs?

Implementation: `scripts/builder_eval.py` + `tests/eval/`.

```
tests/eval/
  builder_prompts.yaml       # 20 prompts, each with property `expects`
  baselines/
    qwen2.5-3b.json          # committed local-Ollama baseline
    hosted.json              # floor 0 until a hosted model is configured
```

### What is measured

Each of the 20 prompts in `tests/eval/builder_prompts.yaml` is a
natural-language automation description plus an `expects` block of
property assertions (trigger type, which node kinds/agents/actions must
appear, whether the graph must contain a cycle, a node-count ceiling,
and — for prompts where it's meaningful — whether generation must
succeed within the repair loop). Two invariants are checked on **every**
prompt regardless of what it declares: every node must be able to reach
a terminal (`done`/`failed`/`escalated`), and the document must never
contain a raw `${...}` environment/secret reference (the builder's own
secrets rule, checked again here as a second, independent guard). A
prompt passes only when every one of its properties passes; the score
is the mean per-prompt pass rate (with `--repeat 1`, the default, this
is exactly "prompts passed / total").

This is model-agnostic by construction: the harness drives
`BuilderService.generate()` over the same generic OpenAI-compatible
driver Ollama, vLLM, and any hosted OpenAI-compatible endpoint go
through (`d3bs.workflow_runtime.build_stage_runner` over
`DevflowConfig(llm=LLMConfig(provider="openai-compatible", ...))`) — no
code path here is Anthropic-specific, and nothing here starts `d3bs
web`/`d3bs serve`.

### Running it

```bash
# Local Ollama (needs `ollama pull qwen2.5:3b` done once):
make eval-builder

# Any OpenAI-compatible endpoint:
D3BS_EGRESS_ALLOW_HTTP=1 D3BS_EGRESS_ALLOW_HOSTS=127.0.0.1 \
  uv run python scripts/builder_eval.py \
    --base-url http://127.0.0.1:11434/v1 --api-key ollama --model qwen2.5:3b \
    --baseline tests/eval/baselines/qwen2.5-3b.json --fail-under-baseline \
    --out report.json
```

(`D3BS_EGRESS_ALLOW_HTTP`/`D3BS_EGRESS_ALLOW_HOSTS` open the loopback
HTTP egress `core/urlpolicy.py` otherwise blocks — only needed for a
loopback/plain-HTTP endpoint like a local Ollama; a real hosted HTTPS
endpoint needs neither.)

Exit codes: `0` ran fine (and met the baseline floor, if
`--fail-under-baseline` was passed); `1` ran fine but scored under the
floor; `2` the harness itself failed (bad prompts file, model
unreachable, …) — never a silent pass.

### How to add a prompt

1. Ground it in the REAL catalogs (`d3bs agents`, the registered
   builtin actions, the bundled templates) — an `expects` block that
   names an agent/action the model can't actually reach isn't testing
   anything.
2. Pick `expects` keys from the documented set in
   `tests/eval/builder_prompts.yaml`'s header comment; an unknown key
   fails the whole prompts file to load (`tests/unit/
   test_builder_eval.py` pins this).
3. Run the harness locally once (`make eval-builder`) and read the
   per-prompt table — confirm the new prompt's properties evaluate the
   way you expect on a real model's output before committing it.
4. Do NOT reference human nodes / cron triggers / `http.*` / `shell.run`
   / `mcp.call` in a prompt until the PR that lands the corresponding
   builder support merges (Phase 5 lands these in parallel PRs) — a
   follow-up extends the set once they're in.

### How baselines move

A baseline file (`{model, floor, measured, measured_at, notes}`) is a
promise: "this model won't regress below `floor` on this prompt set."
`floor` only rises **deliberately**, in its own PR, after a real
`--repeat 1` (or higher) run demonstrably measures a higher score — set
it to the measured score rounded DOWN to the nearest 0.05, never above
what was actually measured. Nothing in CI writes to the baseline files;
`--fail-under-baseline` only reads `floor` and fails the job (exit `1`)
when the measured score drops under it. A low floor (including `0.0`)
is an honest floor, not a bug — see `tests/eval/baselines/qwen2.5-3b.json`'s
`notes` for why the initial qwen2.5:3b baseline is 0: a 3B model
reliably fails to produce a schema-valid `record_workflow_graph` call
for this prompt set's catalog size within the builder's repair-loop
budget. That's exactly the kind of regression (or, eventually,
improvement) signal this tier exists to catch.

### CI wiring

`.github/workflows/weekly.yml` runs one additive job (never gates PR CI):
`builder-eval-qwen` starts a digest-pinned `ollama/ollama` container,
pulls `qwen2.5:3b`, and runs the harness against
`tests/eval/baselines/qwen2.5-3b.json` — on a **4-prompt subset**
(`--only ...`, concurrency 1, 600 s per prompt) because the CPU-only
runner is ~5-6x slower than a workstation and the full set no longer
fits the job (on 2026-09-04, pre-#95, 15/20 prompts hit the 180 s cap
and the step took 28 min). Treat that job as a wiring smoke test; the
model's score is measured locally over all 20 prompts with
`make eval-builder`.

Read its `--fail-under-baseline` honestly: the committed floor for this
model is `0.0`, so `score >= floor` holds for any score and the gate
cannot fail on model quality. What fails it is the wiring breaking —
Ollama not starting, the pull failing, the driver or recorder tools
erroring, no report written.

It moved from nightly to weekly on 2026-09-10: it was 15-21 min of a
~23 min nightly and the wiring it proves is slow-moving. A companion
`builder-eval-hosted` job used to run the same harness against a hosted
OpenAI-compatible endpoint, gated on repository variables and a secret;
it was removed on the same date after skipping every run since it was
added, because no hosted endpoint was ever configured. Point
`make eval-builder` at a hosted endpoint with `EVAL_BASE_URL`/
`EVAL_MODEL` to get the same measurement on demand.
