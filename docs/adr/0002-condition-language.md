# 0002. Condition language: in-house restricted AST replaces Jinja

**Status:** accepted
**Date:** 2026-09-04

## Context

Edge `if:` conditions (and, by extension, any other builder-visible
boolean expression) were evaluated by `core/workflow/conditions.py`
against a hardened Jinja sandbox (`ImmutableSandboxedEnvironment` +
binop-size guards + a wall-clock timeout backstop in the engine). That
design was a defensible way to get a *working* condition language
quickly, but it carries costs disproportionate to what a condition
actually needs to express:

- **Attack surface.** A condition evaluates over `$trigger` — a
  webhook's delivery payload, i.e. attacker-influenced data — inside the
  drive loop. Every hardening pass on this module (M1: immutable
  wrapping, binop interception, `range()` capping, global stripping) has
  been *removing capability Jinja has by default* that a boolean
  expression never needed in the first place: arithmetic, `range()`,
  `namespace()`, method calls. The sandbox is a wall built around a room
  that only needed a door.
- **Cost of evaluation.** Because a hardened-but-still-general template
  language can still, in principle, be slow or attempt something the
  guards haven't anticipated, every evaluation runs in a worker thread
  under a 2s `asyncio.wait_for` backstop (`engine._eval_condition`). A
  grammar that structurally cannot do unbounded work needs no such
  backstop.
- **A three-way sigil dialect.** `$trigger`/`$nodes`/`$run` (conditions
  and params, via `refs.py`), `$payload` (webhook `trigger.map` only,
  via `trigger_map.py`), and `${secret:KEY}`/`${VAR}` (action `with:`
  only, bind-time) are three separate reference languages a workflow
  author has to keep straight, each with its own placement rules.
- **A no-dependency codebase preference** (decision #3's ADR 0003
  companion piece: the executor stays in-house). `jinja2` is already a
  dependency (agent prompt templates still use it) so removing it
  outright isn't free, but conditions don't need it.

## Options considered

1. **Keep full Jinja**, continue hardening the sandbox as gaps are
   found. Rejected: an unbounded arms race against a general-purpose
   template language's surface area, for a feature that is, in every
   shipped workflow, a handful of `==`/`in`/`default()` comparisons.
2. **Adopt CEL** (Common Expression Language, or a Python CEL
   implementation). Rejected: no mature, dependency-light, actively
   maintained Python CEL implementation was found that meets the
   `uv.lock`-frozen, no-new-dependency constraint (decision #3); CEL's
   own surface (macros, `has()`, protobuf-oriented typing) is also
   larger than this need, importing a different but still nontrivial
   sandboxing question.
3. **An in-house restricted AST** — a small, purpose-built grammar with
   no arithmetic, no method calls, no assignment, and a fixed filter
   set. **Chosen.**

## Decision

Replace Jinja as the *primary* condition evaluator with a small
in-house restricted grammar (`core/workflow/expr.py`): a tokenizer +
recursive-descent parser + a pure, total evaluator, with zero
dependencies. Grammar (see the module docstring for the authoritative
copy):

```ebnf
expr        = or_expr
or_expr     = and_expr ( "or" and_expr )*
and_expr    = not_expr ( "and" not_expr )*
not_expr    = "not" not_expr | comparison
comparison  = value [ comp_op value ]
comp_op     = "==" | "!=" | "<=" | ">=" | "<" | ">" | "in" | "not" "in"
value       = postfix ( "|" filter )*
postfix     = literal | ref | list | "(" expr ")"
literal     = STRING | NUMBER | "true" | "false" | "null"
            | "True" | "False" | "None"
list        = "[" [ expr ( "," expr )* [","] ] "]"
ref         = "$" root ( "." NAME | "[" ( NUMBER | STRING ) "]" )*
root        = "trigger" | "nodes" | "run"
filter      = NAME [ "(" [ literal ( "," literal )* ] ")" ]
```

Fixed filter set: `default(x)`, `lower`, `upper`, `trim`, `length`,
`int`, `string`, `startswith(s)`, `endswith(s)`, `contains(s)`,
`matches(regex)` — the last with a length cap and a "no quantified
group" guard against catastrophic backtracking (a blunt but simple and
provably-safe rule, not an attempt at precise ReDoS detection).

Semantics deliberately diverge from Jinja in three places, each in
favor of totality (never raising) over strictness:

- **A missing ref resolves to `null`**, not an error. The `$` sigil is
  MANDATORY (see "sigil collapse" below) — a bare, un-sugared condition
  never matches this grammar and always falls back to Jinja, so every
  existing bare-form condition keeps its exact pre-PR-3.3 runtime
  behavior (including raising on a typo) until rewritten. For the `$`
  form, a typo'd `$nodes.<id>` is instead caught **statically at
  document-load time** (`schema.py` walks the parsed AST's `$nodes.*`
  refs against the doc's real node-id set) — an improvement on the old
  runtime-only check, at the cost of no longer catching a typo'd
  `$trigger.<key>` path (inherently dynamic — the trigger schema is not
  statically enumerable the way the node-id set is).
- **Comparisons between incompatible types are `false`**, not a raised
  `TypeError`, for the ordering operators (`< <= > >=`); `==`/`!=`
  already have this property in plain Python. `in`/`not in` treat a
  `None` container as empty.
- **Filters fail soft**: `length` on a non-sized value returns `0`;
  `lower`/`upper`/`trim` on a non-string value are a no-op;
  `startswith`/`endswith`/`contains`/`matches` on a non-string value
  return `false`. Jinja's OWN builtin filters of the same name (`lower`,
  `upper`, `trim`, `length`, `int`, `string`, `default`) do NOT all have
  this property — see `test_props_conditions.py`'s "Deliberate
  divergences" section for the exact cases (e.g. `default()` only
  replaces Jinja's `Undefined`, never a real stored `None`; `none |
  string` renders the text `"None"` in Jinja, `""` here).

Evaluation is pure and bounded by construction (AST depth ≤ 32,
expression length ≤ 1024 chars) — it needs no wall-clock timeout, unlike
the Jinja fallback below.

**Sigil collapse** (folded into this PR, same decision item): the three
reference dialects become one.

- `trigger.map`'s `$payload.<path>` becomes `$trigger.payload.<path>` —
  the SAME `$trigger.*` a condition or action param already uses. The
  raw webhook delivery payload is attached under the run's
  `trigger.payload` key unconditionally (`trigger_map.resolve_map`), so
  `$trigger.payload.*` resolves from anywhere `$trigger.*` does, not
  just from values explicitly listed in `map:`.
- `${secret:KEY}`/`${VAR}` gain a declarative front end: a document-level
  `secrets:` block (`NAME -> {secret: KEY} | {env: VAR}`), referenced as
  `$secrets.NAME` inside a node's `with:` — resolved through the exact
  same bind-time path (`engine._resolve_bind_refs`), never stored,
  subject to the identical placement restriction (`with:` only).

## Migration and removal

Both changes are **additive and backward compatible for one release**:

- Jinja stays available as a fallback in `conditions.py` — restricted
  parse first, Jinja second — so every condition that worked before
  this PR still works. `schema.py`'s load-time validation
  (`check_condition_at_load`) emits a structured deprecation warning the
  first time a document is loaded with a Jinja-only condition, with a
  mechanical rewrite suggestion when one exists.
- `$payload.<path>` and `${secret:KEY}`/`${VAR}` (used without a
  `secrets:` block) each get their own load-time deprecation warning,
  independent of the condition-grammar one.
- `D3BS_CONDITIONS_STRICT=1` (env var, off by default this release)
  turns every one of these fallbacks into a load/evaluate-time
  `ConditionError` instead of a warning — an operator opt-in preview of
  v0.3's default behavior.
- **v0.3**: delete the Jinja fallback path from `conditions.py`
  (`_evaluate_condition_jinja` and the `_HardenedEnvironment` it
  depends on), delete `$payload.<path>` support from `trigger_map.py`,
  and delete `${secret:KEY}`/`${VAR}` support from `engine.py`'s
  `_resolve_bind_refs*` (or at minimum make `D3BS_CONDITIONS_STRICT=1`
  behavior the unconditional default — the exact removal shape is a
  v0.3-time call, not fixed here). `jinja2` itself stays a dependency
  regardless (agent prompt templates still use it).

## Consequences

**Positive:**

- No new dependency; strictly less code executes on the
  attacker-influenced-data path (no sandbox to keep patching).
- Conditions are provably bounded — no wall-clock timeout needed, no
  binop-size guards to maintain.
- One reference dialect (`$trigger`/`$nodes`/`$run`/`$secrets`) instead
  of three, each previously carrying its own placement rule a document
  author had to remember.
- `export/conditions_text.py` can now render exact, per-operator/
  per-filter prose from the AST for any restricted condition, not just
  the handful of canned regex shapes it recognized before.

**Negative / accepted tradeoffs:**

- A second grammar to maintain (tokenizer, parser, evaluator) —
  `expr.py` is deliberately small (a few hundred lines, zero
  dependencies) to keep this cost bounded.
- For ONE release, `conditions.py` still carries the full Jinja
  machinery as a fallback — the security benefit above is not fully
  realized until v0.3 removes it (though `D3BS_CONDITIONS_STRICT=1`
  gets an operator there immediately).
- The null-safety semantics (missing ref -> `null`) are a genuine
  behavior change for `$`-form conditions specifically — a typo that
  used to fail loudly at evaluation time can now silently evaluate
  `false` forever UNLESS it is a `$nodes.<id>` typo (caught at load
  time) or the document happens to get reviewed. Mitigated, not
  eliminated, by the load-time node-id check.
- `matches()`'s "no quantified group" guard is blunt: it rejects some
  safe patterns (e.g. `(ab)+` as a literal repeated pair) along with
  every unsafe one. Simplicity over precision, by design.

## Links

- The 2026-09-02 internal security review (not published), §2 decision #4 — the decision this ADR
  and its implementation (Phase 3 PR 3.3) record.
- Decision #3 / the companion ADR `0003-driver-convergence.md` (Phase 3
  PR 3.4): keeps the in-house interpreter and hosted primitives — the
  same "small, in-house, no dependency" preference this ADR applies to
  the condition language.
- `ARCHITECTURE.md` §3 (the workflow document) and §7 (security
  boundary) for how conditions fit the wider trust model.
- Code: `core/workflow/expr.py` (grammar/evaluator), `core/workflow/
  conditions.py` (restricted-first + Jinja fallback), `core/workflow/
  trigger_map.py` and `core/workflow/schema.py` (sigil collapse:
  `$trigger.payload`, the `secrets:` block), `export/conditions_text.py`
  (prose rendering).
