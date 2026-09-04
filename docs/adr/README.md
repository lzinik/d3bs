# Architecture Decision Records

An ADR captures one significant, hard-to-reverse decision — the kind
that changes what the docs, the roadmap, or pricing copy are allowed to
say — at the moment it was made, so a later reader knows *why*, not
just *what*. Not every decision gets one: routine implementation
choices belong in code comments or `tasks/lessons.md`; an ADR is for
things like "which delivery mode ships first," "what executor do we
run on," or "what replaces the condition language."

## Template

Each ADR is a single Markdown file, numbered sequentially, named
`docs/adr/NNNN-short-title.md`:

```markdown
# NNNN. Short title

**Status:** proposed | accepted | superseded by NNNN
**Date:** YYYY-MM-DD

## Context
What forces are in play — technical, product, organizational — and
why a decision is needed now.

## Decision
The change we're making, stated as a single clear sentence, followed
by the specifics.

## Consequences
What becomes easier or harder as a result. Include what this commits
us to and what it rules out, not only the upside.

## Links
Related ADRs, the plan/PR that implemented it, relevant code.
```

## Numbering rule

ADRs are numbered in the order they are **proposed**, not the order
they land — a lower number can merge after a higher one if its owning
PR takes longer. Never renumber or delete a published ADR; a reversed
decision gets a new ADR that supersedes the old one (mark the old
one's Status accordingly and link forward).

## Index

| # | Title | Status | Owner |
| --- | --- | --- | --- |
| [0001](0001-delivery-mode.md) | Delivery mode: self-host first, hosted stays private beta | accepted (2026-09-04) | PR 3.6 |
| [0002](0002-condition-language.md) | Condition language: in-house restricted AST replaces Jinja | in flight — file not yet merged | PR 3.3 |
| [0003](0003-driver-convergence.md) | Driver convergence: generic loop as reference runtime | in flight — file not yet merged | PR 3.4 |
| [0004](0004-hosted-executor.md) | Hosted executor: in-house interpreter, DBOS-style switch trigger named | in flight — file not yet merged | PR 3.5 |

"In flight" rows link to their expected filename before the file
exists; the owning PR adds the ADR and flips this row's Status when it
merges. This index is edited by whichever PR adds or changes an ADR's
status — do not let it drift from the files it lists.
