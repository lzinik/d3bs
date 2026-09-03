"""Shared unit-test fixtures and the hypothesis profile (PR 2.7).

NOTE on scope: an earlier pass looked at deduping the ``store``/``_config``/
``_app`` helpers scattered across ``tests/unit/*.py`` into this file. They
turned out NOT to be a pure move — the same names cover unrelated things
(``test_idempotency.py``'s ``store`` fixture builds an ``IdempotencyStore``,
not a ``WorkflowStore``; ``test_workflow_actions.py``'s ``_config`` builds a
bare ``DevflowConfig(providers=...)`` with a different signature than other
files' ``_config`` helpers; ``WorkflowStore(":memory:")`` shows up as
one-off inline construction in some files and as a fixture in others). Per
the brief ("dedupe ... ONLY if it stays a pure move; otherwise leave"),
those files are left untouched — this file adds only the fixtures the new
PR 2.7 test modules need.
"""

from __future__ import annotations

import os

from hypothesis import settings

# ---------------------------------------------------------------------------
#  Hypothesis profile: fixed-seed and deadline-free everywhere. `derandomize`
#  makes a run's examples a pure function of the test (not the wall clock),
#  so CI is reproducible without pinning a literal seed by hand; `deadline`
#  is off because the property tests below exercise a real jinja2 sandbox
#  compile/eval and asyncio store round-trips, whose per-example latency
#  varies with CI host load far more than with the input itself.
#  `HYPOTHESIS_PROFILE` can still override locally (e.g. a `dev` profile
#  with randomized examples) without touching this file.
# ---------------------------------------------------------------------------
settings.register_profile("d3bs-ci", max_examples=100, deadline=None, derandomize=True)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "d3bs-ci"))
