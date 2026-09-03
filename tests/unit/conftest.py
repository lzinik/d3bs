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
import types

import pytest
from hypothesis import settings

from d3bs.core import http_retry as _http_retry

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


# ---------------------------------------------------------------------------
#  Phase 4.4 / M22 ("zero backoff in test clients"): ``request_with_retry``
#  (core/http_retry.py) is the shared retry helper behind JiraClient,
#  GitHubClient, GitLabClient and the OpenAI-compatible driver. None of
#  those constructors expose a way to override its real defaults (0.5s base
#  delay, up to 3 attempts, exponential + jitter) — so a unit test that
#  exercises a 5xx/network-error retry path (there are several: 429/5xx
#  retries, `member_role` failing closed on a transport error, a worker
#  falling back to a needs-human Jira comment on pipeline failure) actually
#  *sleeps* ~0.5-1.9s per test. That was ~5s of the ~35s unit-suite wall
#  time before this fixture (2026-09-02 review, M22).
#
#  Rather than thread a `base_delay=0` kwarg through every client
#  constructor and every one of the ~20 `request_with_retry(...)` call
#  sites spread across four files this PR does not own, rebind the *name*
#  ``asyncio`` inside ``http_retry``'s own module namespace to a stand-in
#  whose ``sleep()`` returns immediately. That only changes what
#  ``d3bs.core.http_retry.asyncio.sleep(...)`` resolves to for the
#  duration of each test (``monkeypatch`` auto-restores it after); the real
#  ``asyncio`` module — and any other module's own ``asyncio.sleep`` calls,
#  e.g. a test intentionally sleeping to simulate a timeout — is untouched.
#  Retry COUNTING and give-up semantics are unchanged; only the wait
#  between attempts is skipped, which is exactly what "zero backoff" means
#  for a test. Autouse because any test, present or future, that drives a
#  provider client through a retryable response should get this for free.
# ---------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _zero_http_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_delay(_seconds: float) -> None:
        return None

    monkeypatch.setattr(_http_retry, "asyncio", types.SimpleNamespace(sleep=_no_delay))
