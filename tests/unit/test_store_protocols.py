"""PR 3.5: structural conformance of the ``TenantDirectory`` and
``ClaimableStore`` Protocols (``core/workflow/store_protocol.py``) — the
seam that replaced ``api/*.py`` reaching for ``app.state.base_store.
_pool()`` directly (see ``test_workflow_import_clean.
py::test_api_no_asyncpg_or_pool_tokens``).

``@runtime_checkable`` ``isinstance`` only verifies METHOD NAMES exist
(not signatures/return types) — real signature checking is `mypy`'s job
(the four bare gate commands in the preamble run it over ``src/``), but
this still catches the class of bug that matters here: a Protocol method
renamed on one side and not the other, or ``_serve_fakes.FakeStore``
silently drifting out of sync with the real hosted store as either one
changes. Deliberately imports NOTHING from ``d3bs.hosted`` — this file
must collect on the no-postgres unit CI leg (see
``tests/unit/test_serve_security_matrix.py``'s module docstring for the
same constraint); ``PostgresWorkflowStore``'s own conformance is checked
against a real ``asyncpg`` pool in
``tests/integration/test_pg_store.py`` instead.

``FakeStore`` deliberately implements only the ``WorkflowStore`` subset
the API routes actually call (see its own docstring in ``_serve_fakes.
py``), not the FULL Protocol (it is missing e.g. ``journal_begin``,
``claim_due_schedules`` — engine/scheduler-only methods no route calls
directly) — so this file does NOT assert ``isinstance(store,
WorkflowStore)``.
"""

from __future__ import annotations

from d3bs.core.workflow.store_protocol import ClaimableStore, TenantDirectory

from ._serve_fakes import FakeStore, _Backing


def test_fake_store_implements_tenant_directory() -> None:
    store = FakeStore(_Backing())
    assert isinstance(store, TenantDirectory)


def test_fake_store_implements_claimable_store() -> None:
    store = FakeStore(_Backing())
    assert isinstance(store, ClaimableStore)


def test_scoped_fake_store_still_conforms() -> None:
    """``app.state.base_store.scoped(tenant_id)`` (every route's actual
    store view) must satisfy the same Protocols as the root store —
    ``scoped()`` returns the same class, but assert it explicitly since
    it's the object every route handler actually holds."""
    store = FakeStore(_Backing()).scoped("acme")
    assert isinstance(store, TenantDirectory)
    assert isinstance(store, ClaimableStore)
