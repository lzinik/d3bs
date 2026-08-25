"""The Phase 5 exit harness as a pytest target (nightly + on demand)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.requires_postgres, pytest.mark.slow]

SCRIPT_DIR = Path(__file__).resolve().parents[2] / "scripts"


async def test_phase5_exit_criterion(pg_dsn: str) -> None:
    """Runs the full harness (its own scratch DB, 1 serve + 2 workers)."""
    del pg_dsn  # the harness provisions its own scratch database
    sys.path.insert(0, str(SCRIPT_DIR))
    try:
        import phase5_exit

        rc = await phase5_exit.main()
    finally:
        sys.path.remove(str(SCRIPT_DIR))
    assert rc == 0, "exit harness reported failures (see captured output)"

