"""d3bs CLI — graph workflows (`d3bs web`, `d3bs workflow run ...`) plus
the frozen legacy one-shot pipeline, now under `d3bs legacy ...`
(`d3bs legacy solve PROJ-123 --repo team/foo/app`; removed in v0.3 — see
docs/legacy-pipeline.md). The pre-Phase-3 top-level names (`d3bs solve`,
`d3bs run`, `d3bs comments`, `d3bs pipelines`, `d3bs agent run`,
`d3bs daemon ...`) still work as hidden aliases this release.

Zero-YAML bootstrap: env vars are the minimum required input. A local
`./config/` directory (or any path via `--overrides`) can overlay any
built-in agent or pipeline.

PR 3.2 split the former ~3,000-line `cli.py` into this package:
`_common.py` (the root `app` + tiny shared helpers), `platform.py`
(the supported surface: `web`/`serve`/`worker`/`workflow *`/`db *`/
`token *`/`agents`/`auth *`/`cache *`/`config-check`/`init`),
`tenant.py` (`tenant *`), and `legacy.py` (`d3bs legacy ...` + its
hidden top-level aliases, moved here by PR 3.1 before the split).

**Registration order matters and is centralized HERE.** None of the
sibling modules register anything onto the root `app` themselves —
they only build their own local sub-Typer instances (`auth_app`,
`db_app`, ...) and plain command functions. This module performs every
top-level `app.command(...)` / `app.add_typer(...)` call, in the EXACT
sequence the original monolithic `cli.py` did (verified against a
before/after `--help` diff — see the PR description): Typer/Click
renders `--help` in registration order, not alphabetically, and
`legacy` is required to be the LAST group `d3bs --help` lists (PR 3.1
acceptance criterion 2) — see the final `app.add_typer(legacy_app,
name="legacy")` call below.
"""

from __future__ import annotations

from ._common import app
from .legacy import (
    _LEGACY_DEPRECATION_MSG,
    _auto_detect_repo,
    _resolve_repo,
    agent_app,
    comments,
    daemon_app,
    legacy_app,
    list_pipelines,
    run_preset,
    solve,
)
from .platform import (
    _parse_inputs,
    _web_token_lines,
    auth_app,
    cache_app,
    config_check,
    db_app,
    init,
    list_agents,
    serve,
    token_app,
    web,
    worker,
    workflow_app,
)
from .tenant import tenant_app

# Re-exported for tests that import CLI internals directly (see
# `tests/unit/test_cli_*.py`, `test_workflow_cli.py`) — `app` is also
# the console-script entry point (`pyproject.toml`'s `d3bs = "d3bs.cli:app"`).
__all__ = [
    "app",
    "_LEGACY_DEPRECATION_MSG",
    "_auto_detect_repo",
    "_resolve_repo",
    "_parse_inputs",
    "_web_token_lines",
]

# ----------------------------------------------------------------------------
#  Top-level registration — order mirrors the original `cli.py` exactly.
# ----------------------------------------------------------------------------

app.command(name="solve", hidden=True)(solve)
app.command(name="comments", hidden=True)(comments)
app.command(name="agents")(list_agents)
app.command(name="pipelines", hidden=True)(list_pipelines)
app.add_typer(auth_app, name="auth")
app.command(name="config-check")(config_check)
app.add_typer(agent_app, name="agent", hidden=True)
app.command(name="run", hidden=True)(run_preset)
app.command()(serve)
app.command()(worker)
app.add_typer(db_app, name="db")
app.add_typer(tenant_app, name="tenant")
app.command()(web)
app.add_typer(token_app, name="token")
app.add_typer(daemon_app, name="daemon", hidden=True)
app.add_typer(cache_app, name="cache")
app.command()(init)
app.add_typer(workflow_app, name="workflow")

# `legacy` MUST be the last `app.add_typer(...)` call in this module:
# Typer/Click lists top-level groups in registration order, and `d3bs
# --help` is required to list `legacy` last (PR 3.1 acceptance criterion 2).
app.add_typer(legacy_app, name="legacy")


if __name__ == "__main__":
    app()
