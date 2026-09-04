"""`d3bs workflow` — graph workflow engine (platform Phase 1).

Split out of `platform.py` (PR 3.2) to keep individual `cli/`
modules under the ~1,200-line guideline — this is still
platform-owned, supported surface, not a fourth CLI "concern";
`platform.py` re-exports `workflow_app`/`_parse_inputs` from here.
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from typing import Any

import typer

from ._common import _setup_logging

# ----------------------------------------------------------------------------
#  `d3bs workflow` — graph workflow engine (platform Phase 1)
# ----------------------------------------------------------------------------

workflow_app = typer.Typer(help="Run and manage graph workflows (durable, resumable).")


def _workflow_exit_code(status: str) -> int:
    # Same convention as `solve`: 0 ok, 10 escalated, 1 failed. A parked
    # run is healthy (it is waiting on a timer), so it exits 0 too.
    if status in ("done", "parked"):
        return 0
    if status == "escalated":
        return 10
    return 1


def _parse_inputs(pairs: list[str]) -> dict:
    import json as _json

    out: dict = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise typer.BadParameter(
                f"--input expects key=value, got {pair!r}"
            )
        try:
            out[key] = _json.loads(value)
        except ValueError:
            out[key] = value
    return out


def _build_workflow_runtime(config_path: Path | None, db: Path | None, overrides_dir: Path | None):
    from ..workflow_runtime import build_runtime, resolve_config_lenient

    config = resolve_config_lenient(config_path=config_path)
    return build_runtime(config, db_path=db, overrides_dir=overrides_dir)


def _acquire_web_lock_or_exit(*, holder: str):
    """Take the same non-blocking flock `d3bs web` holds on the workflow
    DB directory (see ``web()`` above), refusing with a clear pointer
    when `d3bs web` already owns it (H10): `d3bs web` runs its own
    in-process wake scheduler, so a second writer driving resumes
    against the same SQLite file races it. Returns the open lock file —
    caller closes it (or lets process exit do so) to release.
    """
    import fcntl

    from ..core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    lock_file = lock_path.open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock_file.close()
        typer.secho(
            f"`d3bs web` holds {lock_path} — refusing to start {holder} "
            "alongside it (two writers would race the workflow DB; `d3bs web` "
            "already runs its own wake scheduler).",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(code=2) from None
    return lock_file


def _web_lock_is_held() -> bool:
    """Non-blocking, non-destructive probe of the SAME flock `d3bs web`
    holds (H10/Decision 22): open a fresh fd on the lock path and try
    to take it — success (then immediately release) means nobody else
    holds it; ``OSError`` means `d3bs web` (or another lock holder) is
    live. Mirrors `_acquire_web_lock_or_exit`'s own open-and-lock
    pattern but never keeps the lock or exits — callers branch on the
    result instead."""
    import fcntl

    from ..core.workflow.store import default_db_path

    lock_path = default_db_path().parent / "web.lock"
    if not lock_path.exists():
        return False
    with lock_path.open("w") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        fcntl.flock(lock_file, fcntl.LOCK_UN)
    return False


async def _cancel_via_api(run_id: str) -> int:
    """`d3bs web` holds the SQLite file — go through its API instead of
    racing it as a second writer (H10/Decision 22), the same way the
    UI's cancel button will. Reads the bearer token the same way `web()`
    writes it (`api.auth.token_path`); never creates one (that is
    `d3bs web`'s job on its own first start)."""
    import httpx

    from ..api.auth import token_path

    token_file = token_path()
    if not token_file.is_file():
        typer.secho(
            f"no API token found at {token_file} (is `d3bs web` running?)",
            fg=typer.colors.RED, err=True,
        )
        return 2
    token = token_file.read_text().strip()
    port = int(os.environ.get("D3BS_WEB_PORT", "8787"))
    url = f"http://127.0.0.1:{port}/api/runs/{run_id}/cancel"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, headers={"Authorization": f"Bearer {token}"})
    except httpx.HTTPError as e:
        typer.secho(f"could not reach `d3bs web` at {url}: {e}", fg=typer.colors.RED, err=True)
        return 2
    if resp.status_code == 404:
        typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
        return 1
    if resp.status_code == 409:
        detail = resp.json().get("detail", "run is terminal; cannot cancel")
        typer.secho(str(detail), fg=typer.colors.RED, err=True)
        return 1
    if resp.status_code not in (200, 202):
        typer.secho(f"cancel failed: {resp.status_code} {resp.text}", fg=typer.colors.RED, err=True)
        return 1
    typer.echo(f"status: {resp.json().get('status')}")
    return 0


@workflow_app.command("list")
def workflow_list() -> None:
    """List built-in workflow documents."""
    from ..core.workflow.schema import load_workflow
    from ..workflows import BUILTIN_WORKFLOWS

    for name in sorted(BUILTIN_WORKFLOWS):
        doc = load_workflow(name)
        typer.echo(f"  {name:20} — {doc.description.strip().splitlines()[0] if doc.description else ''}")
        typer.echo(
            f"  {'':20}   {len(doc.nodes)} nodes, {len(doc.edges)} edges, "
            f"limits: {doc.limits.max_node_executions} execs / "
            f"{doc.limits.max_duration} / {doc.limits.max_llm_calls} LLM calls"
        )


@workflow_app.command("run")
def workflow_run(
    name_or_path: str = typer.Argument(..., help="Builtin workflow name or a YAML file path."),
    inputs: list[str] = typer.Option(
        [], "--input", "-i", help="Trigger input as key=value (repeatable; value parsed as JSON when possible)."
    ),
    db: Path | None = typer.Option(None, "--db", help="Workflow state DB path (default: ~/.local/state/d3bs/workflows.db)."),
    config_path: Path | None = typer.Option(None, "--config", help="Explicit YAML config path."),
    overrides_dir: Path | None = typer.Option(None, "--overrides", help="Directory with agents/*.yaml overlays."),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Start a workflow run and drive it until it finishes or parks."""
    _setup_logging(verbose, log_format)
    from ..core.config import ConfigError

    async def run() -> int:
        from ..core.workflow.schema import WorkflowValidationError, load_workflow, load_workflow_yaml

        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            candidate = Path(name_or_path)
            if candidate.suffix in (".yaml", ".yml") or candidate.exists():
                doc = load_workflow_yaml(candidate)
            else:
                doc = load_workflow(name_or_path)
        except WorkflowValidationError as e:
            typer.secho(f"workflow error: {e}", fg=typer.colors.RED, err=True)
            await runtime.aclose()
            return 2
        try:
            from ..core.workflow.engine import WorkflowEngineError

            try:
                run_id = await runtime.engine.start_run(doc, _parse_inputs(inputs))
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 2
            typer.echo(f"run: {run_id}")
            handle = await runtime.engine.execute(run_id)
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            if handle.status == "parked":
                wake = handle.wake_at.isoformat() if handle.wake_at else "?"
                typer.echo(f"parked until {wake} — `d3bs workflow watch` will resume it")
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("resume")
def workflow_resume(
    run_id: str = typer.Argument(...),
    force: bool = typer.Option(False, "--force", help="Fire pending timers immediately."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Resume a parked or crashed run from its durable state."""
    _setup_logging(verbose, log_format)
    from ..core.config import ConfigError

    async def run() -> int:
        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            from ..core.workflow.engine import WorkflowEngineError

            try:
                handle = await runtime.engine.resume(run_id, force=force)
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("input")
def workflow_input(
    run_id: str = typer.Argument(...),
    decision: str = typer.Option(..., "--decision", help="The chosen option (must match the waiting node's choices)."),
    node: str | None = typer.Option(None, "--node", help="Target node id (required only when more than one node is waiting)."),
    comment: str | None = typer.Option(None, "--comment", help="Optional free-text comment, up to 4000 chars."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Submit a decision to a waiting human/approval node and resume the run.

    `d3bs web` is the single writer while it is up (H10) — same guard
    `workflow resume` relies on `d3bs web`'s own driving of the run for;
    this command touches the SQLite file directly, so it refuses to run
    alongside `d3bs web` rather than race it as a second writer.
    """
    _setup_logging(verbose, log_format)
    if _web_lock_is_held():
        typer.secho(
            "`d3bs web` holds the workflow DB — submit input via its API "
            "instead (POST /api/runs/{run_id}/input)",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)
    from ..core.config import ConfigError

    async def run() -> int:
        from datetime import UTC, datetime

        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            return 2
        try:
            run_row = await runtime.store.get_run(run_id)
            if run_row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            if run_row.status in ("done", "failed", "escalated", "cancelled"):
                typer.secho(
                    f"run is terminal ({run_row.status}); cannot submit input",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            if run_row.status != "parked":
                typer.secho(
                    f"run is not parked ({run_row.status}); no waiting human node",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            waiting = await runtime.store.waiting_inputs(run_id)
            if not waiting:
                typer.secho(
                    f"run {run_id} has no human node waiting for input",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            if node is not None:
                match = next((w for w in waiting if w.node_id == node), None)
                if match is None:
                    typer.secho(
                        f"node {node!r} is not waiting for input", fg=typer.colors.RED, err=True
                    )
                    return 1
            elif len(waiting) > 1:
                ids = sorted({w.node_id for w in waiting})
                typer.secho(
                    f"multiple nodes waiting {ids}; use --node to disambiguate",
                    fg=typer.colors.RED, err=True,
                )
                return 2
            else:
                match = waiting[0]
            choices = list(match.outputs.get("choices") or [])
            if choices and decision not in choices:
                typer.secho(
                    f"decision {decision!r} is not one of {choices}",
                    fg=typer.colors.RED, err=True,
                )
                return 2
            payload: dict[str, Any] = {
                "decision": decision,
                "submitted_by": "cli",
                "submitted_at": datetime.now(UTC).isoformat(),
            }
            if comment is not None:
                payload["comment"] = comment
            updated = await runtime.store.submit_node_input(run_id, match.node_id, payload)
            if updated is None:
                typer.secho(
                    "could not record the decision (run no longer parked, or "
                    "the gate was already decided)",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            from ..core.workflow.engine import WorkflowEngineError

            try:
                handle = await runtime.engine.resume(run_id)
            except WorkflowEngineError as e:
                typer.secho(str(e), fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {handle.status}" + (f" ({handle.reason})" if handle.reason else ""))
            return _workflow_exit_code(handle.status)
        finally:
            await runtime.aclose()

    sys.exit(asyncio.run(run()))


@workflow_app.command("cancel")
def workflow_cancel(
    run_id: str = typer.Argument(...),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Request cancellation of a running or parked run (review §3 item
    1). If `d3bs web` holds `web.lock`, this goes through its API
    instead of touching the SQLite file directly — the API is the
    single writer while it is up."""

    async def run() -> int:
        if _web_lock_is_held():
            return await _cancel_via_api(run_id)
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            row = await store.get_run(run_id)
            if row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            if row.status in ("done", "failed", "escalated", "cancelled"):
                typer.secho(
                    f"run is terminal ({row.status}); cannot cancel",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            new_status = await store.request_cancel(run_id, reason="cancelled:cli")
            if new_status is None:
                typer.secho("run is terminal; cannot cancel", fg=typer.colors.RED, err=True)
                return 1
            typer.echo(f"status: {new_status}")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("status")
def workflow_status(
    run_id: str = typer.Argument(None),
    db: Path | None = typer.Option(None, "--db"),
    limit: int = typer.Option(20, "--limit"),
) -> None:
    """Show recent runs, or one run's node executions."""

    async def run() -> int:
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            if run_id is None:
                runs = await store.list_runs(limit=limit)
                if not runs:
                    typer.echo("no workflow runs recorded")
                    return 0
                for r in runs:
                    wake = f"  wake {r.wake_at.isoformat()}" if r.wake_at else ""
                    waits = ""
                    if r.status == "parked":
                        n = len(await store.waiting_inputs(r.run_id))
                        if n:
                            waits = f"  waiting {n}"
                    typer.echo(
                        f"  {r.run_id}  {r.workflow_name:16} {r.status:10}"
                        f" updated {r.updated_at.isoformat()}{wake}{waits}"
                    )
                return 0
            row = await store.get_run(run_id)
            if row is None:
                typer.secho(f"unknown run {run_id}", fg=typer.colors.RED, err=True)
                return 1
            reason = f" ({row.status_reason})" if row.status_reason else ""
            typer.echo(f"{row.workflow_name} — {row.status}{reason}")
            for e in await store.list_executions(run_id):
                err = f"  err: {e.error}" if e.error else ""
                typer.echo(f"  #{e.seq:3} {e.node_id:20} {e.status:9} attempt {e.attempt}{err}")
            if row.status == "parked":
                for w in await store.waiting_inputs(run_id):
                    choices = ", ".join(w.outputs.get("choices") or [])
                    wake = f"  timeout {w.wake_at.isoformat()}" if w.wake_at else ""
                    prompt = w.outputs.get("prompt")
                    typer.echo(
                        f"  waiting: {w.node_id} — choices: {choices}{wake}"
                    )
                    if prompt:
                        typer.echo(f"    prompt: {prompt}")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("revisions")
def workflow_revisions(
    name: str = typer.Argument(..., help="Stored workflow name."),
    db: Path | None = typer.Option(None, "--db"),
    limit: int = typer.Option(50, "--limit"),
) -> None:
    """List a stored workflow's saved revisions, newest first."""

    async def run() -> int:
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            if await store.get_workflow(name) is None:
                typer.secho(f"unknown workflow {name!r}", fg=typer.colors.RED, err=True)
                return 1
            revisions = await store.list_revisions(name, limit=limit)
            if not revisions:
                typer.echo("no revisions recorded")
                return 0
            for r in revisions:
                by = f"  by {r.created_by}" if r.created_by else ""
                msg = f"  {r.message}" if r.message else ""
                typer.echo(
                    f"  rev {r.rev:4}  {r.created_at.isoformat()}"
                    f"  {r.size_bytes}b{by}{msg}"
                )
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("revision-show")
def workflow_revision_show(
    name: str = typer.Argument(..., help="Stored workflow name."),
    rev: int = typer.Argument(..., help="Revision number."),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Print one stored workflow revision's YAML."""

    async def run() -> int:
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            revision = await store.get_revision(name, rev)
            if revision is None:
                typer.secho(
                    f"unknown revision {rev} for workflow {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            typer.echo(revision.yaml)
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("restore")
def workflow_restore(
    name: str = typer.Argument(..., help="Stored workflow name."),
    rev: int = typer.Argument(..., help="Revision number to restore."),
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """Restore a stored workflow to an earlier revision (re-validated
    first; a revision that no longer validates is refused and nothing
    is written — same contract as the web API's restore endpoint)."""

    async def run() -> int:
        import yaml as _pyyaml

        from ..core.workflow.schema import WorkflowValidationError, load_workflow_doc
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            revision = await store.get_revision(name, rev)
            if revision is None or revision.yaml is None:
                typer.secho(
                    f"unknown revision {rev} for workflow {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            yaml_text = revision.yaml
            try:
                raw = _pyyaml.safe_load(yaml_text)
                doc = load_workflow_doc(raw if isinstance(raw, dict) else {})
            except (WorkflowValidationError, _pyyaml.YAMLError) as e:
                typer.secho(f"rev {rev} no longer validates: {e}", fg=typer.colors.RED, err=True)
                return 1
            if doc.workflow != name:
                typer.secho(
                    f"rev {rev}'s document field workflow: {doc.workflow!r} does"
                    f" not match {name!r}",
                    fg=typer.colors.RED, err=True,
                )
                return 1
            new_rev = await store.put_workflow(
                name, yaml_text, created_by="cli", message=f"restore of rev {rev}"
            )
            typer.echo(f"restored {name} to rev {rev} (new rev {new_rev})")
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("schedules")
def workflow_schedules(
    db: Path | None = typer.Option(None, "--db"),
) -> None:
    """List `schedule` trigger bindings (PR 5.2): name, cron, tz, next
    fire, last fire, last run id. `d3bs workflow watch` (or `d3bs web`)
    is what actually fires them — this only shows the projection."""

    async def run() -> int:
        from ..core.workflow.store import WorkflowStore, default_db_path

        store = WorkflowStore(db if db is not None else default_db_path())
        try:
            schedules = await store.list_schedules()
            if not schedules:
                typer.echo("no schedule trigger bindings")
                return 0
            for s in schedules:
                next_fire = s.next_fire_at.isoformat() if s.next_fire_at else "-"
                last_fire = s.last_fired_at.isoformat() if s.last_fired_at else "-"
                last_run = s.last_run_id or "-"
                typer.echo(
                    f"  {s.workflow_name:20} {s.cron:16} {s.timezone:20}"
                    f" next {next_fire:26} last {last_fire:26} run {last_run}"
                )
            return 0
        finally:
            await store.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("watch")
def workflow_watch(
    interval: str = typer.Option("30s", "--interval", help="Poll interval (e.g. 30s, 2m)."),
    once: bool = typer.Option(False, "--once", help="Run a single tick and exit."),
    db: Path | None = typer.Option(None, "--db"),
    config_path: Path | None = typer.Option(None, "--config"),
    overrides_dir: Path | None = typer.Option(None, "--overrides"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
    log_format: str = typer.Option("text", "--log-format", envvar="D3BS_LOG_FORMAT"),
) -> None:
    """Foreground scheduler: wake due parked runs AND fire due
    `schedule` (cron) trigger bindings until interrupted — see `d3bs
    workflow schedules` for the current binding list."""
    _setup_logging(verbose, log_format)
    from ..core.config import ConfigError

    async def run() -> int:
        from ..core.workflow.scheduler import WakeScheduler
        from ..core.workflow.schema import parse_duration

        try:
            seconds = parse_duration(interval)
        except ValueError as e:
            typer.secho(str(e), fg=typer.colors.RED, err=True)
            return 2
        # H10: refuse to run alongside `d3bs web`, which drives its own
        # wake scheduler in-process — two writers resuming the same
        # SQLite-backed runs race each other (this command previously
        # took no lock at all).
        lock_file = _acquire_web_lock_or_exit(holder="`d3bs workflow watch`")
        try:
            runtime = _build_workflow_runtime(config_path, db, overrides_dir)
        except ConfigError as e:
            typer.secho(f"config error: {e}", fg=typer.colors.RED, err=True)
            lock_file.close()
            return 2
        scheduler = WakeScheduler(
            store=runtime.store, engine=runtime.engine, interval_seconds=seconds
        )
        try:
            if once:
                resumed = await scheduler.tick()
                typer.echo(f"tick: resumed {resumed} run(s)")
                return 0
            typer.echo(
                f"watching for due runs and cron schedules every {interval}"
                " (Ctrl-C to stop)"
            )
            await scheduler.run_forever()
            return 0
        except KeyboardInterrupt:
            return 0
        finally:
            await runtime.aclose()
            lock_file.close()

    sys.exit(asyncio.run(run()))


@workflow_app.command("export")
def workflow_export(
    name_or_path: str = typer.Argument(..., help="Builtin workflow name or a YAML file path."),
    out: Path = typer.Option(..., "--out", "-o", help="Output directory for the pack."),
    format: str = typer.Option(
        "claude,generic", "--format",
        help="comma list of claude,generic,codex,gemini ('both' = claude,generic)",
    ),
    overrides_dir: Path | None = typer.Option(None, "--overrides", help="Directory with agents/*.yaml overlays."),
    force: bool = typer.Option(False, "--force", "-f", help="Write into a non-empty directory."),
) -> None:
    """Export a workflow as a harness-portable pack (runbook + agent cards +
    d3bs-runtime MCP config). Pure render — needs no credentials."""
    from ..core.workflow.schema import WorkflowValidationError, load_workflow, load_workflow_yaml
    from ..export import DEFAULT_FORMATS, SUPPORTED_FORMATS

    if format == "both":  # legacy alias for the default pair
        formats = set(DEFAULT_FORMATS)
    else:
        formats = {f.strip() for f in format.split(",") if f.strip()}
        unknown = sorted(formats - SUPPORTED_FORMATS)
        if unknown or not formats:
            typer.secho(
                f"--format members must be from {sorted(SUPPORTED_FORMATS)}; "
                f"got {sorted(formats) or '[]'}",
                fg=typer.colors.RED, err=True,
            )
            raise typer.Exit(code=2)

    try:
        candidate = Path(name_or_path)
        if candidate.suffix in (".yaml", ".yml") or candidate.exists():
            doc = load_workflow_yaml(candidate)
        else:
            doc = load_workflow(name_or_path)
    except WorkflowValidationError as e:
        typer.secho(f"workflow error: {e}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2) from e

    if out.exists() and any(out.iterdir()) and not force:
        typer.secho(
            f"output directory {out} is not empty (use --force to overwrite)",
            fg=typer.colors.RED, err=True,
        )
        raise typer.Exit(code=2)

    from ..export import export_pack

    written = export_pack(doc, out, formats=formats, overrides_dir=overrides_dir)
    typer.echo(f"exported {doc.workflow} → {out}")
    for path in written:
        typer.echo(f"  {path.relative_to(out)}")
