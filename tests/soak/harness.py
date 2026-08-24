"""End-to-end soak runner.

``run_soak_fixture(fixture_dir, *, canned, monkeypatch, ...)`` extracts a
fixture's tarball, instantiates mock providers, and invokes the real
``solve_ticket`` orchestrator with its LLM-driven stages replaced by a
``FakeStageRunner``. The captured pipeline result is normalised into a
``SoakResult`` for assertion + baseline emission.

``assert_matches_expected(result, expected)`` performs structured
comparison (regex on branch name, subset on file paths, prefix on
commit subject, ceilings on tokens / wall-clock).

Tarball layout
--------------
The fixture's ``repo.tar.gz`` is a tarred-up working tree whose
top-level entries land directly in the extracted dir. It MUST include
its own ``.git/`` directory — extraction does not initialise a fresh
git repo. This keeps fixtures byte-identical run-to-run (an in-test
``git init`` would generate timestamps and per-platform default
configs).
"""

from __future__ import annotations

import json
import logging
import re
import tarfile
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import pytest

from d3bs import orchestrator as orch_mod
from d3bs.core.config import (
    AuthConfig,
    DevflowConfig,
    ProviderConfig,
    SandboxConfig,
)
from d3bs.core.providers import RepoRef
from tests.soak.conftest import (
    CannedStage,
    LocalSandbox,
    fake_stage_runner_factory,
    mock_gitlab_client,
    mock_jira_client,
)

_log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
#  Result shape
# ---------------------------------------------------------------------------


@dataclass
class SoakResult:
    """Normalised outcome of one soak run.

    Field semantics match the cost model in
    ``docs/soak-methodology.md`` so a baseline file can feed straight
    into the dollarisation jq snippet.
    """

    fixture: str
    status: str  # "merged-ready" | "escalated" | "failed"
    branch_name: str | None
    commit_message: str | None
    files_modified: list[str]
    stages_run: list[str]
    stages_skipped: list[str]
    total_token_input: int
    total_token_output: int
    total_duration_ms: int
    mr_url: str | None = None
    error: str | None = None
    # Raw event log for debugging — not committed, but available for
    # interactive inspection. NOT serialised into the baseline (too
    # noisy and timestamped).
    events: list[dict[str, Any]] = field(default_factory=list)


# ---------------------------------------------------------------------------
#  Fixture loading
# ---------------------------------------------------------------------------


def _extract_tarball(tarball: Path, dest: Path) -> None:
    """Extract a fixture tarball into ``dest``.

    ``filter='data'`` (Python 3.12+) rejects absolute paths, links
    pointing outside the destination, and SUID/SGID bits — defensive
    even though we only ever read tarballs we packed ourselves.
    """
    dest.mkdir(parents=True, exist_ok=True)
    with tarfile.open(tarball, "r:gz") as tf:
        tf.extractall(dest, filter="data")


def _load_ticket_payload(fixture_dir: Path) -> dict[str, Any]:
    return json.loads((fixture_dir / "ticket.json").read_text())


def _load_expected(fixture_dir: Path) -> dict[str, Any]:
    return json.loads((fixture_dir / "expected.json").read_text())


# ---------------------------------------------------------------------------
#  Event capture
# ---------------------------------------------------------------------------


class _EventCapture(logging.Handler):
    """A log handler that collects every record carrying an ``event=`` extra.

    The orchestrator + pipeline emit structured events via
    ``log_event(_log, INFO, "stage.complete", ...)``. We mirror that
    machinery here to capture them for assertion + baseline emission
    without depending on any external aggregator.
    """

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.events: list[dict[str, Any]] = []

    def emit(self, record: logging.LogRecord) -> None:
        ev = getattr(record, "event", None)
        if ev is None:
            return
        # Surface every extra except stdlib record fields. Mirrors the
        # JSONFormatter approach in ``d3bs.core.log`` so what soak sees
        # matches what production logs see.
        from d3bs.core.log import _STDLIB_ATTRS

        out: dict[str, Any] = {"event": ev}
        for key, val in record.__dict__.items():
            if key in _STDLIB_ATTRS or key == "event" or key.startswith("_"):
                continue
            out[key] = val
        self.events.append(out)


# ---------------------------------------------------------------------------
#  Default Tier-1 canned responses
# ---------------------------------------------------------------------------


def _apply_typo_fix(sandbox: Any) -> None:
    """Mutate the workspace exactly the way a real implementer would.

    Replaces 'Instalation' with 'Installation' in README.md. Idempotent
    — re-running a passing test mustn't regress the diff capture.
    """
    workspace = Path(sandbox.workspace_path())
    readme = workspace / "README.md"
    text = readme.read_text(encoding="utf-8")
    fixed = text.replace("Instalation", "Installation")
    if fixed == text:
        # The pre-canned fixture must contain the typo — surface a
        # sharp error if it doesn't, rather than silently producing a
        # zero-byte diff.
        raise AssertionError(
            "tier1 fixture: expected 'Instalation' in README.md; "
            "got text that does not contain it. Rebuild the tarball."
        )
    readme.write_text(fixed, encoding="utf-8")


def default_tier1_canned() -> dict[str, CannedStage]:
    """Canned stage responses simulating a successful Tier-1 typo run.

    These are conservative token figures — the soak harness uses them
    as a lower bound for the baseline so a real LLM run can only inflate
    the number, never under-report it.
    """
    return {
        "ticket_reader": CannedStage(
            outputs={
                "summary": "Fix a typo ('Instalation' -> 'Installation') in README.md.",
                "acceptance_criteria": [
                    "README.md no longer contains 'Instalation'.",
                    "README.md contains 'Installation' under the install section.",
                ],
                "entities": ["README.md"],
                "requires_human": False,
                "requires_human_reason": "",
            },
            token_input=400,
            token_output=80,
        ),
        "context_gatherer": CannedStage(
            outputs={
                "task_type": "docs",
                "relevant_files": ["README.md"],
                "architectural_pattern": "documentation-only change",
                "enriched_description": (
                    "The README's install section contains 'Instalation' "
                    "(missing one 'l'). The fix is a single-line text edit."
                ),
                "repo_map_excerpt": "README.md, pyproject.toml, src/foo/, tests/",
                "proposed_approach": "Replace 'Instalation' with 'Installation' in README.md.",
                # ScopeItem-shaped, matching the real record_context
                # schema (the engine-side parity test renders mr_author's
                # template against these — plain strings would crash it).
                "in_scope": [
                    {
                        "task": "Replace 'Instalation' with 'Installation' in README.md",
                        "reason": "",
                        "suggested_owner": "",
                    }
                ],
                "out_of_scope": [],
                "requires_human": False,
                "requires_human_reason": "",
            },
            token_input=900,
            token_output=180,
        ),
        "implementer": CannedStage(
            outputs={
                # The implementer agent's contract is "edits land on
                # disk via Edit/Write tools". diff_capture below picks
                # them up. We still emit a passed=True signal so any
                # downstream stage that consults it is happy.
                "passed": True,
            },
            apply=_apply_typo_fix,
            token_input=1200,
            token_output=200,
        ),
        # diff_capture is non-LLM — handled by builtin:diff_capture
        # runner via the dispatcher; not included here.
        # validator stage is skipped via skip_if when skip_tests=True
        # on the event envelope.
        "mr_author": CannedStage(
            outputs={
                "title": "docs: fix typo in README installation heading",
                "body": (
                    "## Summary\n"
                    "Replaces 'Instalation' with 'Installation' in the README "
                    "install section.\n\n"
                    "## Ticket\nCloses TIER1-1\n"
                ),
                "branch_name": "d3bs/tier1-1-fix-typo-readme",
                "commit_message": "docs: fix typo in README installation heading",
                "labels": ["d3bs", "docs"],
                "draft": False,
                "follow_up_comment": "",
            },
            token_input=600,
            token_output=140,
        ),
    }


# ---------------------------------------------------------------------------
#  Runner
# ---------------------------------------------------------------------------


def _build_test_config(tmp_cache_root: Path) -> DevflowConfig:
    """A minimal DevflowConfig that satisfies the orchestrator's checks
    without ever touching the network.

    ``cache_root`` is forced into ``tmp_cache_root`` so the warm-clone
    + profile + context cache layers can't pollute the user's home
    directory or pick up someone else's stale cache.
    """
    return DevflowConfig(
        default_model="claude-sonnet-4-5",
        log_level="INFO",
        sandbox=SandboxConfig(cache_root=str(tmp_cache_root)),
        providers={
            "jira": ProviderConfig(
                url="https://jira.example.com",
                auth=AuthConfig(type="bearer", token="soak-jira-token"),
            ),
            "gitlab": ProviderConfig(
                url="https://gitlab.example.com",
                auth=AuthConfig(type="token", token="soak-gitlab-token"),
            ),
        },
    )


async def run_soak_fixture(
    fixture_dir: Path,
    *,
    canned: dict[str, CannedStage] | None = None,
    monkeypatch: pytest.MonkeyPatch,
    skip_tests: bool = True,
) -> SoakResult:
    """Drive ``solve_ticket`` against a tarred-up fixture.

    Parameters
    ----------
    fixture_dir:
        Directory containing ``repo.tar.gz``, ``ticket.json``,
        ``expected.json``.
    canned:
        Per-stage canned responses. Defaults to
        ``default_tier1_canned()`` for the typo fixture.
    monkeypatch:
        Caller-supplied. The harness uses it to swap
        ``DockerSandbox`` for ``LocalSandbox`` and
        ``DefaultStageRunner`` for ``FakeStageRunner``. Reverted at
        test teardown.
    skip_tests:
        Default True — Tier-1 fixtures don't ship a runnable test
        suite (we don't install ``foo``, just edit a doc), so we
        bypass the validator stage. Tier 2+ flips this.
    """
    fixture_name = fixture_dir.name
    canned = canned or default_tier1_canned()
    ticket_payload = _load_ticket_payload(fixture_dir)
    ticket_id = ticket_payload["id"]

    # Hook log capture BEFORE solve_ticket runs so we collect
    # ``solve.start`` and friends.
    capture = _EventCapture()
    root_log = logging.getLogger("d3bs")
    root_log.addHandler(capture)
    root_log.setLevel(logging.DEBUG)
    # Mirror to the orchestrator + pipeline + stage_runner module
    # loggers explicitly — they're declared with ``__name__`` so they
    # propagate to the d3bs root, but on a fresh import the level may
    # default to WARNING. Force INFO+ on each so structured events
    # appear unconditionally.
    for mod_logger in (
        "d3bs.orchestrator",
        "d3bs.core.pipeline",
        "d3bs.core.stage_runner",
    ):
        logging.getLogger(mod_logger).setLevel(logging.DEBUG)

    try:
        with tempfile.TemporaryDirectory(prefix="d3bs-soak-") as tmpdir:
            tmp = Path(tmpdir)
            repo_path = tmp / "repo"
            workspace = tmp / "workspace"
            cache_root = tmp / "cache"

            _extract_tarball(fixture_dir / "repo.tar.gz", repo_path)

            jira = mock_jira_client(ticket_payload)
            gitlab = mock_gitlab_client(repo_path)

            sandbox = LocalSandbox(workspace)
            monkeypatch.setattr(
                orch_mod, "DockerSandbox", lambda **_kwargs: sandbox
            )
            monkeypatch.setattr(
                orch_mod,
                "DefaultStageRunner",
                fake_stage_runner_factory(canned),
            )

            # The orchestrator reads ``repo.host`` and matches it to the
            # provider URL host; both are gitlab.example.com here.
            repo = RepoRef(
                host="gitlab.example.com",
                namespace="team/foo",
                name="app",
            )
            config = _build_test_config(cache_root)

            t0 = time.monotonic()
            solve_result = await orch_mod.solve_ticket(
                ticket_id,
                repo=repo,
                config=config,
                jira=jira,  # type: ignore[arg-type]
                gitlab=gitlab,  # type: ignore[arg-type]
                skip_tests=skip_tests,
                # Tier 1: keep the harness honest — no warm clone, no
                # context cache. Cache layers have their own unit
                # coverage; soak measures the cold path.
                use_cache=False,
            )
            duration_ms = int((time.monotonic() - t0) * 1000)

            stages = (
                solve_result.pipeline_result.stages
                if solve_result.pipeline_result is not None
                else {}
            )
            stages_run = [
                sid for sid, sr in stages.items() if sr.status == "ok"
            ]
            stages_skipped = [
                sid for sid, sr in stages.items() if sr.status == "skipped"
            ]

            # Token totals across every stage that surfaced a
            # ``token_usage`` dict. Non-LLM runners (validator,
            # diff_capture) emit ``token_usage=None`` so they
            # contribute zero, which is correct.
            total_in = sum(
                (sr.token_usage or {}).get("input_tokens", 0) or 0
                for sr in stages.values()
            )
            total_out = sum(
                (sr.token_usage or {}).get("output_tokens", 0) or 0
                for sr in stages.values()
            )

            # Files modified — derive from diff_capture's stat output
            # if available; fall back to a `git diff --name-only` over
            # the working tree.
            files_modified = _files_modified_from_workspace(workspace)

            mr_stage = stages.get("mr_author")
            branch_name = (
                (mr_stage.outputs.get("branch_name") if mr_stage else None)
                if mr_stage and mr_stage.status == "ok"
                else None
            )
            commit_message = (
                (mr_stage.outputs.get("commit_message") if mr_stage else None)
                if mr_stage and mr_stage.status == "ok"
                else None
            )

            return SoakResult(
                fixture=fixture_name,
                status=solve_result.status,
                branch_name=branch_name,
                commit_message=commit_message,
                files_modified=files_modified,
                stages_run=stages_run,
                stages_skipped=stages_skipped,
                total_token_input=total_in,
                total_token_output=total_out,
                total_duration_ms=duration_ms,
                mr_url=solve_result.mr.url if solve_result.mr else None,
                error=solve_result.error,
                events=list(capture.events),
            )
    finally:
        root_log.removeHandler(capture)


def _files_modified_from_workspace(workspace: Path) -> list[str]:
    """Return paths changed in the most recent commit on the current branch.

    The orchestrator commits via ``git add -A && git commit -m ...``
    inside the sandbox, so the post-run state has exactly one new
    commit on top of ``main``. ``git show --name-only`` lists the files
    in that commit, which is what we want for the soak comparison.

    Falls back to ``git status --porcelain`` if the commit hasn't been
    created (e.g. the run failed before ``_finalize_mr``).
    """
    import subprocess

    if not (workspace / ".git").exists():
        return []
    try:
        # Prefer the committed diff if a new commit exists.
        rev = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=workspace,
            capture_output=True,
            text=True,
        )
        if rev.returncode != 0:
            return []
        # If HEAD has no parent (e.g. only the initial fixture commit),
        # there's nothing to diff against.
        parent = subprocess.run(
            ["git", "rev-parse", "HEAD~1"],
            cwd=workspace,
            capture_output=True,
            text=True,
        )
        if parent.returncode == 0:
            res = subprocess.run(
                ["git", "diff", "--name-only", "HEAD~1", "HEAD"],
                cwd=workspace,
                capture_output=True,
                text=True,
            )
            if res.returncode == 0:
                return [
                    line.strip() for line in res.stdout.splitlines() if line.strip()
                ]
        # No new commit — fall back to porcelain status.
        res = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=workspace,
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            return []
        files = []
        for line in res.stdout.splitlines():
            # Format: "XY path" — strip the two-char status prefix.
            if len(line) > 3:
                files.append(line[3:].strip())
        return files
    except (FileNotFoundError, subprocess.SubprocessError):
        return []


# ---------------------------------------------------------------------------
#  Assertion helpers
# ---------------------------------------------------------------------------


def assert_matches_expected(
    result: SoakResult, expected: dict[str, Any]
) -> None:
    """Structural comparison against the fixture's ``expected.json``.

    Each rule is expressed as a separate ``assert`` so a failure tells
    the developer exactly which constraint regressed. We compare:

    * ``branch_name`` matches the regex in ``branch_name_pattern``
    * every entry in ``files_modified`` is in ``allowed_files``
    * ``commit_message`` starts with one of the declared prefixes
    * ``files_modified`` count is at most ``max_files_modified``
    * ``total_token_input + total_token_output`` is at most ``max_total_tokens``
    * ``total_duration_ms`` is at most ``max_duration_ms`` (when set)
    * every stage in ``expected_stages`` ran ok
    * every stage in ``expected_skipped_stages`` is in ``stages_skipped``
    """
    assert (
        result.status == "merged-ready"
    ), f"expected merged-ready, got {result.status} (error={result.error!r})"

    pattern = expected.get("branch_name_pattern")
    if pattern is not None:
        assert result.branch_name is not None, "branch_name was None"
        assert re.match(pattern, result.branch_name), (
            f"branch_name {result.branch_name!r} does not match "
            f"pattern {pattern!r}"
        )

    allowed = set(expected.get("allowed_files", []))
    if allowed:
        unexpected = [f for f in result.files_modified if f not in allowed]
        assert not unexpected, (
            f"files modified outside allowlist: {unexpected!r} "
            f"(allowed: {sorted(allowed)})"
        )

    prefixes = expected.get("commit_message_prefix", [])
    if prefixes:
        msg = result.commit_message or ""
        assert any(msg.startswith(p) for p in prefixes), (
            f"commit_message {msg!r} does not start with any of "
            f"{prefixes!r}"
        )

    max_files = expected.get("max_files_modified")
    if max_files is not None:
        assert len(result.files_modified) <= max_files, (
            f"too many files modified: {len(result.files_modified)} > "
            f"{max_files} ({result.files_modified!r})"
        )

    max_tokens = expected.get("max_total_tokens")
    if max_tokens is not None:
        total = result.total_token_input + result.total_token_output
        assert total <= max_tokens, (
            f"token budget blown: {total} > {max_tokens} "
            f"(input={result.total_token_input}, "
            f"output={result.total_token_output})"
        )

    max_duration = expected.get("max_duration_ms")
    if max_duration is not None:
        assert result.total_duration_ms <= max_duration, (
            f"wall clock blown: {result.total_duration_ms}ms > "
            f"{max_duration}ms"
        )

    for stage_id in expected.get("expected_stages", []):
        assert stage_id in result.stages_run, (
            f"expected stage {stage_id!r} to run; ran {result.stages_run!r}"
        )

    for stage_id in expected.get("expected_skipped_stages", []):
        assert stage_id in result.stages_skipped, (
            f"expected stage {stage_id!r} to be skipped; "
            f"skipped {result.stages_skipped!r}"
        )


# ---------------------------------------------------------------------------
#  Baseline I/O
# ---------------------------------------------------------------------------


def write_baseline(
    result: SoakResult, baselines_dir: Path, *, overwrite: bool = False
) -> Path:
    """Persist ``result`` to ``baselines_dir/<fixture>.json``.

    By default this is a *bootstrap* operation: it writes only when no
    baseline exists, leaving committed baselines untouched. Callers
    that explicitly want to refresh the baseline (the human running
    ``pytest --soak-refresh-baseline`` or similar) pass
    ``overwrite=True``.

    ``events`` is dropped from the serialised payload — it's noisy,
    timestamped, and only useful interactively. The committed baseline
    carries everything needed to assert "did this run get worse than
    the last run".

    ``total_duration_ms`` is also stripped: wall-clock fluctuates
    run-to-run and would otherwise force a baseline refresh on every
    machine. The drift test ignores it; the baseline file matches.
    """
    baselines_dir.mkdir(parents=True, exist_ok=True)
    out = baselines_dir / f"{result.fixture}.json"
    if out.exists() and not overwrite:
        return out
    payload = asdict(result)
    payload.pop("events", None)
    payload.pop("total_duration_ms", None)
    out.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    return out


__all__ = [
    "SoakResult",
    "assert_matches_expected",
    "default_tier1_canned",
    "run_soak_fixture",
    "write_baseline",
]
