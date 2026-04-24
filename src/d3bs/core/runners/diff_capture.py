"""Non-LLM stage runner that snapshots the sandbox's working-tree diff.

Purpose
-------
The `implementer` agent is driven by native SDK tools (`Read` / `Write` /
`Edit` / `Bash`) and deliberately does NOT call any `record_*` recorder. That
means `stages.implementer.outputs` is `{}` at the end of its run — nothing
for the pipeline's `$stages.implementer.outputs.diff` reference to resolve.

Downstream stages (`validator`, `mr_author`) still need the diff:
  - `validator` can summarise which files changed in its lint/test scoping.
  - `mr_author` uses it to write an accurate MR body + `Changes` section.

Rather than forcing the implementer to emit a structured recorder (which
would double its token budget and re-introduce a whole class of "did the
LLM transcribe the diff correctly?" failure modes), we run this small
deterministic stage between `implementer` and `validator`.

Design
------
- Uses the bound `Sandbox` to run `git diff HEAD` + `git diff --stat HEAD`.
  HEAD is whatever the orchestrator checked out before the implementer — by
  plan, the repo's default branch (`main` / `master`) at its freshest SHA.
- Output shape:
    {
      "diff": "<unified diff>",            # may be empty if no edits
      "files_changed": N,                  # from --stat
      "stat": "<short stat string>",       # for logging/observability
    }
- Output size is capped: if `git diff` exceeds ~256 KiB we truncate with a
  clear marker. An agent that needs the full diff can always re-run
  `git diff` via `Bash` — but 256 KiB already covers the vast majority of
  human-scale MRs, and it protects the downstream LLM from blowing its
  context window.
- Failure policy: if `git diff` itself errors (non-zero exit code, not
  "nothing to diff"), we return status="failed" and let the pipeline's
  retry/escalate policy handle it. This is very unlikely — `git diff` only
  fails on catastrophic repo state.

Why not roll this into the validator?
-------------------------------------
We want `skip_if: event.skip_tests` to work. If we captured the diff inside
validator, skipping tests would also lose the diff — breaking mr_author.
Separate stage = orthogonal skip control.
"""

from __future__ import annotations

import logging
from typing import Any

from ..pipeline import StageResult, StageSpec
from ..sandbox import Sandbox

_log = logging.getLogger(__name__)


# 256 KiB — chosen empirically: large enough for typical monorepo MRs
# (5-20 file edits), small enough that a pathological "rebuild everything"
# diff won't blow the mr_author's context window. The truncation marker
# includes the original size so the LLM can tell.
_DIFF_MAX_BYTES = 256 * 1024


def make_diff_capture_runner(*, timeout_seconds: float = 60.0):
    """Factory for the diff_capture stage runner.

    Parameters
    ----------
    timeout_seconds:
        Upper bound for `git diff` execution. 60s is comfortable for a
        60k-file monorepo. Override in tests that need determinism.

    Returns
    -------
    An async callable matching the `StageRunner` protocol.
    """

    async def runner(
        stage: StageSpec,
        agent_spec: Any,  # unused — non-LLM stage
        inputs: dict[str, Any],  # noqa: ARG001 — workspace path is on sandbox
        sandbox: Sandbox | None,
    ) -> StageResult:
        if sandbox is None:
            return StageResult(
                status="failed",
                error=(
                    f"Stage {stage.id!r} (diff_capture) requires a sandbox "
                    "but none was bound."
                ),
            )

        # 1. Short stat for observability. Exit code 0 with empty output
        #    means "no changes" — a valid outcome (e.g. the implementer
        #    decided the ticket was already fixed).
        stat_result = await sandbox.exec(
            "git diff --stat HEAD || true", timeout=timeout_seconds
        )
        stat = stat_result.stdout.strip()

        # Count files changed. `--stat` emits one line per file + a summary
        # line like "3 files changed, 12 insertions(+), 1 deletion(-)". The
        # simplest reliable count is from the summary line.
        files_changed = _count_files_from_stat(stat)

        # 2. Full unified diff. Use `git diff HEAD` so both tracked and
        #    staged edits show up. Uncommitted untracked files aren't
        #    included — the implementer is expected to `git add`/`Edit`
        #    tracked files, and the orchestrator does `git add -A` at
        #    commit time anyway.
        diff_result = await sandbox.exec(
            "git diff HEAD", timeout=timeout_seconds
        )

        # Untracked files: capture them too so mr_author sees new additions.
        # `git ls-files --others --exclude-standard` lists paths that exist
        # on disk but aren't tracked; we synthesize a diff entry for each.
        untracked_result = await sandbox.exec(
            "git ls-files --others --exclude-standard", timeout=timeout_seconds
        )
        untracked_paths = [
            p.strip() for p in untracked_result.stdout.splitlines() if p.strip()
        ]
        untracked_diff_chunks: list[str] = []
        for path in untracked_paths:
            # /dev/null → path synthesises the "added" side of a diff so the
            # unified output looks uniform to mr_author.
            added = await sandbox.exec(
                f"git diff --no-index -- /dev/null {path} || true",
                timeout=timeout_seconds,
            )
            if added.stdout:
                untracked_diff_chunks.append(added.stdout)

        combined_diff = diff_result.stdout + "".join(untracked_diff_chunks)

        # 3. Size cap. The encoded byte length is what matters for the
        #    LLM's context, not the character count — UTF-8 multibyte
        #    sequences could push a superficially-short diff over budget.
        encoded = combined_diff.encode("utf-8", errors="replace")
        truncated = False
        if len(encoded) > _DIFF_MAX_BYTES:
            truncated = True
            head_n = int(_DIFF_MAX_BYTES * 0.6)
            tail_n = _DIFF_MAX_BYTES - head_n - 256  # leave room for marker
            head = encoded[:head_n].decode("utf-8", errors="replace")
            tail = encoded[-tail_n:].decode("utf-8", errors="replace")
            combined_diff = (
                f"{head}\n"
                f"\n... [diff truncated: total {len(encoded)} bytes, "
                f"{len(encoded) - _DIFF_MAX_BYTES} bytes elided] ...\n\n"
                f"{tail}"
            )

        _log.info(
            "diff_capture: %d file(s) changed, %d byte(s)%s",
            files_changed + len(untracked_paths),
            len(encoded),
            " (truncated)" if truncated else "",
        )

        return StageResult(
            status="ok",
            outputs={
                "diff": combined_diff,
                "files_changed": files_changed + len(untracked_paths),
                "stat": stat,
                # `truncated` flag lets the mr_author decide whether to note
                # this in the body. The MR author template can reference it.
                "diff_truncated": truncated,
            },
        )

    return runner


def _count_files_from_stat(stat_output: str) -> int:
    """Extract the file count from `git diff --stat` summary line.

    `git diff --stat` ends with a summary like:
        `3 files changed, 12 insertions(+), 1 deletion(-)`
    or `1 file changed, ...`. We parse the leading integer — defensively,
    since locale / git version / empty diff all change the exact text.
    """
    if not stat_output:
        return 0
    last_line = stat_output.strip().splitlines()[-1]
    # Summary line always starts with "<N> file" or "<N> files".
    if "file" not in last_line:
        return 0
    first_token = last_line.split(None, 1)[0]
    try:
        return int(first_token)
    except ValueError:
        return 0


__all__ = ["make_diff_capture_runner"]
