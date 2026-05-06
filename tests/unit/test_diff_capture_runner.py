"""Tests for the `diff_capture` non-LLM stage runner.

The runner snapshots `git diff HEAD` plus untracked files via a sandbox.
All sandbox interaction is mocked — no real git invoked.

Coverage targets:
  - Missing-sandbox failure path
  - Empty-diff happy path
  - Diff with tracked changes only
  - Diff with untracked files (synthesised via /dev/null)
  - Truncation when total bytes exceed the cap
  - File-count parsing edge cases
"""

from __future__ import annotations

from typing import Any

from d3bs.core.pipeline import StageSpec
from d3bs.core.runners.diff_capture import (
    _DIFF_MAX_BYTES,
    _count_files_from_stat,
    make_diff_capture_runner,
)
from d3bs.core.sandbox import ExecResult

# ----------------------------------------------------------------------------
#  _count_files_from_stat — tiny pure-function helper
# ----------------------------------------------------------------------------


class TestCountFilesFromStat:
    def test_empty_returns_zero(self) -> None:
        assert _count_files_from_stat("") == 0

    def test_no_summary_returns_zero(self) -> None:
        # A line with no "file" word should be ignored.
        assert _count_files_from_stat("nothing relevant here") == 0

    def test_single_file_summary(self) -> None:
        stat = " a.py | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)"
        assert _count_files_from_stat(stat) == 1

    def test_plural_files_summary(self) -> None:
        stat = (
            " a.py | 2 +-\n b.py | 4 ++--\n"
            " 3 files changed, 12 insertions(+), 1 deletion(-)"
        )
        assert _count_files_from_stat(stat) == 3

    def test_non_numeric_first_token_returns_zero(self) -> None:
        # Defensive: locale weirdness or git versions that prefix oddly.
        stat = "??? files changed"
        assert _count_files_from_stat(stat) == 0


# ----------------------------------------------------------------------------
#  Runner — async stage callable
# ----------------------------------------------------------------------------


def _stage() -> StageSpec:
    return StageSpec(id="diff_capture", runner="builtin:diff_capture")


def _exec_result(stdout: str = "", exit_code: int = 0, stderr: str = "") -> ExecResult:
    return ExecResult(exit_code=exit_code, stdout=stdout, stderr=stderr)


class _FakeSandbox:
    """Minimal sandbox whose `exec` returns canned outputs by command-prefix.

    Maps a command-prefix → ExecResult. The longest matching prefix wins,
    which lets us cleanly distinguish `git diff --stat HEAD || true` from
    `git diff HEAD` and from `git ls-files ...`.
    """

    def __init__(self, by_prefix: dict[str, Any]) -> None:
        self._by_prefix = by_prefix
        # Track call sequence for assertions about untracked-diff calls.
        self.commands_run: list[str] = []

    def workspace_path(self) -> str:
        return "/tmp/ws"

    async def exec(self, command: str, timeout: float = 60.0, env: dict[str, str] | None = None) -> ExecResult:
        self.commands_run.append(command)
        # Longest prefix wins so `git diff HEAD` doesn't match `git diff --stat HEAD`.
        match = ""
        for prefix in self._by_prefix:
            if command.startswith(prefix) and len(prefix) > len(match):
                match = prefix
        if not match:
            return _exec_result()
        result = self._by_prefix[match]
        if callable(result):
            return result(command)
        return result


async def test_diff_capture_fails_without_sandbox() -> None:
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=None)
    assert result.status == "failed"
    assert "diff_capture" in (result.error or "")
    assert "sandbox" in (result.error or "")


async def test_diff_capture_no_changes_returns_empty_outputs() -> None:
    """When the implementer made no edits, all `git diff` calls return empty."""
    sb = _FakeSandbox(
        {
            "git diff --stat HEAD": _exec_result(stdout=""),
            "git diff HEAD": _exec_result(stdout=""),
            "git ls-files": _exec_result(stdout=""),
        }
    )
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=sb)

    assert result.status == "ok"
    assert result.outputs["diff"] == ""
    assert result.outputs["files_changed"] == 0
    assert result.outputs["stat"] == ""
    assert result.outputs["diff_truncated"] is False


async def test_diff_capture_tracked_changes_only() -> None:
    """Tracked edits flow through `git diff HEAD`; no untracked files."""
    diff_text = "--- a/auth.py\n+++ b/auth.py\n@@ -1 +1 @@\n-old\n+new\n"
    stat_summary = " auth.py | 2 +-\n 1 file changed, 1 insertion(+), 1 deletion(-)"
    sb = _FakeSandbox(
        {
            "git diff --stat HEAD": _exec_result(stdout=stat_summary),
            "git diff HEAD": _exec_result(stdout=diff_text),
            "git ls-files": _exec_result(stdout=""),
        }
    )
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=sb)

    assert result.status == "ok"
    assert result.outputs["diff"] == diff_text
    assert result.outputs["files_changed"] == 1
    assert result.outputs["stat"] == stat_summary.strip()
    assert result.outputs["diff_truncated"] is False


async def test_diff_capture_includes_untracked_files() -> None:
    """Untracked files are synthesised via `git diff --no-index` and appended."""
    untracked_diff = (
        "diff --git a/dev/null b/new_file.py\n"
        "+++ b/new_file.py\n+brand new content\n"
    )

    def by_command(cmd: str) -> ExecResult:
        # The synthetic-diff call carries the file path in its command string.
        if cmd.startswith("git diff --no-index -- /dev/null new_file.py"):
            return _exec_result(stdout=untracked_diff)
        return _exec_result(stdout="")

    sb = _FakeSandbox(
        {
            "git diff --stat HEAD": _exec_result(stdout=""),
            "git diff HEAD": _exec_result(stdout=""),
            "git ls-files": _exec_result(stdout="new_file.py\n"),
            # Catch-all for the synthesised untracked-diff invocation.
            "git diff --no-index": by_command,
        }
    )
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=sb)

    assert result.status == "ok"
    assert untracked_diff in result.outputs["diff"]
    # files_changed counts both tracked (0 here) + untracked entries.
    assert result.outputs["files_changed"] == 1


async def test_diff_capture_truncates_oversize_diff() -> None:
    """When the combined diff exceeds the cap, output carries a marker."""
    # Build a diff well over _DIFF_MAX_BYTES.
    big = "x" * (_DIFF_MAX_BYTES + 5_000)
    sb = _FakeSandbox(
        {
            "git diff --stat HEAD": _exec_result(stdout=""),
            "git diff HEAD": _exec_result(stdout=big),
            "git ls-files": _exec_result(stdout=""),
        }
    )
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=sb)

    assert result.status == "ok"
    assert result.outputs["diff_truncated"] is True
    assert "[diff truncated:" in result.outputs["diff"]
    # Sanity: payload was reduced.
    assert len(result.outputs["diff"]) < len(big)


async def test_diff_capture_skips_untracked_with_empty_output() -> None:
    """If `git diff --no-index` for an untracked file emits nothing, skip it
    rather than appending an empty chunk."""
    sb = _FakeSandbox(
        {
            "git diff --stat HEAD": _exec_result(stdout=""),
            "git diff HEAD": _exec_result(stdout=""),
            "git ls-files": _exec_result(stdout="binary_or_empty.bin\n"),
            # The synthetic-diff returns nothing — runner should not crash.
            "git diff --no-index": _exec_result(stdout=""),
        }
    )
    runner = make_diff_capture_runner()
    result = await runner(_stage(), None, {}, sandbox=sb)

    assert result.status == "ok"
    # The untracked path is still counted (file exists) but the diff is empty.
    assert result.outputs["files_changed"] == 1
    assert result.outputs["diff"] == ""
