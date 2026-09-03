"""Unit tests for `d3bs.core.outbound_text` (H6 outbound sanitiser)."""

from __future__ import annotations

import pytest

from d3bs.core.outbound_text import (
    DEFAULT_MAX_CHARS,
    check_provider_text,
    sanitize_provider_text,
)

# ---------------------------------------------------------------------------
#  sanitize_provider_text — neutralise, don't reject
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "quick_action",
    ["/approve", "/merge", "/close", "/assign @someone", "  /merge"],
)
def test_quick_action_lines_are_neutralised(quick_action: str) -> None:
    text = f"looks good overall\n{quick_action}\nthanks!"
    out = sanitize_provider_text(text)
    # No line in the output starts with a bare "/" any more.
    for line in out.splitlines():
        stripped = line.lstrip(" \t")
        assert not (stripped.startswith("/") and not stripped.startswith("/​")), (
            f"line still looks like a quick action: {line!r}"
        )
    # A human reading it still sees the same command text (the ZWSP is
    # invisible), just not machine-parseable as a quick action any more.
    assert quick_action.strip().lstrip("/") in out.replace("​", "")


@pytest.mark.parametrize("mention", ["@all", "@here", "@channel", "@everyone", "@backend-team"])
def test_mass_and_group_mentions_are_neutralised(mention: str) -> None:
    # @backend-team matches the @<group> rule via the literal "group"
    # alternative only for the word "group" itself; the broad mentions
    # (@all/@here/@channel/@everyone) are the primary case under test.
    text = f"cc {mention} please review"
    out = sanitize_provider_text(text)
    if mention in {"@all", "@here", "@channel", "@everyone"}:
        assert mention not in out
        assert "​" in out
    else:
        # Not a broadcast mention — left untouched.
        assert mention in out


def test_group_mention_neutralised() -> None:
    text = "cc @group please review"
    out = sanitize_provider_text(text)
    assert "@group" not in out
    assert "​" in out


def test_clean_text_passes_through_unchanged() -> None:
    text = "This looks great, thanks for the fix!\nNo notes."
    assert sanitize_provider_text(text) == text


def test_length_cap_truncates_with_marker() -> None:
    text = "a" * (DEFAULT_MAX_CHARS + 5000)
    out = sanitize_provider_text(text)
    assert len(out) <= DEFAULT_MAX_CHARS
    assert out.endswith("[truncated]")


def test_length_cap_is_configurable() -> None:
    out = sanitize_provider_text("a" * 100, max_chars=20)
    assert len(out) <= 20
    assert out.endswith("[truncated]")


@pytest.mark.parametrize(
    "raw,expected_visible",
    [
        ("hello\x00world", "helloworld"),
        ("a\x1bb", "ab"),
        ("keep\nnewline\ttab", "keep\nnewline\ttab"),
        ("bell\x07here", "bellhere"),
        ("carriage\rreturn", "carriagereturn"),  # L4: \r is a smuggling vector
    ],
)
def test_control_characters_stripped_but_newline_tab_kept(
    raw: str, expected_visible: str
) -> None:
    assert sanitize_provider_text(raw) == expected_visible


def test_non_string_input_is_stringified() -> None:
    assert sanitize_provider_text(123) == "123"  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
#  check_provider_text — reject (used by recorder validators)
# ---------------------------------------------------------------------------


def test_check_flags_quick_action_line() -> None:
    reason = check_provider_text("looks good\n/approve\n/merge")
    assert reason is not None
    assert "quick action" in reason


def test_check_flags_mass_mention() -> None:
    reason = check_provider_text("please review @all")
    assert reason is not None
    assert "@all" in reason or "mass" in reason.lower() or "notif" in reason.lower()


def test_check_clean_text_returns_none() -> None:
    assert check_provider_text("just a normal reply, nothing dangerous here") is None
