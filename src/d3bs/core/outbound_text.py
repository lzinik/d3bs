"""Deterministic sanitisation for model-authored text before it reaches a
provider (GitLab/GitHub/Jira) API.

H6: model prose (`follow_up_comment`, `summary`, `reply_body`, escalation
`reason`, MR `body`/`title`) is posted verbatim today. GitLab executes
"quick actions" — lines starting with `/` — in notes created via the API
exactly as it would a human-typed note, so text containing a bare
`/merge` or `/approve` line merges the MR under the bot's own PAT.
`@all`/`@here`/`@channel`/`@everyone`/`@<group>` mentions notify far more
people than the author (model or human) intended.

Two independent layers apply the same discipline, deliberately not
trusting each other:

  1. Pydantic validators on the recorder-tool argument models
     (`d3bs.core.tools`) use `check_provider_text` to REJECT dangerous
     shapes outright — the LLM gets a validation error as an ordinary
     tool result and retries with clean text (the established repair-
     bounce pattern already used for `branch_name`/`commit_message`).
  2. `sanitize_provider_text` here NEUTRALISES the same shapes instead
     of rejecting — applied at the deterministic action layer
     (`workflow/builtin_actions.py`'s comment/escalation actions, the
     legacy `orchestrator.py` MR/comment flow) as defense-in-depth for
     text that reaches a provider call without ever having passed
     through a recorder validator (e.g. `escalate.post_needs_human`'s
     `reason`, which is a deterministic *action* argument sourced from
     engine state, not model-validated recorder output).
"""

from __future__ import annotations

import re

#: GitLab (and several GitHub-adjacent bots) parse "quick actions" — lines
#: starting with `/` in a note body, e.g. `/merge`, `/approve`, `/close`.
#: A note created via the API is treated identically to one a human typed
#: in the web UI, so model-authored text containing a bare `/merge` line
#: can merge an MR under the bot's own PAT (H6).
_QUICK_ACTION_LINE_RE = re.compile(r"(?m)^([ \t]*)(/\S.*)$")

#: Broadcast mentions that notify far more people than the text's author
#: (model or human) intended.
_MASS_MENTION_RE = re.compile(r"@(all|here|channel|everyone|group)\b", re.IGNORECASE)

#: Invisible inside the rendered comment, but breaks both GitLab's quick-
#: action line-start parser and provider @-mention resolution.
_ZERO_WIDTH_SPACE = "​"

#: Hard cap on any single piece of outbound text. Generous for a comment
#: or MR body; well below anything that would strain a provider API or
#: blow the size budget of whatever renders it downstream.
DEFAULT_MAX_CHARS = 20_000

_TRUNCATION_MARKER = "\n\n[truncated]"

#: Control characters to strip, keeping `\n`/`\t`. `\r` (0x0d) is
#: deliberately included in the stripped set — L4 already flags it as a
#: smuggling vector in commit subjects; the same reasoning applies to
#: provider comment text.
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")


def _neutralise_quick_actions(text: str) -> str:
    """Insert a zero-width space after the leading `/` on any line that
    starts with one, so GitLab's quick-action parser (which matches at
    the start of a line) no longer recognises it — while a human reading
    the rendered comment sees no visible change.
    """
    return _QUICK_ACTION_LINE_RE.sub(
        lambda m: m.group(1) + "/" + _ZERO_WIDTH_SPACE + m.group(2)[1:], text
    )


def _neutralise_mass_mentions(text: str) -> str:
    return _MASS_MENTION_RE.sub(lambda m: "@" + _ZERO_WIDTH_SPACE + m.group(1), text)


def sanitize_provider_text(
    text: str, *, provider: str = "", max_chars: int = DEFAULT_MAX_CHARS
) -> str:
    """Neutralise dangerous shapes in model-authored text before it is
    posted to a provider (GitLab/GitHub/Jira comment, MR body/title,
    escalation note).

    - strips control characters (keeps `\\n`/`\\t`)
    - neutralises any line starting with `/` (GitLab quick actions)
    - neutralises `@all`/`@here`/`@channel`/`@everyone`/`@<group>` mass
      mentions
    - caps length, appending a visible `[truncated]` marker

    `provider` is accepted for logging/future provider-specific rules
    (e.g. quick actions are GitLab-specific); every rule currently
    applies unconditionally regardless of provider — an unnecessary
    neutralisation on a provider that wouldn't have parsed it is far
    cheaper than a false negative on one that would.
    """
    del provider  # reserved; every rule applies unconditionally today
    if not isinstance(text, str):
        text = str(text)
    cleaned = _CONTROL_CHARS_RE.sub("", text)
    cleaned = _neutralise_quick_actions(cleaned)
    cleaned = _neutralise_mass_mentions(cleaned)
    if len(cleaned) > max_chars:
        keep = max(0, max_chars - len(_TRUNCATION_MARKER))
        cleaned = cleaned[:keep] + _TRUNCATION_MARKER
    return cleaned


def check_provider_text(text: str) -> str | None:
    """Return a human-readable reason `text` is unsafe to post verbatim,
    or `None` if it's clean.

    Used by recorder-model Pydantic validators to REJECT (not silently
    rewrite) dangerous model output, so the LLM gets a validation-error
    repair bounce and a chance to produce clean text — instead of a
    silently mutated result it never sees and the human reader never
    expected to have been altered.
    """
    if _QUICK_ACTION_LINE_RE.search(text):
        return (
            "text contains a line starting with '/' — GitLab would parse "
            "this as a quick action (e.g. '/merge', '/approve') when the "
            "text is posted as a comment. Rewrite so no line starts with "
            "'/' (e.g. prefix it with a space, a bullet, or reword it)."
        )
    if _MASS_MENTION_RE.search(text):
        return (
            "text contains @all/@here/@channel/@everyone/@<group> — this "
            "would notify far more people than intended. Remove the mass "
            "mention, or reference specific individuals instead."
        )
    return None


__all__ = [
    "DEFAULT_MAX_CHARS",
    "sanitize_provider_text",
    "check_provider_text",
]
