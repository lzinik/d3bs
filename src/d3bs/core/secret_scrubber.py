"""Secret detection + redaction for tool outputs, events, logs, and the
serve API's read path.

The design goal: **no credential the process holds should ever be
observable** — not in tool output that echoes back to the LLM, not in a
persisted execution/event, not in a log line, and not in an API response.

Doctrine (M8):

  1. **Known literals are primary.** Every credential the process holds
     — provider tokens, ``config.llm.api_key``, the platform-managed LLM
     key, the Fernet master key, the web bearer token, and (in serve
     mode) each tenant credential value resolved during a run — is
     registered as a known literal and search-and-replaced. This is
     reliable by construction: it doesn't depend on a secret "looking
     like" anything. Literals shorter than 8 chars are ignored (avoids
     mangling common words). A known literal is also detected when only
     a *fragment* of it survives right after a truncation marker (see
     "scrub before truncate" below).

  2. **Patterns are secondary.** For secrets that show up unregistered
     (env files, fixtures, error bodies from a provider we don't hold
     credentials for, etc.), regex patterns catch common formats: JWTs,
     GitHub/GitLab PATs, AWS keys, SSH private keys, `Bearer <token>`
     headers, `Authorization: Basic ...`, d3bs tenant API keys, labelled
     Fernet keys, and secrets in URL query strings. Patterns anchor on
     labels wherever the value itself is opaque, to keep false positives
     low.

  3. **Scrub before truncate.** A cap like `core/toolcore.tail()` keeps
     only the tail of long output, prefixed with `TRUNCATION_MARKER`; if
     a known literal straddles that cut point, a naive substring search
     finds neither the truncated literal nor (if it's pattern-shaped)
     the now-broken pattern. `scrub()` therefore also matches the last
     16 chars of each known literal immediately after
     `TRUNCATION_MARKER` — wherever that marker appears, including
     embedded inside a larger string (a JSON-wrapped Bash tool result,
     an events payload) — so a straddled literal is still caught after
     the cut, without needing to be at the outer text's own start/end.
     Callers that hold both a redactor and a truncation point should
     still prefer scrubbing the full text first (`tail(...,
     redactor=...)`) — the marker-match is the fallback for call sites
     where a redactor isn't available at the truncation site.

  4. **Write-time, not just read-time.** In hosted (serve) mode, the
     worker scrubs node execution outputs/errors, journal results, and
     run status_reason with the tenant's known-literal redactor BEFORE
     they're persisted (`hosted/worker.py`) — so the read path
     (`api/runs.py`, the SSE snapshot) is safe even if a given reader's
     own redactor is pattern-only. The read path also applies a
     tenant-scoped redactor as a second line of defense.

When a secret is detected, the scrubber returns a redacted copy and flags
the output. The calling hook can then either redact (for MCP tools where
`updatedMCPToolOutput` is supported) or block (for native tools where
modification isn't possible).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

# Regex library, documented with sources where relevant.
_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    # GitLab personal access tokens (glpat-XXXX, 20 alphanum chars after).
    ("gitlab_pat", re.compile(r"glpat-[A-Za-z0-9_-]{20,}")),
    # GitLab pipeline triggers.
    ("gitlab_trigger", re.compile(r"glptt-[A-Za-z0-9_-]{20,}")),
    # GitHub classic + fine-grained PATs.
    ("github_pat", re.compile(r"ghp_[A-Za-z0-9]{30,}")),
    ("github_fg_pat", re.compile(r"github_pat_[A-Za-z0-9_]{50,}")),
    # GitHub OAuth, server, refresh, app installation tokens.
    ("github_other", re.compile(r"\b(?:gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}")),
    # Anthropic API keys (d3bs's own LLM provider — leaks here would echo
    # back to Anthropic via the next tool-result turn).
    ("anthropic_key", re.compile(r"sk-ant-(?:api|admin)\d{2}-[A-Za-z0-9_-]{40,}")),
    # OpenAI API keys + project keys (multi-LLM future-proofing). Length
    # >= 40 reduces false positives from `sk-` strings in code samples; real
    # OpenAI keys are 51+ chars after the prefix.
    ("openai_key", re.compile(r"sk-(?:proj-|svcacct-)?[A-Za-z0-9_-]{40,}")),
    # Atlassian / Jira API tokens. Modern format: ATATT3xFfGF0...
    ("atlassian_token", re.compile(r"ATATT3xFfGF0[A-Za-z0-9_=\-]{20,}")),
    # Slack bot/user/app/refresh tokens.
    ("slack_token", re.compile(r"xox[baprs]-[A-Za-z0-9-]{10,}")),
    # NPM publish tokens.
    ("npm_token", re.compile(r"npm_[A-Za-z0-9]{36}")),
    # Google API keys.
    ("google_api_key", re.compile(r"AIza[A-Za-z0-9_-]{35}")),
    # Stripe live keys (test keys are safe to leak; live keys are not).
    ("stripe_live_key", re.compile(r"\b(?:sk|rk)_live_[A-Za-z0-9]{24,}")),
    # JWT (three base64url chunks separated by dots).
    (
        "jwt",
        re.compile(
            r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"
        ),
    ),
    # Bearer tokens in HTTP headers. Colon and case are both optional —
    # `authorization bearer ...` (no colon, lowercase) is a real wire
    # form seen from some clients, not just `Authorization: Bearer ...`.
    (
        "bearer_header",
        re.compile(
            r"(?i)(authorization\s*:?\s*bearer\s+)\S{16,}",
        ),
    ),
    # `Authorization: Basic <base64>` — Jira Cloud's actual wire form for
    # basic-auth API tokens (email:token, base64-encoded).
    (
        "basic_auth_header",
        re.compile(r"(?i)authorization\s*:\s*basic\s+[A-Za-z0-9+/=]{16,}"),
    ),
    # Basic credentials baked into URLs: https://user:pass@host/...
    (
        "url_basic_auth",
        re.compile(r"(https?://)[^\s:/]+:[^\s@/]+@"),
    ),
    # d3bs tenant API keys: d3bs_<key_id>_<secret>.
    ("d3bs_api_key", re.compile(r"d3bs_[A-Za-z0-9]{6,}_[A-Za-z0-9_-]{20,}")),
    # Secrets carried in a URL query string — anchored on `?`/`&` so a
    # param name that merely *contains* "key" (e.g. `primary_key`,
    # `monkey`) can't trigger it.
    (
        "url_query_secret",
        re.compile(
            r"(?i)[?&](?:access_token|private_token|token|api_key|apikey|key)="
            r"[^&\s]{16,}"
        ),
    ),
    # AWS secret access keys, labelled (the bare 40-char value alone is
    # too generic to pattern-match safely).
    (
        "aws_secret_key",
        re.compile(r"(?i)aws_secret_access_key\s*[=:]\s*\S{40}"),
    ),
    # AWS access key ids.
    ("aws_access_key", re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b")),
    # Fernet keys (D3BS_MASTER_KEY and friends), labelled — the bare
    # 44-char base64 value alone is indistinguishable from other base64
    # data, so this only fires next to a recognizable label.
    (
        "fernet_key_labelled",
        re.compile(
            r"(?i)(master_key|fernet[_-]?key|D3BS_MASTER_KEY)\s*[=:]\s*"
            r"[A-Za-z0-9_-]{43}="
        ),
    ),
    # Jira Server/DC PATs and other opaque Jira tokens, labelled — these
    # have no fixed prefix (unlike Jira Cloud's ATATT3xFfGF0... tokens
    # above), so pattern matching only works when a label makes the
    # intent explicit.
    (
        "jira_token_labelled",
        re.compile(
            r"(?i)(jira_token|jira_pat|atlassian_token)\s*[=:]\s*\S{20,}"
        ),
    ),
    # Generic private key header (also catches OPENSSH, EC, DSA, RSA, etc.).
    (
        "private_key_block",
        re.compile(
            r"-----BEGIN (?:[A-Z ]+)PRIVATE KEY-----[\s\S]+?-----END (?:[A-Z ]+)PRIVATE KEY-----"
        ),
    ),
]

#: Truncation-boundary fallback (M8, doctrine #3): how much of a known
#: literal's tail we look for right after `TRUNCATION_MARKER` when the
#: literal itself isn't fully present (e.g. `tail()` cut it in half). 16
#: chars of a real credential is high enough entropy that an unrelated
#: match right after the marker isn't a practical concern.
_EDGE_FRAGMENT_CHARS = 16

#: `core/toolcore.tail()`'s truncation marker, shared here so the
#: redactor can recognize "a literal was cut right here" wherever it
#: appears — including embedded inside a larger string (e.g. the Bash
#: tool's JSON-wrapped `{"stdout_tail": "...", ...}`), not just at the
#: outermost text's own start/end. `tail()` imports this constant rather
#: than hardcoding its own copy, so the two can't drift apart.
TRUNCATION_MARKER = "... [truncated] ...\n"

#: The same marker as it reads after JSON string-escaping (`\n` becomes
#: the two literal characters `\` `n`). The Bash tool's result is
#: `json.dumps({"stdout_tail": tail(...), ...})` — by the time `scrub()`
#: sees that text, the marker's newline has already been escaped, so a
#: search for the raw marker alone would silently miss every
#: JSON-wrapped truncation. Both forms are checked below.
_TRUNCATION_MARKER_JSON_ESCAPED = TRUNCATION_MARKER.replace("\n", "\\n")


def _redact_split_literal(out: str, secret: str) -> str | None:
    """If some suffix of `secret` (length >= `_EDGE_FRAGMENT_CHARS`)
    sits immediately after a truncation marker in `out`, redact it and
    return the new text; otherwise return None.

    The number of characters that survived the cut isn't known ahead of
    time — anywhere from `_EDGE_FRAGMENT_CHARS` up to the full length of
    `secret` — so for each marker occurrence this checks every candidate
    length from longest to shortest and takes the first (longest) match.
    Handles every occurrence of the marker in `out`, not just the first
    (a Bash tool result can have both `stdout_tail` and `stderr_tail`
    truncated in the same payload).
    """
    edge = min(_EDGE_FRAGMENT_CHARS, len(secret))
    changed = False
    for marker in (TRUNCATION_MARKER, _TRUNCATION_MARKER_JSON_ESCAPED):
        search_from = 0
        while True:
            idx = out.find(marker, search_from)
            if idx == -1:
                break
            after_start = idx + len(marker)
            after = out[after_start : after_start + len(secret)]
            max_k = min(len(after), len(secret))
            match_len = 0
            for k in range(max_k, edge - 1, -1):
                if after[:k] == secret[-k:]:
                    match_len = k
                    break
            if match_len:
                out = (
                    out[:after_start]
                    + "<redacted:provider-token>"
                    + out[after_start + match_len :]
                )
                changed = True
                search_from = after_start + len("<redacted:provider-token>")
            else:
                search_from = idx + len(marker)
    return out if changed else None


@dataclass
class ScrubResult:
    """Outcome of scanning text for secrets."""

    text: str
    detections: list[str]  # names of patterns that matched (plus "known:<prefix>")

    @property
    def found_any(self) -> bool:
        return bool(self.detections)


class SecretRedactor:
    """Redact known-literal secrets and common pattern-based secrets.

    Thread/async-safe as long as `known_secrets` isn't mutated after
    construction.
    """

    def __init__(self, known_secrets: list[str] | None = None) -> None:
        # Filter out None / empty / very short strings — matching "" or "ab"
        # would mangle all output. Require at least 8 chars to reduce false
        # positives from config fragments.
        self._known = [s for s in (known_secrets or []) if s and len(s) >= 8]

    @property
    def known_secrets(self) -> list[str]:
        """The filtered known-literal list this redactor was built
        with — e.g. so a caller can merge it into a new redactor with
        additional secrets (see `core/log.ScrubbingFilter`)."""
        return list(self._known)

    def scrub(self, text: str) -> ScrubResult:
        """Scan `text`, return a redacted copy plus the list of detections."""
        if not isinstance(text, str) or not text:
            return ScrubResult(text=text, detections=[])

        detections: list[str] = []
        out = text

        # Known strings first — reliable, fast.
        for secret in self._known:
            if secret in out:
                out = out.replace(secret, "<redacted:provider-token>")
                # Identify WHICH known secret via a short prefix hash-free tag.
                detections.append(f"known:{secret[:4]}…")
                continue

            # Truncation-boundary fallback: the literal isn't fully
            # present, but SOME suffix of it — anywhere from the full
            # length down to `_EDGE_FRAGMENT_CHARS` — may be sitting
            # right after `TRUNCATION_MARKER` (a `tail()`-style cap kept
            # only the END of the original text, so however much of the
            # literal survived the cut starts immediately after the
            # marker). Anchoring on the marker — rather than requiring
            # the fragment at `out`'s own start/end — is what makes this
            # work when the truncated field is embedded inside a larger
            # string (JSON-wrapped tool output, an events payload, ...);
            # checking the JSON-escaped form too covers the common case
            # where that larger string is itself `json.dumps`-produced.
            redacted = _redact_split_literal(out, secret)
            if redacted is not None:
                out = redacted
                detections.append(f"known-split:{secret[:4]}…")

        # Pattern-based — broader net, some false-positive risk.
        for name, pat in _PATTERNS:
            if pat.search(out):
                out = pat.sub(f"<redacted:{name}>", out)
                detections.append(name)

        return ScrubResult(text=out, detections=detections)

    def scrub_payload(self, payload: Any) -> tuple[Any, list[str]]:
        """Recursively scrub a JSON-like payload (dicts, lists, strings).

        Non-string scalars pass through untouched. Returns (scrubbed_payload,
        aggregate_detections).
        """
        detections: list[str] = []

        def _walk(node: Any) -> Any:
            if isinstance(node, str):
                r = self.scrub(node)
                detections.extend(r.detections)
                return r.text
            if isinstance(node, list):
                return [_walk(n) for n in node]
            if isinstance(node, dict):
                return {k: _walk(v) for k, v in node.items()}
            return node

        scrubbed = _walk(payload)
        return scrubbed, detections


__all__ = ["SecretRedactor", "ScrubResult", "TRUNCATION_MARKER"]
