"""Secret detection + redaction for tool outputs.

The design goal: **no provider token should ever reach the Anthropic API
via tool output**. Tool output is shown to the LLM as context, which the
SDK then sends to Anthropic as part of the next turn. If the output
contains a secret, that secret is logged in Anthropic's conversation
storage.

Two layers of detection:

  1. **Known-string redaction**. Provider tokens (Jira/GitLab) are known
     literally at pipeline start. We just search-and-replace them. This
     is perfectly reliable for the tokens we own.

  2. **Pattern-based detection**. For secrets that show up in repo files
     (env files, fixtures, etc.), regex patterns catch the common
     formats: JWTs, GitHub/GitLab PATs, AWS keys, SSH private keys,
     generic `Bearer <token>` headers, and `user:pass@host` URLs.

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
    # Bearer tokens in HTTP headers.
    (
        "bearer_header",
        re.compile(
            r"(?i)(authorization:\s*bearer\s+)[A-Za-z0-9._~+/=\-]{16,}",
        ),
    ),
    # Basic credentials baked into URLs: https://user:pass@host/...
    (
        "url_basic_auth",
        re.compile(r"(https?://)[^\s:/]+:[^\s@/]+@"),
    ),
    # AWS access key ids.
    ("aws_access_key", re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b")),
    # Generic private key header (also catches OPENSSH, EC, DSA, RSA, etc.).
    (
        "private_key_block",
        re.compile(
            r"-----BEGIN (?:[A-Z ]+)PRIVATE KEY-----[\s\S]+?-----END (?:[A-Z ]+)PRIVATE KEY-----"
        ),
    ),
]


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


__all__ = ["SecretRedactor", "ScrubResult"]
