#!/usr/bin/env python3
"""Pre-commit hook (Phase 4.4 / M19): refuse a NEW token-SHAPED literal in
a test file, outside the one file that's designed to hold them.

Why this exists: `.gitleaks.toml` is value-scoped, not path-scoped (M19 —
the old whole-file path allowlist both missed fixtures in other test files
and would have silently passed a REAL credential pasted into an allowlisted
file). `tests/unit/test_round3_high.py` is `SecretRedactor`'s own
pattern-detection test file — it necessarily contains strings that LOOK
like GitLab/GitHub/Anthropic/... tokens by design, reviewed as a unit, and
is wholesale exempt here (gitleaks itself doesn't flag every single one of
those literals either — only the ones its OWN rules actually match end up
individually enumerated in `.gitleaks.toml`'s allowlist; this hook isn't
gitleaks and doesn't try to replicate that exact rule set).

Everywhere else, a small number of files carry ONE-OFF token-shaped
fixtures that ARE individually allowlisted in `.gitleaks.toml` (e.g.
`test_serve_security_matrix.py`); this hook reuses that same allowlist so
those don't get re-flagged every time their file is touched again, while a
genuinely NEW token-shaped literal anywhere outside `test_round3_high.py`
still gets caught at commit time, locally, before it ever reaches gitleaks
in CI (`.github/workflows/security.yml`).

Not a secret scanner (gitleaks already is one, and runs the real thing on
every push) — narrower and cheaper: only the literal TOKEN-SHAPED patterns
(a `SecretRedactor` would flag on sight, no label needed), only against
files this commit is touching.

If this fires on a genuine new fixture: either make the fixture NOT
token-shaped (e.g. `"fake-token"` instead of a `glpat-`-prefixed string —
usually just as good a test), move the test into `test_round3_high.py`, or
add its exact literal to `.gitleaks.toml`'s value-scoped allowlist (see
that file's own docstring).
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from d3bs.core.secret_scrubber import _PATTERNS  # noqa: E402

# Literal, TOKEN-SHAPED patterns only — excludes the label-anchored ones
# (bearer_header, basic_auth_header, url_credentials, secret_in_url_query,
# aws_secret_access_key, labelled_fernet_key, labelled_jira_token,
# private_key_block) which fire on ordinary code/config syntax (an
# `Authorization:` header in a test, a `key = ...` assignment) far too
# often to be a useful commit-time gate.
_TOKEN_SHAPED_NAMES = {
    "gitlab_pat",
    "gitlab_trigger",
    "github_pat",
    "github_fg_pat",
    "github_other",
    "anthropic_key",
    "openai_key",
    "atlassian_token",
    "slack_token",
    "npm_token",
    "google_api_key",
    "stripe_live_key",
    "jwt",
    "aws_access_key",
    "d3bs_api_key",
}
_TOKEN_PATTERNS = [(name, rx) for name, rx in _PATTERNS if name in _TOKEN_SHAPED_NAMES]

# Wholesale-exempt: the designated home for token-shaped fixtures (see
# module docstring).
_EXEMPT_FILE = "tests/unit/test_round3_high.py"

# AWS's own documented convention for a non-functional example key
# (used throughout AWS's SDK docs — gitleaks' own default ruleset already
# treats it as a non-finding). Recognising the convention directly means a
# fixture using it doesn't need its own .gitleaks.toml entry.
_EXAMPLE_MARKER = re.compile(r"EXAMPLE", re.IGNORECASE)


def _load_allowlist_regexes() -> list[re.Pattern[str]]:
    """Same file gitleaks itself reads — a match here is a REVIEWED,
    accepted fixture, not a hole; see .gitleaks.toml's own docstring."""
    gitleaks_toml = REPO_ROOT / ".gitleaks.toml"
    if not gitleaks_toml.is_file():
        return []
    data = tomllib.loads(gitleaks_toml.read_text(encoding="utf-8"))
    raw = data.get("allowlist", {}).get("regexes", [])
    compiled = []
    for pattern in raw:
        try:
            compiled.append(re.compile(pattern))
        except re.error:
            continue  # malformed entry — not this hook's job to validate
    return compiled


def _check_file(path: Path, allowlist: list[re.Pattern[str]]) -> list[str]:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return []
    findings = []
    for name, rx in _TOKEN_PATTERNS:
        for m in rx.finditer(text):
            value = m.group(0)
            if _EXAMPLE_MARKER.search(value):
                continue  # AWS-style documented placeholder convention
            # `.match()`, not `.fullmatch()`: a couple of .gitleaks.toml
            # entries are themselves a TRUNCATED prefix of the real fixture
            # (gitleaks' own capture-length limit on some rules — see that
            # file's comments), so the allowlisted literal is a prefix of
            # what this hook's own (untruncated) capture finds.
            if any(allow_rx.match(value) for allow_rx in allowlist):
                continue  # already reviewed and value-scope-allowlisted
            findings.append(f"{path}: looks like a {name!r}-shaped token ({value[:20]}...)")
    return findings


def main(argv: list[str]) -> int:
    paths = [Path(p) for p in argv[1:]] or sorted(REPO_ROOT.glob("tests/**/*.py"))
    allowlist = _load_allowlist_regexes()
    findings: list[str] = []
    for p in paths:
        if not p.is_file() or p.suffix != ".py":
            continue
        rel = p.resolve().relative_to(REPO_ROOT).as_posix()
        if not rel.startswith("tests/") or rel == _EXEMPT_FILE:
            continue
        findings.extend(_check_file(p, allowlist))

    if findings:
        print("check-no-token-fixtures: new, un-allowlisted token-shaped literal(s):\n", file=sys.stderr)
        for f in findings:
            print(f"  {f}", file=sys.stderr)
        print(
            "\nEither make the fixture not token-shaped, or add its exact literal to "
            ".gitleaks.toml's value-scoped [allowlist].regexes (see that file's docstring).",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
