# Security Policy

d3bs spans two repositories: this one (`lzinik/d3bs` — the engine, CLI,
API, and hosted service) and `lzinik/d3bs-web` (the Next.js control-plane
frontend). This policy covers both.

See [`docs/threat-model.md`](docs/threat-model.md) for the assets, trust
boundaries, and attacker set this project defends against today, and what
is explicitly out of scope per delivery mode.

## Supported versions

d3bs is pre-1.0 and has a single maintainer. There is no long-term support
branch: security fixes land on `main` and are released as the next tag.

| Version | Supported |
|---|---|
| `main` | Yes |
| `v0.1.0` and earlier tags | No — upgrade to `main` or the latest tag |

If you depend on a tagged release and cannot upgrade immediately, say so
in your report; a backport is best-effort, not guaranteed.

## Reporting a vulnerability

Preferred: **GitHub private vulnerability reporting** on the affected
repository —
[`lzinik/d3bs` → Security → Report a vulnerability](https://github.com/lzinik/d3bs/security/advisories/new)
or
[`lzinik/d3bs-web` → Security → Report a vulnerability](https://github.com/lzinik/d3bs-web/security/advisories/new).
This opens a private advisory thread visible only to the maintainer and
keeps the report, discussion, and fix coordinated in one place.

Alternative: email **security@example.com** (the contact already published in
`d3bs-web`'s [`LICENSE`](https://github.com/lzinik/d3bs-web/blob/main/LICENSE))
with a subject line starting `SECURITY:`. Do not open a public issue for a
vulnerability report — see [`CONTRIBUTING.md`](CONTRIBUTING.md).

Please include:

- The repository, affected version/commit, and delivery mode (CLI,
  `d3bs web`, hosted `d3bs serve`, or an export pack) if relevant.
- Steps to reproduce, or a minimal proof of concept.
- The impact you believe it has (what an attacker gains, and who the
  attacker is — see the threat model's attacker set for the categories
  this project already reasons about).

## Response expectations

This is a solo-maintainer, pre-revenue project. There is no SLA. As a
target, not a promise:

- Acknowledgement within a few days.
- An initial assessment (confirmed / not applicable / needs more info)
  within two weeks.
- A fix or mitigation timeline once confirmed, prioritized by severity
  and by whether the affected code path is reachable in a delivery mode
  people actually run today (see `docs/threat-model.md`'s per-mode trust
  boundaries).

Please give the maintainer a reasonable window to fix an issue before any
public disclosure. There is no bug bounty program.

## Scope

In scope: `lzinik/d3bs` (engine, CLI, API/`serve`, hosted worker, export
packs, sandbox) and `lzinik/d3bs-web` (the control-plane frontend).

Out of scope: third-party dependencies (report upstream; a resulting
version bump here is welcome), and the AI harnesses an export pack runs
inside (Claude Code, Codex, Gemini CLI, etc. — those are not this
project's code).

## Hall of fame

None yet. Reporters who want credit for a fixed, confirmed report can ask
to be named in the advisory and the changelog.
