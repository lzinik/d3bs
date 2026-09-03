"""Tests for the round-3 HIGH-severity fixes.

H1 — `scrub_secrets` is a real PostToolUse hook: redacts known provider
     tokens and common secret patterns from tool output before the LLM's
     next turn ships back to Anthropic.
H2 — Clone scrubs credentials from `.git/config`. The PAT never enters
     the sandbox. Push runs from the host via `http.extraHeader`.
H3 — `prompt_file` override paths are restricted to the override YAML's
     own directory. Absolute paths and `..` escapes are rejected.
H4 — Docker containers start with `--memory`, `--cpus`, `--pids-limit`
     ceilings by default; all three are individually configurable or
     disable-able.
"""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from d3bs.core.agent_loader import load_agent
from d3bs.core.config import ConfigError
from d3bs.core.handler_registry import (
    HANDLER_REGISTRY,
    RuntimeContext,
    _scrub_secrets_factory,
)
from d3bs.core.secret_scrubber import SecretRedactor

# ===========================================================================
#  H1 — SecretRedactor patterns + scrub_secrets hook
# ===========================================================================


def test_h1_redactor_replaces_known_tokens() -> None:
    r = SecretRedactor(known_secrets=["supersecret-token-value-xyz"])
    out = r.scrub("The token is supersecret-token-value-xyz.")
    assert "supersecret-token-value-xyz" not in out.text
    assert "<redacted:provider-token>" in out.text
    assert out.found_any


def test_h1_redactor_ignores_short_known_strings() -> None:
    """Tokens shorter than 8 chars would cause too many false positives."""
    r = SecretRedactor(known_secrets=["abc", ""])
    out = r.scrub("The letters abc appear here.")
    assert out.text == "The letters abc appear here."
    assert not out.found_any


def test_h1_redactor_detects_gitlab_pat() -> None:
    r = SecretRedactor()
    out = r.scrub("export TOKEN=glpat\x2dABCDEFG1234567890abc")
    assert "glpat\x2dABCDEFG1234567890abc" not in out.text
    assert "gitlab_pat" in out.detections


def test_h1_redactor_detects_github_pat() -> None:
    r = SecretRedactor()
    out = r.scrub("gh: ghp_abcdefghijklmnopqrstuvwxyz12345678")
    assert "ghp_" not in out.text
    assert "github_pat" in out.detections


def test_h1_redactor_detects_jwt() -> None:
    r = SecretRedactor()
    jwt = (
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
        ".eyJzdWIiOiIxIiwiaWF0IjoxMjM0NTY3ODkwfQ"
        ".SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
    )
    out = r.scrub(f"Authorization: Bearer {jwt}")
    # Both jwt AND bearer_header should fire.
    assert "jwt" in out.detections or "bearer_header" in out.detections
    assert jwt not in out.text


def test_h1_redactor_detects_aws_access_key() -> None:
    r = SecretRedactor()
    out = r.scrub("AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE")
    assert "AKIAIOSFODNN7EXAMPLE" not in out.text
    assert "aws_access_key" in out.detections


def test_h1_redactor_detects_url_basic_auth() -> None:
    r = SecretRedactor()
    out = r.scrub("Clone URL: https://oauth2:glpat-XXXX@gitlab.example.com/a/b.git")
    # Either url_basic_auth or gitlab_pat (or both) triggers.
    assert out.found_any
    # "oauth2:" should be gone.
    assert "oauth2:" not in out.text


def test_h1_redactor_detects_private_key_block() -> None:
    r = SecretRedactor()
    text = (
        "-----BEGIN OPENSSH PRIVATE KEY-----\n"
        "b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMw==\n"
        "-----END OPENSSH PRIVATE KEY-----"
    )
    out = r.scrub(text)
    assert "BEGIN OPENSSH PRIVATE KEY" not in out.text
    assert "private_key_block" in out.detections


def test_h1_redactor_scrubs_recursively_through_dicts_and_lists() -> None:
    r = SecretRedactor(known_secrets=["super-secret-value"])
    payload = {
        "content": [
            {"type": "text", "text": "value is super-secret-value, see?"},
            {"type": "text", "text": "nothing to see here"},
        ],
        "meta": {"nested": {"deep": "also super-secret-value"}},
    }
    scrubbed, detections = r.scrub_payload(payload)
    assert "super-secret-value" not in str(scrubbed)
    assert len(detections) >= 2  # two occurrences


def test_h1_redactor_passes_through_clean_text() -> None:
    r = SecretRedactor(known_secrets=["unused-token"])
    out = r.scrub("hello world, no secrets here")
    assert out.text == "hello world, no secrets here"
    assert not out.found_any


# ===========================================================================
#  M8 — scrubber coverage gaps (2026-09-02 review)
# ===========================================================================


def test_m8_redactor_detects_jira_server_opaque_token_via_known_literal() -> None:
    """Jira Server/DC PATs have no fixed prefix (unlike Jira Cloud's
    ATATT3xFfGF0... tokens) — they're only ever caught via the
    known-literal list, never a pattern."""
    r = SecretRedactor(known_secrets=["9x7QkLmZpR2vN4wT8sB1cJ6hY3dF0eK5"])
    out = r.scrub("Authorization: Bearer 9x7QkLmZpR2vN4wT8sB1cJ6hY3dF0eK5")
    assert "9x7QkLmZpR2vN4wT8sB1cJ6hY3dF0eK5" not in out.text
    assert out.found_any


def test_m8_redactor_detects_authorization_basic_header() -> None:
    """Jira Cloud's actual basic-auth wire form: email:token, base64."""
    r = SecretRedactor()
    out = r.scrub(
        "Authorization: Basic ZW1haWxAZXhhbXBsZS5jb206QVRBVFQzeEZmR0Ywc2VjcmV0"
    )
    assert "basic_auth_header" in out.detections
    assert "ZW1haWxAZXhhbXBsZS5jb206QVRBVFQzeEZmR0Ywc2VjcmV0" not in out.text


def test_m8_redactor_detects_lowercase_bearer_without_colon() -> None:
    r = SecretRedactor()
    out = r.scrub("authorization bearer AbCdEfGhIjKlMnOpQrStUvWxYz123456")
    assert "bearer_header" in out.detections
    assert "AbCdEfGhIjKlMnOpQrStUvWxYz123456" not in out.text


def test_m8_redactor_detects_d3bs_tenant_api_key() -> None:
    r = SecretRedactor()
    out = r.scrub("D3BS_API_KEY was d3bs_ab12cd_SuperSecretValue0123456789 in the log")
    assert "d3bs_api_key" in out.detections
    assert "d3bs_ab12cd_SuperSecretValue0123456789" not in out.text


def test_m8_redactor_detects_secret_in_url_query_string() -> None:
    r = SecretRedactor()
    out = r.scrub(
        "GET https://api.example.com/x?access_token=AbCdEfGh12345678901234 HTTP/1.1"
    )
    assert "url_query_secret" in out.detections
    assert "AbCdEfGh12345678901234" not in out.text

    out2 = SecretRedactor().scrub("callback?token=zZyYxXwWvVuUtTsSrRqQpP HTTP/1.1")
    assert "url_query_secret" in out2.detections


def test_m8_redactor_url_query_pattern_avoids_substring_false_positives() -> None:
    """`key=` must not fire on a param name that merely contains "key"."""
    r = SecretRedactor()
    out = r.scrub("GET /x?monkey=1234567890123456789&primary_key=abcdefghijklmnopqrst")
    assert "url_query_secret" not in out.detections


def test_m8_redactor_detects_aws_secret_access_key_labelled() -> None:
    r = SecretRedactor()
    out = r.scrub(
        "aws_secret_access_key=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
    )
    assert "aws_secret_key" in out.detections
    assert "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY" not in out.text


def test_m8_redactor_detects_labelled_fernet_master_key() -> None:
    from cryptography.fernet import Fernet

    key = Fernet.generate_key().decode()
    r = SecretRedactor()
    out = r.scrub(f"D3BS_MASTER_KEY={key}")
    assert "fernet_key_labelled" in out.detections
    assert key not in out.text

    out2 = SecretRedactor().scrub(f"master_key: {key}")
    assert "fernet_key_labelled" in out2.detections


def test_m8_redactor_detects_labelled_jira_token() -> None:
    r = SecretRedactor()
    out = r.scrub("jira_token=abcASDkljASDlkjASD1234567890xyz")
    assert "jira_token_labelled" in out.detections
    assert "abcASDkljASDlkjASD1234567890xyz" not in out.text


def test_m8_redactor_recovers_literal_split_at_truncation_boundary() -> None:
    """A `tail()`-style cap keeps the END of the text — a known literal
    whose head got dropped survives only as a fragment right after the
    truncation marker; `scrub()` must still catch it."""
    from d3bs.core.secret_scrubber import TRUNCATION_MARKER

    literal = "supersecrettoken0123456789abcdefghij"  # 37 chars
    r = SecretRedactor(known_secrets=[literal])

    # simulate the exact shape `tail()` produces: everything before the
    # cut point is gone, including part of the literal — but its last
    # 16 chars (the fragment `scrub()` looks for) survived the cut.
    truncated = TRUNCATION_MARKER + literal[-16:] + " rest of the output"
    out = r.scrub(truncated)
    assert literal[-16:] not in out.text
    assert any(d.startswith("known-split") for d in out.detections)


def test_m8_redactor_recovers_literal_truncated_mid_way() -> None:
    """Same scenario, produced by the real `tail()` helper cutting
    directly through the middle of the literal (not just leaving the
    exact fragment `scrub()` looks for) — and with the truncated field
    embedded inside a larger JSON string, the actual shape produced by
    the Bash tool (`native_tools.py`: `{"stdout_tail": tail(...), ...}`).
    A naive "is the fragment at the text's own start/end" check would
    miss this; anchoring on `TRUNCATION_MARKER` does not."""
    import json

    from d3bs.core.toolcore import tail

    literal = "supersecrettoken0123456789abcdefghij"  # 36 chars
    stdout = f"prefix noise here then {literal} then more trailing noise"
    # max_chars leaves more than the 16-char fragment of the literal in
    # the kept tail (20 chars survive here), while still cutting INSIDE
    # the literal rather than landing before or after it.
    stdout_tail = tail(stdout, max_chars=45)
    assert literal not in stdout_tail  # sanity: truncation really split it

    wrapped = json.dumps({"exit_code": 1, "stdout_tail": stdout_tail, "stderr_tail": ""})

    r = SecretRedactor(known_secrets=[literal])
    out = r.scrub(wrapped)
    assert literal[-16:] not in out.text


def test_m8_redactor_unicode_padding_around_literal_does_not_crash() -> None:
    """Documents current behaviour: unicode padding INSIDE what would
    otherwise be a token isn't itself a real token, so it need not be
    redacted — this only asserts scrubbing never raises."""
    literal = "supersecrettoken0123456789abcdefghij"
    padded = f"日本語{literal}日本語 more café naïve text 🎉"
    r = SecretRedactor(known_secrets=[literal])
    out = r.scrub(padded)  # must not raise
    assert literal not in out.text  # the exact literal is still found whole

    # A literal broken up BY unicode chars is not a real leaked token —
    # scrubbing tolerates it without crashing, and (documented) does not
    # attempt to reconstruct it.
    broken = literal[:10] + "🎉" + literal[10:]
    out2 = r.scrub(f"noise {broken} noise")
    assert out2.text  # no crash; no assertion on redaction of `broken`


def test_m8_tail_scrubs_before_truncating_when_redactor_given() -> None:
    """The literal sits right at the end of the text, where `tail()`'s
    cut point would otherwise land in the middle of it. Scrubbing
    before truncating means the FULL tag survives in the kept tail
    instead of an unmatched fragment."""
    from d3bs.core.toolcore import tail

    literal = "supersecrettoken0123456789abcdefghij"  # 37 chars
    text = f"prefix noise here then more trailing noise here {literal}"
    redactor = SecretRedactor(known_secrets=[literal])

    with_redactor = tail(text, max_chars=30, redactor=redactor)
    assert literal not in with_redactor
    assert "<redacted:provider-token>" in with_redactor
    assert len(with_redactor) <= 30 + len("... [truncated] ...\n")


# -- extended scrubber patterns (round-2 audit) -----------------------------
# (folded from test_security_hardening.py — Phase 4.4 / M22 test-file fold.
# These fixtures are token-SHAPED, not real — same as the rest of this file,
# which is the gitleaks-allowlisted home for that; see CONTRIBUTING.md.)


class TestExtendedScrubber:
    def setup_method(self) -> None:
        self.r = SecretRedactor()

    def test_anthropic_key(self) -> None:
        text = "config: ANTHROPIC_API_KEY=sk-ant-api03-AAAA-BBBB-CCCC-" + "x" * 80
        out = self.r.scrub(text)
        assert "anthropic_key" in out.detections
        assert "<redacted:anthropic_key>" in out.text

    def test_openai_key(self) -> None:
        text = "OPENAI=sk-proj-" + "A" * 60
        out = self.r.scrub(text)
        assert "openai_key" in out.detections
        assert "sk-proj-" not in out.text

    def test_atlassian_token(self) -> None:
        text = "JIRA_TOKEN=ATATT3xFfGF0" + "B" * 60
        out = self.r.scrub(text)
        assert "atlassian_token" in out.detections

    def test_slack_token(self) -> None:
        text = "xoxb-1234567890-abcdef-XYZ"
        out = self.r.scrub(text)
        assert "slack_token" in out.detections

    def test_npm_token(self) -> None:
        text = "//registry.npmjs.org/:_authToken=npm_" + "X" * 36
        out = self.r.scrub(text)
        assert "npm_token" in out.detections

    def test_google_api_key(self) -> None:
        text = "GOOGLE_API_KEY=AIza" + "X" * 35
        out = self.r.scrub(text)
        assert "google_api_key" in out.detections

    def test_stripe_live_key_redacted(self) -> None:
        text = "sk_live_" + "A" * 30
        out = self.r.scrub(text)
        assert "stripe_live_key" in out.detections

    def test_github_other_tokens(self) -> None:
        for prefix in ("gho_", "ghu_", "ghs_", "ghr_"):
            t = prefix + "X" * 40
            out = self.r.scrub(t)
            assert "github_other" in out.detections, f"missed {prefix}"


# -- scrub_secrets hook integration ----------------------------------------


async def test_h1_hook_redacts_mcp_tool_output() -> None:
    """MCP tools (name starts with `mcp__`) get `updatedMCPToolOutput`."""
    ctx = RuntimeContext(known_secrets=["secret-gitlab-token-xyz"])
    hook = _scrub_secrets_factory(ctx)

    out = await hook(
        {
            "tool_name": "mcp__d3bs__run_tests",
            "tool_response": {
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "stdout: env shows TOKEN=secret-gitlab-token-xyz"
                        ),
                    }
                ]
            },
        },
        "tid",
        None,
    )
    spec = out.get("hookSpecificOutput")
    assert spec is not None
    assert spec["hookEventName"] == "PostToolUse"
    # Original token is gone from the output the LLM will see.
    updated = spec["updatedMCPToolOutput"]
    assert "secret-gitlab-token-xyz" not in str(updated)
    assert "<redacted:provider-token>" in str(updated)


async def test_h1_hook_blocks_native_tool_output_containing_secret() -> None:
    """Native tools (e.g. Bash, Read) can't have their output modified, so
    we block the call entirely to keep the secret out of the LLM."""
    ctx = RuntimeContext(known_secrets=["secret-gitlab-token-xyz"])
    hook = _scrub_secrets_factory(ctx)

    out = await hook(
        {
            "tool_name": "Read",
            "tool_response": (
                "url = https://oauth2:secret-gitlab-token-xyz@gitlab.example.com/a/b.git\n"
            ),
        },
        "tid",
        None,
    )
    assert out.get("decision") == "block"
    assert "secret-like content" in out.get("reason", "")
    # No `updatedMCPToolOutput` on a block — the LLM sees only the reason.
    assert "hookSpecificOutput" not in out


async def test_h1_hook_passes_through_clean_output() -> None:
    ctx = RuntimeContext(known_secrets=["some-secret"])
    hook = _scrub_secrets_factory(ctx)
    out = await hook(
        {"tool_name": "Read", "tool_response": "just a plain file content"},
        "tid",
        None,
    )
    assert out == {}


async def test_h1_hook_handles_none_tool_response() -> None:
    ctx = RuntimeContext(known_secrets=["some-secret"])
    hook = _scrub_secrets_factory(ctx)
    out = await hook(
        {"tool_name": "Read", "tool_response": None},
        "tid",
        None,
    )
    assert out == {}


def test_h1_hook_registered_in_handler_registry() -> None:
    """The `scrub_secrets` name must resolve without a sandbox — the hook
    only needs known_secrets, not the sandbox."""
    assert "scrub_secrets" in HANDLER_REGISTRY
    factory = HANDLER_REGISTRY["scrub_secrets"]
    # Binds cleanly with a minimal RuntimeContext.
    hook = factory(RuntimeContext())
    assert callable(hook)


def test_h1_builtin_agents_have_scrub_secrets_where_sensitive() -> None:
    """context_gatherer and implementer read source files / shell output
    that can contain secrets; both must have the PostToolUse scrub hook."""
    from d3bs.agents import BUILTIN_AGENTS

    for agent_name in ("context_gatherer", "implementer"):
        hooks = BUILTIN_AGENTS[agent_name]["hooks"]
        assert "PostToolUse" in hooks
        handlers = [h["handler"] for h in hooks["PostToolUse"]]
        assert "scrub_secrets" in handlers


# ===========================================================================
#  H2 — Git token kept out of the sandbox
# ===========================================================================


async def test_h2_clone_scrubs_remote_url_in_git_config(tmp_path, monkeypatch) -> None:
    """After clone, `remote.origin.url` in .git/config must contain NO
    credentials. An LLM inside the sandbox doing `cat .git/config` should
    see a bare HTTPS URL only.
    """
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import RepoRef
    from d3bs.core.providers.gitlab import GitLabClient

    # Record every git invocation so we can assert the sequence without
    # actually hitting gitlab.example.com.
    git_invocations: list[list[str]] = []

    class _FakeProc:
        def __init__(self, *, returncode: int = 0, stderr: bytes = b"") -> None:
            self.returncode = returncode
            self._stderr = stderr

        async def communicate(self):
            return b"", self._stderr

    async def fake_subprocess_exec(*argv, **kwargs):
        git_invocations.append(list(argv))
        return _FakeProc()

    # Patch asyncio.create_subprocess_exec inside the gitlab module.
    import d3bs.core.providers.gitlab as glmod

    monkeypatch.setattr(glmod.asyncio, "create_subprocess_exec", fake_subprocess_exec)

    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token="glpat\x2dSUPERSECRET12345678"),
        )
    )
    repo = RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")
    dest = tmp_path / "repo"
    await client.clone(repo, dest)

    # First invocation: `git clone <auth-url> <dest>`. Second invocation:
    # `git -C <dest> remote set-url origin <bare-url>`.
    assert len(git_invocations) == 2
    assert git_invocations[0][0] == "git" and git_invocations[0][1] == "clone"
    # Credentials in the clone URL only.
    assert any("oauth2:glpat\x2dSUPERSECRET12345678@" in a for a in git_invocations[0])

    # Scrub step: `git -C <dest> remote set-url origin <bare-url>`.
    scrub = git_invocations[1]
    assert scrub[:3] == ["git", "-C", str(dest)]
    assert "remote" in scrub and "set-url" in scrub
    # The replacement URL must be bare — no `oauth2:` anywhere.
    bare = scrub[-1]
    assert bare == "https://gitlab.example.com/team/foo/app.git"
    assert "oauth2" not in bare
    assert "glpat-" not in bare


async def test_h2_push_branch_uses_http_extraheader_from_host(tmp_path, monkeypatch) -> None:
    """`push_branch` (post phase-0.4 hardening) passes the token via an
    env-scoped `GIT_CONFIG_*` triple — NEVER on argv, and NEVER via a
    global `-c http.extraHeader`. It targets an explicit URL + refspec
    (not the `origin` remote name), and runs with the hooks/credential-
    helper/ssh/proxy/fsmonitor neutralised so a model-written
    `.git/hooks/pre-push` in `workspace` cannot run with the PAT visible.
    """
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import RepoRef
    from d3bs.core.providers.gitlab import GitLabClient

    git_invocations: list[list[str]] = []
    git_envs: list[dict[str, str]] = []

    class _FakeProc:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def fake_subprocess_exec(*argv, **kwargs):
        git_invocations.append(list(argv))
        git_envs.append(dict(kwargs.get("env") or {}))
        return _FakeProc()

    import d3bs.core.providers.gitlab as glmod

    monkeypatch.setattr(glmod.asyncio, "create_subprocess_exec", fake_subprocess_exec)

    TOKEN = "glpat\x2dPUSH1234567890abcdef"
    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token=TOKEN),
        )
    )
    repo = RepoRef(host="gitlab.example.com", namespace="team/foo", name="app")
    await client.push_branch(repo, workspace=tmp_path, branch="d3bs/x-1")

    assert len(git_invocations) == 1
    argv = git_invocations[0]
    combined = " ".join(argv)

    # The token must NEVER appear on argv — not raw, not inside a
    # `-c http.extraHeader=...` token, nowhere.
    assert TOKEN not in combined
    assert not any(a.startswith("http.extraHeader=") for a in argv)

    # Explicit URL + explicit refspec, after `--`, not the `origin` name.
    assert "--" in argv
    dash_dash = argv.index("--")
    assert argv[dash_dash + 1] == "https://gitlab.example.com/team/foo/app.git"
    assert argv[dash_dash + 2] == "refs/heads/d3bs/x-1:refs/heads/d3bs/x-1"
    assert "origin" not in argv
    assert "-u" not in argv  # explicit-URL push can't set upstream to origin

    # Hardening flags neutralise a model-written .git/hooks/.git/config.
    assert "core.hooksPath=/dev/null" in argv
    assert "credential.helper=" in argv
    assert "core.sshCommand=" in argv
    assert "http.proxy=" in argv
    assert "core.fsmonitor=false" in argv

    assert "-C" in argv and str(tmp_path) in argv
    assert "push" in argv

    # The credential lives in the env instead, scoped to our own host.
    env = git_envs[0]
    assert env["GIT_CONFIG_COUNT"] == "1"
    assert env["GIT_CONFIG_KEY_0"] == "http.https://gitlab.example.com/.extraHeader"
    assert env["GIT_CONFIG_VALUE_0"] == f"PRIVATE-TOKEN: {TOKEN}"
    assert env["GIT_CONFIG_NOSYSTEM"] == "1"
    assert env["GIT_CONFIG_GLOBAL"] == "/dev/null"


async def test_h2_push_branch_rejects_foreign_host(tmp_path) -> None:
    """H1, applied to push: the client refuses to push to a repo whose
    host doesn't match the credentials' configured GitLab host."""
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import ProviderError, RepoRef
    from d3bs.core.providers.gitlab import GitLabClient

    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token="glpat\x2dx1234567890abcdef"),
        )
    )
    repo = RepoRef(host="attacker.example", namespace="team", name="app")
    with pytest.raises(ProviderError, match="does not match"):
        await client.push_branch(repo, workspace=tmp_path, branch="d3bs/x-1")


async def test_h2_push_branch_rejects_bad_branch(tmp_path) -> None:
    """H3: an unvalidated refspec never reaches git argv."""
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import ProviderError, RepoRef
    from d3bs.core.providers.gitlab import GitLabClient

    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token="glpat\x2dx1234567890abcdef"),
        )
    )
    repo = RepoRef(host="gitlab.example.com", namespace="team", name="app")
    with pytest.raises(ProviderError):
        await client.push_branch(repo, workspace=tmp_path, branch=":main")


async def test_h2_fetch_origin_uses_env_credential_and_checks_origin_host(
    tmp_path, monkeypatch
) -> None:
    """`fetch_origin` verifies the cache dir's existing `origin` URL host
    before attaching credentials, and attaches them via env, not argv."""
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers.gitlab import GitLabClient

    calls: list[list[str]] = []
    envs: list[dict[str, str]] = []

    class _FakeProc:
        def __init__(self, *, returncode: int = 0, stdout: bytes = b"") -> None:
            self.returncode = returncode
            self._stdout = stdout

        async def communicate(self):
            return self._stdout, b""

    async def fake_subprocess_exec(*argv, **kwargs):
        calls.append(list(argv))
        envs.append(dict(kwargs.get("env") or {}))
        if "get-url" in argv:
            return _FakeProc(stdout=b"https://gitlab.example.com/team/foo/app.git\n")
        return _FakeProc()

    import d3bs.core.providers.gitlab as glmod

    monkeypatch.setattr(glmod.asyncio, "create_subprocess_exec", fake_subprocess_exec)

    TOKEN = "glpat\x2dFETCH1234567890abcdef"
    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token=TOKEN),
        )
    )
    await client.fetch_origin(tmp_path)

    assert len(calls) == 2
    assert "get-url" in calls[0]
    fetch_argv = calls[1]
    assert TOKEN not in " ".join(fetch_argv)
    assert "core.hooksPath=/dev/null" in fetch_argv
    assert "origin" in fetch_argv

    fetch_env = envs[1]
    assert fetch_env["GIT_CONFIG_KEY_0"] == "http.https://gitlab.example.com/.extraHeader"
    assert fetch_env["GIT_CONFIG_VALUE_0"] == f"PRIVATE-TOKEN: {TOKEN}"


async def test_h2_fetch_origin_rejects_foreign_origin_host(tmp_path, monkeypatch) -> None:
    """If the cache dir's `origin` somehow points at a different host than
    our configured GitLab host, refuse to attach the credential."""
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import ProviderError
    from d3bs.core.providers.gitlab import GitLabClient

    class _FakeProc:
        returncode = 0

        async def communicate(self):
            return b"https://attacker.example/team/foo/app.git\n", b""

    async def fake_subprocess_exec(*argv, **kwargs):
        return _FakeProc()

    import d3bs.core.providers.gitlab as glmod

    monkeypatch.setattr(glmod.asyncio, "create_subprocess_exec", fake_subprocess_exec)

    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token="glpat\x2dx1234567890abcdef"),
        )
    )
    with pytest.raises(ProviderError, match="does not match"):
        await client.fetch_origin(tmp_path)


async def test_h2_clone_error_redacts_token_in_message(tmp_path, monkeypatch) -> None:
    """If clone fails, the stderr propagated to the caller must NOT contain
    the token."""
    from d3bs.core.config import AuthConfig, ProviderConfig
    from d3bs.core.providers import RepoRef
    from d3bs.core.providers.gitlab import GitLabClient

    TOKEN = "glpat\x2dFAIL1234567890abcdef"

    class _FakeProc:
        returncode = 128

        async def communicate(self):
            # stderr typically contains the URL including the token.
            return b"", f"fatal: unable to access 'https://oauth2:{TOKEN}@gitlab.example.com/x/y.git/'".encode()

    async def fake_subprocess_exec(*argv, **kwargs):
        return _FakeProc()

    import d3bs.core.providers.gitlab as glmod

    monkeypatch.setattr(glmod.asyncio, "create_subprocess_exec", fake_subprocess_exec)

    client = GitLabClient(
        ProviderConfig(
            url="https://gitlab.example.com",
            auth=AuthConfig(type="token", token=TOKEN),
        )
    )
    repo = RepoRef(host="gitlab.example.com", namespace="x", name="y")
    with pytest.raises(RuntimeError) as exc_info:
        await client.clone(repo, tmp_path / "r")
    assert TOKEN not in str(exc_info.value)
    assert "<redacted>" in str(exc_info.value)


# ===========================================================================
#  H3 — prompt_file path traversal
# ===========================================================================


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(text).lstrip())
    return path


def test_h3_absolute_prompt_file_is_rejected(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "implementer.yaml",
        """
        prompt_file: /etc/passwd
        """,
    )
    with pytest.raises(ConfigError, match="absolute paths are rejected"):
        load_agent(
            "implementer",
            parameters={
                "ticket": {"id": "X", "title": "t", "body": "", "url": None},
                "context": {
                    "acceptance_criteria": [],
                    "proposed_approach": "",
                    "relevant_files": [],
                },
                "workspace": "/workspace",
            },
            override_yaml=yml,
        )


def test_h3_dotdot_prompt_file_is_rejected(tmp_path: Path) -> None:
    # Simulate: override in tmp_path/config/, but prompt_file points to tmp_path/escaped.md
    (tmp_path / "escaped.md").write_text("pwned")
    override_dir = tmp_path / "config"
    override_dir.mkdir()
    yml = _write(
        override_dir / "implementer.yaml",
        """
        prompt_file: ../escaped.md
        """,
    )
    with pytest.raises(ConfigError, match="escapes the override directory"):
        load_agent(
            "implementer",
            parameters={
                "ticket": {"id": "X", "title": "t", "body": "", "url": None},
                "context": {
                    "acceptance_criteria": [],
                    "proposed_approach": "",
                    "relevant_files": [],
                },
                "workspace": "/workspace",
            },
            override_yaml=yml,
        )


def test_h3_symlink_escape_is_rejected(tmp_path: Path) -> None:
    """Symlink inside override dir pointing outside must be caught by
    realpath comparison."""
    (tmp_path / "secret.md").write_text("secret")
    override_dir = tmp_path / "config"
    override_dir.mkdir()
    # Symlink inside override dir that points to file above.
    (override_dir / "custom.md").symlink_to(tmp_path / "secret.md")
    yml = _write(
        override_dir / "implementer.yaml",
        """
        prompt_file: custom.md
        """,
    )
    with pytest.raises(ConfigError, match="escapes the override directory"):
        load_agent(
            "implementer",
            parameters={
                "ticket": {"id": "X", "title": "t", "body": "", "url": None},
                "context": {
                    "acceptance_criteria": [],
                    "proposed_approach": "",
                    "relevant_files": [],
                },
                "workspace": "/workspace",
            },
            override_yaml=yml,
        )


def test_h3_valid_relative_prompt_file_is_accepted(tmp_path: Path) -> None:
    """Control: a well-formed relative prompt_file inside the override dir
    still works."""
    _write(tmp_path / "prompts" / "custom.md", "Overridden prompt for {{ ticket.id }}.")
    yml = _write(
        tmp_path / "ticket_reader.yaml",
        """
        prompt_file: prompts/custom.md
        """,
    )
    spec = load_agent(
        "ticket_reader",
        parameters={
            "ticket": {
                "id": "PROJ-1",
                "title": "x",
                "body": "",
                "labels": [],
                "status": "Open",
            }
        },
        override_yaml=yml,
    )
    assert "Overridden prompt for PROJ-1." in spec.prompt


def test_h3_non_string_prompt_file_is_rejected(tmp_path: Path) -> None:
    yml = _write(
        tmp_path / "a.yaml",
        """
        prompt_file: 42
        """,
    )
    with pytest.raises(ConfigError, match="must be a string"):
        load_agent(
            "ticket_reader",
            parameters={
                "ticket": {
                    "id": "X",
                    "title": "t",
                    "body": "",
                    "labels": [],
                    "status": "O",
                }
            },
            override_yaml=yml,
        )


# ===========================================================================
#  H4 — Docker resource limits
# ===========================================================================


def test_h4_sandbox_config_has_resource_limit_defaults() -> None:
    from d3bs.core.config import SandboxConfig

    cfg = SandboxConfig()
    assert cfg.memory_limit == "2g"
    assert cfg.cpu_limit == "2"
    assert cfg.pids_limit == 512


def test_h4_docker_argv_includes_resource_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify `DockerSandbox.start()` builds an argv that passes the limits
    to `docker run`. We assert on the argv directly via a monkeypatched
    `_run_host`."""
    from d3bs.core.sandbox import ExecResult
    from d3bs.core.sandbox.docker import DockerSandbox

    captured: list[list[str]] = []

    async def fake_run_host(self, argv, timeout=60.0, check=False):
        captured.append(list(argv))
        # First call = `docker run` — return container id.
        return ExecResult(0, "cid-abc123def456\n", "")

    import d3bs.core.sandbox.docker as dsmod

    # monkeypatch.setattr saves and restores the class attribute for us —
    # a manual `del` after a direct assignment (the old pattern here) loses
    # the original method for the rest of the test session if it runs
    # before another test needs the real `_run_host`.
    monkeypatch.setattr(dsmod.DockerSandbox, "_run_host", fake_run_host)
    sb = DockerSandbox(memory_limit="1g", cpu_limit="1.5", pids_limit=256)
    import asyncio

    asyncio.run(sb.start())

    assert captured, "docker run was not invoked"
    run_argv = captured[0]
    assert "--memory" in run_argv and "1g" in run_argv
    assert "--cpus" in run_argv and "1.5" in run_argv
    assert "--pids-limit" in run_argv and "256" in run_argv


def test_h4_none_values_skip_the_corresponding_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """Callers can opt out of any limit individually (e.g. in tests)."""
    from d3bs.core.sandbox import ExecResult
    from d3bs.core.sandbox.docker import DockerSandbox

    captured: list[list[str]] = []

    async def fake_run_host(self, argv, timeout=60.0, check=False):
        captured.append(list(argv))
        return ExecResult(0, "cid-xyz\n", "")

    import d3bs.core.sandbox.docker as dsmod

    monkeypatch.setattr(dsmod.DockerSandbox, "_run_host", fake_run_host)
    sb = DockerSandbox(memory_limit=None, cpu_limit=None, pids_limit=None)
    import asyncio

    asyncio.run(sb.start())

    run_argv = captured[0]
    assert "--memory" not in run_argv
    assert "--cpus" not in run_argv
    assert "--pids-limit" not in run_argv
