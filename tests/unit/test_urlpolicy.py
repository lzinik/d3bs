"""Tests for `core.urlpolicy` — H4 (2026-09-02 review): SSRF defence for
tenant-supplied base URLs (`llm.base_url`, `embeddings.base_url`,
`github.url`, `gitlab.url`, `jira.url`).
"""

from __future__ import annotations

import pytest

from d3bs.core.urlpolicy import (
    EgressPolicy,
    OutboundURLError,
    assert_resolved_ip_allowed,
    validate_outbound_url,
)


def _resolver(mapping: dict[str, list[str]]):
    def _resolve(host: str) -> list[str]:
        if host not in mapping:
            raise OutboundURLError(f"could not resolve host {host!r}")
        return mapping[host]

    return _resolve


# ---------------------------------------------------------------------------
#  Accept/reject table
# ---------------------------------------------------------------------------


def test_public_https_accepted() -> None:
    resolver = _resolver({"api.openai.com": ["104.18.1.1"]})
    result = validate_outbound_url(
        "https://api.openai.com/v1", purpose="llm.base_url", resolver=resolver
    )
    assert result == "https://api.openai.com/v1"


def test_http_rejected_by_default() -> None:
    resolver = _resolver({"example.com": ["93.184.216.34"]})
    with pytest.raises(OutboundURLError, match="http://"):
        validate_outbound_url("http://example.com", purpose="llm.base_url", resolver=resolver)


def test_http_accepted_with_allow_http_policy() -> None:
    resolver = _resolver({"example.com": ["93.184.216.34"]})
    policy = EgressPolicy(allow_http=True)
    result = validate_outbound_url(
        "http://example.com", purpose="llm.base_url", config=policy, resolver=resolver
    )
    assert result == "http://example.com"


def test_metadata_ip_with_trailing_query_rejected() -> None:
    # H4's exact attack shape: a base URL ending in "?" so an appended
    # path gets swallowed into the query string.
    with pytest.raises(OutboundURLError):
        validate_outbound_url(
            "https://169.254.169.254/latest/meta-data/iam/security-credentials/?",
            purpose="llm.base_url",
        )


def test_metadata_ip_without_query_also_rejected() -> None:
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url("https://169.254.169.254/latest/meta-data/", purpose="llm.base_url")


def test_metadata_hostname_rejected() -> None:
    resolver = _resolver({"metadata.google.internal": ["169.254.169.254"]})
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url(
            "https://metadata.google.internal/computeMetadata/v1/",
            purpose="llm.base_url",
            resolver=resolver,
        )


def test_hostname_resolving_to_private_ip_rejected() -> None:
    resolver = _resolver({"attacker.example": ["10.0.0.5"]})
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url(
            "https://attacker.example/v1", purpose="llm.base_url", resolver=resolver
        )


def test_localhost_rejected() -> None:
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url("https://localhost:8080/v1", purpose="llm.base_url")


def test_dot_internal_suffix_rejected() -> None:
    resolver = _resolver({"jira.internal": ["8.8.8.8"]})
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url("http://jira.internal", purpose="jira.url", resolver=resolver)


def test_loopback_ip_literal_rejected_untrusted() -> None:
    with pytest.raises(OutboundURLError, match="not allowed"):
        validate_outbound_url("https://127.0.0.1:11434/v1", purpose="llm.base_url")


def test_allowlisted_host_accepted() -> None:
    policy = EgressPolicy(allow_hosts=frozenset({"jira.internal"}))
    # No resolver mapping needed — allowlisted hosts skip resolution.
    result = validate_outbound_url(
        "http://jira.internal", purpose="jira.url", config=policy
    )
    assert result == "http://jira.internal"


def test_userinfo_rejected() -> None:
    with pytest.raises(OutboundURLError, match="userinfo"):
        validate_outbound_url(
            "https://user:pass@api.example.com/v1", purpose="llm.base_url"
        )


def test_non_absolute_url_rejected() -> None:
    with pytest.raises(OutboundURLError, match="absolute"):
        validate_outbound_url("api.example.com/v1", purpose="llm.base_url")


def test_unsupported_scheme_rejected() -> None:
    with pytest.raises(OutboundURLError, match="scheme"):
        validate_outbound_url("file:///etc/passwd", purpose="llm.base_url")


def test_empty_url_rejected() -> None:
    with pytest.raises(OutboundURLError):
        validate_outbound_url("", purpose="llm.base_url")


def test_dns_failure_rejected() -> None:
    def _fail(host: str) -> list[str]:
        raise OutboundURLError("nxdomain")

    with pytest.raises(OutboundURLError):
        validate_outbound_url(
            "https://does-not-resolve.example/v1", purpose="llm.base_url", resolver=_fail
        )


# ---------------------------------------------------------------------------
#  trusted_operator_config — the Ollama / self-hosted-operator escape hatch
# ---------------------------------------------------------------------------


def test_ollama_loopback_accepted_for_operator_config() -> None:
    result = validate_outbound_url(
        "http://127.0.0.1:11434/v1",
        purpose="llm.base_url",
        trusted_operator_config=True,
    )
    assert result == "http://127.0.0.1:11434/v1"


def test_trusted_operator_config_still_rejects_structural_issues() -> None:
    # Trust relaxes scheme/address checks, never the structural ones.
    with pytest.raises(OutboundURLError, match="userinfo"):
        validate_outbound_url(
            "http://user:pass@127.0.0.1:11434/v1",
            purpose="llm.base_url",
            trusted_operator_config=True,
        )
    with pytest.raises(OutboundURLError):
        validate_outbound_url(
            "http://127.0.0.1:11434/v1?",
            purpose="llm.base_url",
            trusted_operator_config=True,
        )


# ---------------------------------------------------------------------------
#  EgressPolicy.from_env
# ---------------------------------------------------------------------------


def test_egress_policy_from_env() -> None:
    policy = EgressPolicy.from_env(
        {"D3BS_EGRESS_ALLOW_HTTP": "1", "D3BS_EGRESS_ALLOW_HOSTS": "a.example, B.example"}
    )
    assert policy.allow_http is True
    assert policy.allow_hosts == frozenset({"a.example", "b.example"})
    assert policy.host_allowed("B.EXAMPLE") is True


def test_egress_policy_from_env_defaults_closed() -> None:
    policy = EgressPolicy.from_env({})
    assert policy.allow_http is False
    assert policy.allow_hosts == frozenset()


# ---------------------------------------------------------------------------
#  assert_resolved_ip_allowed — the Phase 2 connect-time-pin seam
# ---------------------------------------------------------------------------


def test_assert_resolved_ip_allowed_rejects_private() -> None:
    with pytest.raises(OutboundURLError):
        assert_resolved_ip_allowed("attacker.example", "10.0.0.5")


def test_assert_resolved_ip_allowed_accepts_public() -> None:
    assert_resolved_ip_allowed("api.openai.com", "104.18.1.1")


def test_assert_resolved_ip_allowed_honours_allowlist() -> None:
    policy = EgressPolicy(allow_hosts=frozenset({"ollama.local"}))
    assert_resolved_ip_allowed("ollama.local", "127.0.0.1", config=policy)
