"""Outbound URL policy — SSRF defence for every base URL a tenant (or an
operator) can point d3bs at: ``llm.base_url``, ``embeddings.base_url``,
``github.url``, ``gitlab.url``, ``jira.url``.

H4 (2026-09-02 review): tenant-supplied base URLs were stored with no
validation and used unvalidated by the API pod itself (the builder
endpoints call ``{base_url}/chat/completions`` and ``/embeddings``
directly), giving any tenant an SSRF primitive against the pod's own
network — including cloud metadata endpoints — plus a 300-byte leak of
the upstream response body in the resulting error. This module is the
single choke point both the write path (``PUT /api/connectors``,
``d3bs tenant cred-set``) and the construction path (``build_driver``,
the embeddings client) validate through.

Two trust tiers
----------------
Every call site is either operator-controlled (a value the person
running the process typed into their own config file, environment, or
self-hosted ``d3bs web`` keyring — they already have host access, so a
loopback/private destination is not a privilege escalation) or
tenant-controlled (a value that reached the process over the hosted
API on behalf of a tenant who does NOT have host access — loopback or
an internal address there IS an escalation, the SSRF this module
exists to close).

``trusted_operator_config=True`` marks the former. It is never the
default, and nothing in this module infers it from the URL itself —
callers assert it explicitly, and must justify why the value did not
originate from tenant input. The alternative, non-code escape hatches
(``D3BS_EGRESS_ALLOW_HTTP`` / ``D3BS_EGRESS_ALLOW_HOSTS``) are
deployment-level environment variables that only the person who starts
the process can set — a tenant cannot influence them through any API
— so they are safe to honour unconditionally regardless of the trust
tier of the URL itself.

DNS rebinding
--------------
This module resolves the hostname once, at validate time, and rejects
if the *resolved* address is disallowed. Between that check and the
actual outbound HTTP request, DNS could be made to answer differently
(classic TOCTOU / rebinding). Closing that gap needs a connect-time IP
pin (resolve once, pass the literal IP to the HTTP client, verify the
TLS name separately) — that is Phase 2 work, tracked separately.
``assert_resolved_ip_allowed`` below is the seam that pin will call.
Running this same check at BOTH write time (``PUT /api/connectors``)
and construction time (``build_driver`` et al.) does narrow the window
today: a rebinding attack has to land its malicious answer inside the
gap between construction and the first request, not at any point in
the credential's lifetime.
"""

from __future__ import annotations

import ipaddress
import os
import socket
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from urllib.parse import urlsplit, urlunsplit

__all__ = [
    "OutboundURLError",
    "EgressPolicy",
    "Resolver",
    "validate_outbound_url",
    "assert_resolved_ip_allowed",
]


class OutboundURLError(ValueError):
    """A URL failed the outbound policy.

    The message is written to be safe to return to the party that
    supplied the URL (a tenant, via a 422 response) — it names the
    *category* of rejection, never upstream response bodies, resolved
    IPs, or other data an attacker could use to map the internal
    network.
    """


#: hostname -> list of resolved IP address strings (as returned by
#: ``socket.getaddrinfo``). Injectable so tests don't need real DNS.
Resolver = Callable[[str], list[str]]

#: Exact-match hostnames/IPs that are always denied unless explicitly
#: allowlisted — cloud metadata endpoints. 169.254.169.254 is also
#: caught by the link-local range check below; kept here too so the
#: rejection reason is specific in logs.
_METADATA_HOSTS = frozenset(
    {
        "169.254.169.254",
        "metadata.google.internal",
        "100.100.100.200",  # Alibaba Cloud metadata — not in any RFC1918/link-local range
    }
)

#: Exact hostnames and suffixes treated as loopback/internal by name,
#: independent of whatever they resolve to.
_BLOCKED_HOST_NAMES = frozenset({"localhost"})
_BLOCKED_HOST_SUFFIXES = (".localhost", ".internal")

#: Denied IP networks, spelled out explicitly (in addition to relying
#: on ``ipaddress``'s own is_private/is_link_local/etc. flags below —
#: belt and braces, and it makes the rule auditable against the spec).
_DENIED_V4_NETS = tuple(
    ipaddress.ip_network(n)
    for n in ("127.0.0.0/8", "169.254.0.0/16", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)
_DENIED_V6_NETS = tuple(
    ipaddress.ip_network(n) for n in ("::1/128", "fe80::/10", "fc00::/7")
)


def _default_resolver(host: str) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, None)
    except OSError as exc:
        raise OutboundURLError(f"could not resolve host {host!r}") from exc
    return [str(info[4][0]) for info in infos]


def _is_denied_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if str(ip) in _METADATA_HOSTS:
        return True
    nets = _DENIED_V4_NETS if ip.version == 4 else _DENIED_V6_NETS
    if any(ip in net for net in nets):
        return True
    # Belt and braces: stdlib's own classification catches anything the
    # explicit ranges above missed (e.g. IPv4-mapped IPv6 loopback,
    # documentation ranges, benchmarking ranges).
    return bool(
        ip.is_loopback
        or ip.is_link_local
        or ip.is_private
        or ip.is_multicast
        or ip.is_unspecified
        or ip.is_reserved
    )


def _host_name_blocked(host: str) -> bool:
    h = host.lower().rstrip(".")
    if h in _BLOCKED_HOST_NAMES or h in _METADATA_HOSTS:
        return True
    return any(h.endswith(suf) for suf in _BLOCKED_HOST_SUFFIXES)


def _parse_bool_env(raw: str | None) -> bool:
    return (raw or "").strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class EgressPolicy:
    """Deployment-level egress knobs — set by whoever starts the
    process (an env var a tenant cannot influence), never per-request.

    ``allow_http``: ``D3BS_EGRESS_ALLOW_HTTP=1`` — lets ``http://``
    URLs through the scheme gate. Named for its one real use case
    (a local Ollama endpoint in dev / self-hosted mode); it does NOT
    by itself unblock loopback/private addresses — see ``allow_hosts``.

    ``allow_hosts``: ``D3BS_EGRESS_ALLOW_HOSTS`` — comma-separated
    hostnames or IP literals that skip BOTH the scheme gate and the
    private/loopback/metadata address checks entirely. This is the
    actual "make my local Ollama work" knob:
    ``D3BS_EGRESS_ALLOW_HOSTS=127.0.0.1,localhost``.
    """

    allow_http: bool = False
    allow_hosts: frozenset[str] = field(default_factory=frozenset)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> EgressPolicy:
        e = env if env is not None else os.environ
        hosts_raw = e.get("D3BS_EGRESS_ALLOW_HOSTS", "")
        hosts = frozenset(h.strip().lower() for h in hosts_raw.split(",") if h.strip())
        return cls(allow_http=_parse_bool_env(e.get("D3BS_EGRESS_ALLOW_HTTP")), allow_hosts=hosts)

    def host_allowed(self, host: str) -> bool:
        return host.lower().rstrip(".") in self.allow_hosts


def validate_outbound_url(
    url: str,
    *,
    purpose: str,
    config: EgressPolicy | None = None,
    trusted_operator_config: bool = False,
    resolver: Resolver = _default_resolver,
) -> str:
    """Validate ``url`` as a base URL d3bs (or a worker acting for a
    tenant) will make outbound requests against. Returns the
    normalised URL on success; raises :class:`OutboundURLError`
    (tenant-safe message) on rejection.

    ``purpose`` is a short label (e.g. ``"llm.base_url"``) used only in
    logging/error text for the caller's own diagnostics — it is not
    interpreted here.

    ``trusted_operator_config=True`` relaxes the scheme and address
    checks (an operator-authored value — see module docstring); it
    never relaxes the structural checks (absolute URL, no userinfo, no
    query/fragment) since those catch mistakes as much as attacks.
    """
    # Read fresh on every call (not cached at import/module-load time) so
    # a deployment's D3BS_EGRESS_* env vars — and a test's monkeypatch of
    # them — take effect immediately, with no process restart needed.
    policy = config if config is not None else EgressPolicy.from_env()

    if not isinstance(url, str) or not url.strip():
        raise OutboundURLError(f"{purpose}: URL must be a non-empty string")
    raw = url.strip()

    # H4: a base URL ending in "?" (or containing "#") lets a caller who
    # string-concatenates a path onto it (``f"{base_url}/chat/completions"``)
    # have that path swallowed into the query/fragment instead of the
    # path — redirecting the request back to whatever the base URL
    # itself pointed at (e.g. a cloud metadata credentials listing).
    # Reject outright rather than silently stripping: a stray "?" on a
    # value someone is *configuring as a base URL* is never intentional.
    if "?" in raw or "#" in raw:
        raise OutboundURLError(
            f"{purpose}: URL must not contain a query string or fragment"
        )

    parsed = urlsplit(raw)
    if not parsed.scheme or not parsed.netloc:
        raise OutboundURLError(f"{purpose}: URL must be absolute (scheme://host)")
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise OutboundURLError(f"{purpose}: URL scheme must be http or https")

    if parsed.username is not None or parsed.password is not None:
        raise OutboundURLError(f"{purpose}: URL must not contain userinfo (user:pass@)")

    host = parsed.hostname
    if not host:
        raise OutboundURLError(f"{purpose}: URL must have a host")

    allowlisted = policy.host_allowed(host)

    if scheme == "http" and not (
        allowlisted or policy.allow_http or trusted_operator_config
    ):
        raise OutboundURLError(
            f"{purpose}: http:// is not allowed (set D3BS_EGRESS_ALLOW_HTTP=1 "
            "for local/dev endpoints, or allowlist the host via "
            "D3BS_EGRESS_ALLOW_HOSTS)"
        )

    if not (allowlisted or trusted_operator_config):
        if _host_name_blocked(host):
            raise OutboundURLError(f"{purpose}: host is not allowed")

        # Literal IP in the URL, or a resolved name — either way every
        # address the name resolves to must clear the check (a name
        # with mixed public/private A records is rejected wholesale;
        # partial trust is not a thing here).
        try:
            literal = ipaddress.ip_address(host)
        except ValueError:
            literal = None
        addrs: Iterable[str]
        if literal is not None:
            addrs = [str(literal)]
        else:
            addrs = resolver(host)
            if not addrs:
                raise OutboundURLError(f"{purpose}: host did not resolve to any address")
        for addr in addrs:
            try:
                ip = ipaddress.ip_address(addr)
            except ValueError:
                raise OutboundURLError(f"{purpose}: host resolved to an unparseable address") from None
            if _is_denied_ip(ip):
                raise OutboundURLError(f"{purpose}: host is not allowed")

    normalised_path = parsed.path or ""
    return urlunsplit((scheme, parsed.netloc, normalised_path, "", ""))


def assert_resolved_ip_allowed(
    host: str, ip: str, *, config: EgressPolicy | None = None
) -> None:
    """Standalone IP-range check for a (host, resolved-IP) pair.

    Not called anywhere in Phase 1 — it is the seam Phase 2's
    connect-time IP pin (resolve once, pin the literal IP into the
    HTTP transport, verify TLS against the original hostname) will
    call right before opening the connection, closing the DNS-rebinding
    TOCTOU gap ``validate_outbound_url`` alone cannot close. Kept here,
    next to the range tables it shares with ``validate_outbound_url``,
    so the two never drift apart.
    """
    # Read fresh on every call (not cached at import/module-load time) so
    # a deployment's D3BS_EGRESS_* env vars — and a test's monkeypatch of
    # them — take effect immediately, with no process restart needed.
    policy = config if config is not None else EgressPolicy.from_env()
    if policy.host_allowed(host):
        return
    try:
        parsed_ip = ipaddress.ip_address(ip)
    except ValueError as exc:
        raise OutboundURLError(f"unparseable resolved address for {host!r}") from exc
    if _is_denied_ip(parsed_ip):
        raise OutboundURLError(f"resolved address for {host!r} is not allowed")
