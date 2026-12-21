"""Outbound proxies for the local API's HTTP(S) clients (remotes.py: the git
providers' APIs).

Every HTTPS client here honours HTTPS_PROXY, HTTP_PROXY and NO_PROXY (or their
lower-case forms). An https destination is reached through an HTTP CONNECT tunnel; TLS
runs end to end inside it and the certificate is verified against the
destination's name, never the proxy's.

The rule is artio-ingest's docs/PROXY.md, and its docs/proxy-conformance.json
is the rule as test vectors. testdata/proxy-conformance.json is this
repository's copy (ci/check.sh keeps it equal to artio-ingest's), and this
module passes it (test_proxy_conformance.py), as internal/proxyenv (Go) and
the reveal jar's ProxyEnv (Scala) do. This file is a copy of
artio-ingest-api's egressproxy.py. In short:

- https destinations use HTTPS_PROXY, http ones HTTP_PROXY; HTTP_PROXY never
  carries an https destination. An empty upper-case spelling falls back to
  the lower-case one; both set and different is refused.
- The proxy is reached over http:// only: Python's HTTP clients speak to a
  proxy in clear and cannot speak SOCKS, so an https:// or socks5:// proxy is
  refused at startup rather than half used. A bare host:port is http; a
  missing port is 80.
- NO_PROXY entries: * (everything), a name (itself and its subdomains), .name
  or *.name (subdomains only), an IP address, a CIDR, and a name or address
  with :port, the port honoured. A name never matches an IP-literal
  destination. A malformed entry is refused.
- Always direct, whatever the variables say, because they are host-local by
  definition (a proxy cannot reach them, and a token must not be handed to
  one on their behalf): loopback (localhost, *.localhost, 127.0.0.0/8, ::1),
  link-local addresses (169.254.0.0/16, fe80::/10, where cloud instance
  metadata lives) with the metadata names metadata.google.internal,
  fd00:ec2::254 and fd00:ec2::23, and the in-cluster Kubernetes API
  (KUBERNETES_SERVICE_HOST, kubernetes.default, kubernetes.default.svc and
  the names under it). An address counts however it is written: inet_aton's
  forms (2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518) and the
  NAT64 prefix 64:ff9b::/96.

A variable that is not usable is refused, naming the variable and never
echoing the value (it may hold a password). A proxy in use is announced on
stderr once per process, its credentials redacted.
"""
from __future__ import annotations

import ipaddress
import os
import re
import sys
import threading
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Mapping, Optional

ALWAYS_DIRECT_HOSTS = ("loopback, link-local and cloud metadata (169.254.0.0/16, fe80::/10, "
                       "metadata.google.internal, fd00:ec2::254, fd00:ec2::23), the in-cluster Kubernetes API")

# The proxy URL schemes this runtime reaches a proxy over.
PROXY_SCHEMES = ("http",)

_DEFAULT_PORTS = {"http": 80, "ws": 80, "https": 443, "wss": 443, "socks5": 1080, "socks5h": 1080}
_ALWAYS_DIRECT_NAMES = frozenset({
    "localhost", "metadata.google.internal", "kubernetes.default", "kubernetes.default.svc",
})
_METADATA_IPS = (ipaddress.ip_address("fd00:ec2::254"), ipaddress.ip_address("fd00:ec2::23"))
_LABEL = re.compile(r"[a-z0-9_-]+")
_DIGITS = re.compile(r"[0-9]+")


class ProxyConfigError(ValueError):
    """A proxy variable that is not usable. The message names the variable,
    never its value."""


@dataclass(frozen=True)
class _Matcher:
    network: Optional[ipaddress._BaseNetwork] = None
    suffix: str = ""
    match_host: bool = False
    port: str = ""

    def matches(self, host: str, port: str, ip) -> bool:
        if self.port and self.port != port:
            return False
        if self.network is not None:
            return ip is not None and ip in self.network
        if ip is not None:
            return False  # a name never matches an address
        return host.endswith(self.suffix) or (self.match_host and host == self.suffix[1:])


@dataclass(frozen=True)
class ProxyConfig:
    https: Optional[str] = None
    http: Optional[str] = None
    no_proxy_raw: str = ""
    no_proxy_all: bool = False
    no_proxy: tuple = field(default_factory=tuple)
    k8s_host: str = ""

    def redacted(self) -> Optional[str]:
        """The proxy as a record shows it: scheme, host and port (the default
        written), credentials replaced by REDACTED; None when no proxy is set."""
        hs = _redact(self.https) if self.https else None
        h = _redact(self.http) if self.http else None
        if hs and h and hs != h:
            return f"https:{hs} http:{h}"
        return hs or h

    def always_direct(self, host: str) -> bool:
        host = _norm_host(host)
        if (host in _ALWAYS_DIRECT_NAMES or host.endswith(".localhost")
                or host.startswith("kubernetes.default.svc.")):
            return True
        ip = _ip(host)
        if self.k8s_host:
            if host == self.k8s_host:
                return True
            k = _ip(self.k8s_host)
            if k is not None and ip is not None and k == ip:
                return True
        if ip is None:
            # 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518: not
            # an address to the URL parser, but one to a resolver that reads
            # the host as inet_aton does.
            ip = _inet_aton(host)
        if ip is not None and ip.version == 6 and ip in _NAT64:
            ip = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        return ip is not None and (ip.is_loopback or ip.is_link_local or ip in _METADATA_IPS)

    def bypassed(self, host: str, port: str) -> bool:
        if self.no_proxy_all:
            return True
        host = _norm_host(host)
        ip = _ip(host)
        return any(m.matches(host, port, ip) for m in self.no_proxy)

    def proxy_for(self, url: str) -> Optional[str]:
        """The proxy URL a request to url goes through, or None for direct."""
        u = urllib.parse.urlsplit(url)
        scheme = u.scheme.lower()
        proxy = self.https if scheme in ("https", "wss") else self.http if scheme in ("http", "ws") else None
        if proxy is None or not u.hostname:
            return None
        try:
            port = str(u.port or _DEFAULT_PORTS[scheme])
        except ValueError:
            return None
        if self.always_direct(u.hostname) or self.bypassed(u.hostname, port):
            return None
        return proxy


def _norm_host(h: str) -> str:
    return h.strip().strip("[]").lower().rstrip(".")


def _ip(host: str):
    """The address host names, IPv4-mapped IPv6 as its IPv4 address and any
    zone dropped; None for a name."""
    try:
        ip = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


_NAT64 = ipaddress.ip_network("64:ff9b::/96")
_ATON_PART = re.compile(r"0[xX][0-9a-fA-F]+|0[0-7]*|[1-9][0-9]*")


def _inet_aton(host: str):
    """host as inet_aton reads it: one to four parts, each decimal, 0x hex or
    0-led octal, the last filling the remaining bytes; None for a name."""
    parts = host.split(".")
    if not 1 <= len(parts) <= 4 or not all(_ATON_PART.fullmatch(p) for p in parts):
        return None
    vals = [int(p, 16) if p[:2] in ("0x", "0X") else int(p, 8) if p.startswith("0") else int(p) for p in parts]
    if any(v > 0xFF for v in vals[:-1]) or vals[-1] >= 1 << (8 * (5 - len(vals))):
        return None
    n = 0
    for i, v in enumerate(vals[:-1]):
        n |= v << (8 * (3 - i))
    return ipaddress.IPv4Address(n | vals[-1])


def canonical(proxy: str) -> str:
    """scheme://host:port of a proxy URL, credentials left out and the
    scheme's default port written."""
    u = urllib.parse.urlsplit(proxy)
    host = u.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    return f"{u.scheme}://{host}:{u.port or _DEFAULT_PORTS.get(u.scheme, '')}"


def _redact(proxy: str) -> str:
    u = urllib.parse.urlsplit(proxy)
    c = canonical(proxy)
    if u.username or u.password:
        return c.replace("://", "://REDACTED@", 1)
    return c


def _getenv(env: Mapping[str, str], upper: str) -> tuple[str, str]:
    """One variable, the upper-case spelling first; an empty one is unset.
    Both spellings set to different values is refused: tools disagree on
    which wins, so neither is guessed."""
    lower = upper.lower()
    u = (env.get(upper) or "").strip()
    v = (env.get(lower) or "").strip()
    if u and v and u != v:
        raise ProxyConfigError(f"{upper} and {lower} are both set and differ; set one of them, "
                               "or both to the same value")
    if u:
        return upper, u
    if v:
        return lower, v
    return upper, ""


def _proxy_var(env: Mapping[str, str], upper: str) -> Optional[str]:
    name, raw = _getenv(env, upper)
    if not raw:
        return None
    reason = _unusable(raw)
    if reason:
        raise ProxyConfigError(
            f"{name} is not a usable proxy URL ({reason}); set it to http://host:port "
            "(with credentials, http://user:password@host:port) or unset it")
    u = urllib.parse.urlsplit(raw if "://" in raw else "http://" + raw)
    netloc = u.netloc
    at = netloc.rfind("@")
    netloc = netloc[:at + 1] + netloc[at + 1:].lower()
    return urllib.parse.urlunsplit((u.scheme.lower(), netloc, u.path, "", ""))


def _unusable(raw: str) -> str:
    if any(c.isspace() for c in raw):
        return "it contains white space"
    candidate = raw if "://" in raw else "http://" + raw
    try:
        u = urllib.parse.urlsplit(candidate)
        port = u.port
    except ValueError:
        return "it does not parse as a URL, or its port is not a number from 1 to 65535"
    if u.scheme.lower() not in PROXY_SCHEMES:
        return (f"scheme {u.scheme.lower()!r} is not one this client reaches a proxy over "
                f"({', '.join(PROXY_SCHEMES)}): Python's HTTP clients speak to a proxy in clear, "
                "with TLS to the destination inside the tunnel")
    if not u.hostname:
        return "it names no host"
    if port is not None and not 1 <= port <= 65535:
        return "the port is not a number from 1 to 65535"
    if u.netloc.endswith(":"):
        return "the port is empty"
    if u.path not in ("", "/"):
        return "a proxy URL has no path"
    if u.query or u.fragment or "?" in candidate or "#" in candidate:
        return "a proxy URL has no query or fragment"
    return ""


def _entry_port(s: str) -> tuple[str, str]:
    if not s:
        return "", "an empty port"
    if not _DIGITS.fullmatch(s):
        return "", "a port that is not a number"
    n = int(s)
    if not 1 <= n <= 65535:
        return "", "a port outside 1 to 65535"
    return str(n), ""


def _name_reason(name: str) -> str:
    if not name:
        return "no host"
    labels = name.split(".")
    for label in labels:
        if not label:
            return "an empty label"
        if not _LABEL.fullmatch(label):
            return "a * that is not a leading *." if "*" in label else "a character a host name does not have"
    if _DIGITS.fullmatch(labels[-1]):
        return "a partial IP address (use a CIDR)"
    return ""


def _parse_entry(p: str) -> tuple[Optional[_Matcher], str]:
    if "/" in p:
        try:
            return _Matcher(network=ipaddress.ip_network(p, strict=False)), ""
        except ValueError:
            return None, "a / that is not a CIDR (an entry is not a URL or a path)"
    if any(c.isspace() or c in "@?#" for c in p):
        return None, "white space or a character a host name does not have"
    ip = _ip(p)
    if ip is not None:
        return _Matcher(network=ipaddress.ip_network(ip)), ""
    host, port = p, ""
    if p.startswith("["):
        close = p.find("]")
        if close < 0:
            return None, "an unclosed ["
        host, rest = p[1:close], p[close + 1:]
        if rest:
            if not rest.startswith(":"):
                return None, "brackets around something that is not an IPv6 address"
            port, reason = _entry_port(rest[1:])
            if reason:
                return None, reason
        ip = _ip(host)
        if ip is None or ip.version != 6 or "%" in host:
            return None, "brackets around something that is not an IPv6 address"
        return _Matcher(network=ipaddress.ip_network(ip), port=port), ""
    if ":" in p:
        host, _, raw_port = p.rpartition(":")
        port, reason = _entry_port(raw_port)
        if reason:
            return None, reason
    ip = _ip(host)
    if ip is not None:
        return _Matcher(network=ipaddress.ip_network(ip), port=port), ""
    if host.endswith("."):
        host = host[:-1]
    match_host = True
    if host.startswith("*."):
        host, match_host = host[2:], False
    elif host.startswith("."):
        host, match_host = host[1:], False
    reason = _name_reason(host)
    if reason:
        return None, reason
    return _Matcher(suffix="." + host, match_host=match_host, port=port), ""


def _parse_no_proxy(name: str, raw: str) -> tuple[bool, tuple]:
    every, matchers = False, []
    if not raw:
        return every, ()
    entries = raw.split(",")
    for i, part in enumerate(entries):
        p = part.strip().lower()
        if not p:
            continue
        if p == "*":
            every = True
            continue
        m, reason = _parse_entry(p)
        if m is None:
            raise ProxyConfigError(
                f"{name} entry {i + 1} of {len(entries)} is not usable ({reason}); an entry is *, a name, "
                ".name, *.name, an IP address or a CIDR, a name or address optionally with :port; "
                "fix or remove it")
        matchers.append(m)
    return every, tuple(matchers)


def load(environ: Optional[Mapping[str, str]] = None) -> ProxyConfig:
    """The proxy configuration from the environment. Raises ProxyConfigError
    for a variable that is not usable."""
    env = os.environ if environ is None else environ
    https = _proxy_var(env, "HTTPS_PROXY")
    http = _proxy_var(env, "HTTP_PROXY")
    name, raw = _getenv(env, "NO_PROXY")
    every, matchers = _parse_no_proxy(name, raw)
    return ProxyConfig(https=https, http=http, no_proxy_raw=raw, no_proxy_all=every,
                       no_proxy=matchers, k8s_host=_norm_host(env.get("KUBERNETES_SERVICE_HOST") or ""))


_announced = False
_announce_lock = threading.Lock()


def warning(cfg: ProxyConfig) -> str:
    return (f"artio-etl local API: WARNING: outbound HTTPS goes through the proxy {cfg.redacted()} "
            f"(NO_PROXY: {cfg.no_proxy_raw or 'unset'}); the address actually connected to is chosen "
            f"by the proxy and cannot be checked here. TLS is verified against each destination. "
            f"Always direct: {ALWAYS_DIRECT_HOSTS}.")


def _announce(cfg: ProxyConfig, stream=None) -> None:
    global _announced
    if cfg.redacted() is None:
        return
    with _announce_lock:
        if _announced:
            return
        _announced = True
    print(warning(cfg), file=stream or sys.stderr, flush=True)


def startup(environ: Optional[Mapping[str, str]] = None, stream=None) -> Optional[str]:
    """Read the proxy variables, refuse a malformed one (ProxyConfigError),
    announce a proxy in use once per process, and return it redacted for a
    record (None when there is none)."""
    cfg = load(environ)
    _announce(cfg, stream)
    return cfg.redacted()


def proxy_for(url: str, environ: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """The proxy a request to url goes through now, or None for direct."""
    cfg = load(environ)
    _announce(cfg)
    return cfg.proxy_for(url)


class ProxyHandler(urllib.request.ProxyHandler):
    """urllib's ProxyHandler with the environment read as above: the
    always-direct hosts and NO_PROXY go direct, a malformed variable is
    refused. Given to build_opener, it replaces the default handler."""

    def __init__(self, environ: Optional[Mapping[str, str]] = None) -> None:
        self._cfg = load(environ)
        _announce(self._cfg)
        proxies = {}
        if self._cfg.https:
            proxies["https"] = self._cfg.https
        if self._cfg.http:
            proxies["http"] = self._cfg.http
        super().__init__(proxies)

    def proxy_open(self, req, proxy, type):  # noqa: A002 - urllib's signature
        if self._cfg.proxy_for(req.full_url) is None:
            return None
        return super().proxy_open(req, proxy, type)


def opener(*handlers, environ: Optional[Mapping[str, str]] = None):
    """build_opener with ProxyHandler in place of urllib's default."""
    return urllib.request.build_opener(ProxyHandler(environ), *handlers)
