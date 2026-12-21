// Package proxyenv is where every HTTP client in this module takes its proxy
// from: HTTPS_PROXY, HTTP_PROXY and NO_PROXY (or their lower-case forms),
// read once per process. The rule is artio-ingest's docs/PROXY.md, and
// testdata/proxy-conformance.json, a copy of its test vectors that
// ci/check.sh keeps equal to artio-ingest's, is what this package passes. In
// short:
//
//   - https and wss destinations use HTTPS_PROXY, http and ws HTTP_PROXY;
//     HTTP_PROXY never carries an https destination, and ALL_PROXY is not
//     read. An empty upper-case spelling falls back to the lower-case one;
//     both set and different is refused, because tools disagree on which
//     wins.
//   - A proxy URL is http, https, socks5 or socks5h; a bare host:port is
//     http; a missing port is the scheme's default (80, 443, 1080).
//   - NO_PROXY entries: * (everything), a name (itself and its subdomains),
//     .name or *.name (subdomains only), an IP address, a CIDR, and a name or
//     address with :port, the port honoured. A name never matches an
//     IP-literal destination. A malformed entry is refused, naming the
//     variable and the entry's position, even when no proxy is set.
//   - Always direct, whatever the variables say: loopback, link-local and
//     cloud metadata addresses (169.254.0.0/16, fe80::/10, fd00:ec2::254,
//     fd00:ec2::23, metadata.google.internal) and the in-cluster Kubernetes
//     API (KUBERNETES_SERVICE_HOST, kubernetes.default, kubernetes.default.svc
//     and the names under it), however an address is written (inet_aton's
//     forms such as 2852039166 or 0251.0376.0251.0376, and the NAT64 prefix
//     64:ff9b::/96). They are host-local by definition: a proxy
//     cannot reach them, and the credentials sent to them must not travel
//     through one.
//   - A malformed proxy value is refused, naming the variable and never
//     echoing the value, instead of failing each request with an error about
//     a URL nobody can see.
//   - A proxy in use is said once per process, loudly, and recorded in the
//     run's evidence (Record). Its credentials never appear in either.
//
// TLS is unchanged by a proxy. An https destination is reached through an
// HTTP CONNECT tunnel and the handshake is end to end with the destination,
// verified against the destination's name and the client's own roots; the
// proxy carries bytes it cannot read. What a proxy does decide is which
// address each connection reaches, which is why its use is never silent.
package proxyenv

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
)

// Settings is one reading of the proxy variables.
type Settings struct {
	httpsName, httpName string // the variable each value came from
	https, http         *url.URL
	noProxy             string
	kubernetesHost      string
	bypass              []noProxyEntry
	bypassAll           bool
}

// noProxyEntry is one NO_PROXY entry: a CIDR, or an IP address, matches
// addresses; a name matches itself and its subdomains, a leading "." (or
// "*.") only its subdomains. A name never matches an address. An address or
// name with :port matches only that port.
type noProxyEntry struct {
	cidr      *net.IPNet
	ip        net.IP
	suffix    string // ".example.com"
	matchHost bool   // the name itself too, not only its subdomains
	port      string
}

// Schemes are the proxy URL schemes this runtime reaches a proxy over: Go's
// transport speaks HTTP CONNECT in clear or over TLS, and SOCKS5.
var Schemes = []string{"http", "https", "socks5", "socks5h"}

// defaultPorts are the ports a destination or proxy URL without one means.
var defaultPorts = map[string]string{
	"http": "80", "ws": "80", "https": "443", "wss": "443", "socks5": "1080", "socks5h": "1080",
}

// FromEnv reads the variables through getenv, the upper-case spelling
// first; an empty (or white-space) value is unset. Both spellings set to
// different values is refused: tools disagree on which wins, so neither is
// guessed. A malformed NO_PROXY is refused even when no proxy is set.
func FromEnv(getenv func(string) string) (*Settings, error) {
	s := &Settings{kubernetesHost: normalHost(getenv("KUBERNETES_SERVICE_HOST"))}
	var httpsRaw, httpRaw, noProxyName string
	var err error
	if s.httpsName, httpsRaw, err = pick(getenv, "HTTPS_PROXY"); err != nil {
		return nil, err
	}
	if s.httpName, httpRaw, err = pick(getenv, "HTTP_PROXY"); err != nil {
		return nil, err
	}
	if noProxyName, s.noProxy, err = pick(getenv, "NO_PROXY"); err != nil {
		return nil, err
	}
	if s.https, err = parse(s.httpsName, httpsRaw); err != nil {
		return nil, err
	}
	if s.http, err = parse(s.httpName, httpRaw); err != nil {
		return nil, err
	}
	if err := s.parseNoProxy(noProxyName); err != nil {
		return nil, err
	}
	return s, nil
}

func pick(getenv func(string) string, upper string) (name, value string, err error) {
	lower := strings.ToLower(upper)
	u := strings.TrimSpace(getenv(upper))
	l := strings.TrimSpace(getenv(lower))
	switch {
	case u != "" && l != "" && u != l:
		return upper, "", fmt.Errorf("%s and %s are both set and differ; set one of them, or both to the same value",
			upper, lower)
	case u != "":
		return upper, u, nil
	case l != "":
		return lower, l, nil
	}
	return upper, "", nil
}

// parseNoProxy reads NO_PROXY; an entry it cannot read is refused, naming
// the variable and the entry's position.
func (s *Settings) parseNoProxy(name string) error {
	if s.noProxy == "" {
		return nil
	}
	entries := strings.Split(s.noProxy, ",")
	for i, p := range entries {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if p == "*" {
			s.bypassAll = true
			continue
		}
		e, reason := parseNoProxyEntry(p)
		if reason != "" {
			return fmt.Errorf("%s entry %d of %d is not usable (%s); an entry is *, a name, .name, *.name, "+
				"an IP address or a CIDR, a name or address optionally with :port; fix or remove it",
				name, i+1, len(entries), reason)
		}
		s.bypass = append(s.bypass, e)
	}
	return nil
}

func parseNoProxyEntry(p string) (noProxyEntry, string) {
	if strings.Contains(p, "/") {
		_, n, err := net.ParseCIDR(p)
		if err != nil {
			return noProxyEntry{}, "a / that is not a CIDR (an entry is not a URL or a path)"
		}
		return noProxyEntry{cidr: n}, ""
	}
	if strings.ContainsAny(p, " \t\r\n@?#") {
		return noProxyEntry{}, "white space or a character a host name does not have"
	}
	if ip := net.ParseIP(p); ip != nil {
		return noProxyEntry{ip: ip}, ""
	}
	host, port := p, ""
	if strings.HasPrefix(p, "[") {
		if h, pt, err := net.SplitHostPort(p); err == nil {
			host, port = h, pt
		} else if strings.HasSuffix(p, "]") {
			host = p[1 : len(p)-1]
		} else {
			return noProxyEntry{}, "an unclosed ["
		}
		ip := net.ParseIP(host)
		if ip == nil || !strings.Contains(host, ":") {
			return noProxyEntry{}, "brackets around something that is not an IPv6 address"
		}
		if port != "" {
			var reason string
			if port, reason = entryPort(port); reason != "" {
				return noProxyEntry{}, reason
			}
		}
		return noProxyEntry{ip: ip, port: port}, ""
	}
	if i := strings.LastIndexByte(p, ':'); i >= 0 {
		var reason string
		host = p[:i]
		if port, reason = entryPort(p[i+1:]); reason != "" {
			return noProxyEntry{}, reason
		}
	}
	if ip := net.ParseIP(host); ip != nil {
		return noProxyEntry{ip: ip, port: port}, ""
	}
	host = strings.TrimSuffix(host, ".")
	e := noProxyEntry{port: port, matchHost: true}
	switch {
	case strings.HasPrefix(host, "*."):
		host, e.matchHost = host[2:], false
	case strings.HasPrefix(host, "."):
		host, e.matchHost = host[1:], false
	}
	if reason := nameReason(host); reason != "" {
		return noProxyEntry{}, reason
	}
	e.suffix = "." + host
	return e, ""
}

// entryPort validates a NO_PROXY port and returns it without leading zeros,
// as a destination's port is compared.
func entryPort(s string) (string, string) {
	if s == "" {
		return "", "an empty port"
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return "", "a port that is not a number"
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > 65535 {
		return "", "a port outside 1 to 65535"
	}
	return strconv.Itoa(n), ""
}

// nameReason says why name is not a host name NO_PROXY can match, or "".
func nameReason(name string) string {
	if name == "" {
		return "no host"
	}
	labels := strings.Split(name, ".")
	for _, l := range labels {
		if l == "" {
			return "an empty label"
		}
		for _, r := range l {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' {
				if r == '*' {
					return "a * that is not a leading *."
				}
				return "a character a host name does not have"
			}
		}
	}
	if last := labels[len(labels)-1]; strings.Trim(last, "0123456789") == "" {
		return "a partial IP address (use a CIDR)"
	}
	return ""
}

func (e noProxyEntry) match(host, port string, ip net.IP) bool {
	if e.port != "" && e.port != port {
		return false
	}
	switch {
	case e.cidr != nil:
		return ip != nil && e.cidr.Contains(ip)
	case e.ip != nil:
		return ip != nil && e.ip.Equal(ip)
	case ip != nil:
		return false // a name never matches an address
	}
	return strings.HasSuffix(host, e.suffix) || (e.matchHost && host == e.suffix[1:])
}

// bypassed reports whether NO_PROXY names the URL's host.
func (s *Settings) bypassed(u *url.URL) bool {
	if s.bypassAll {
		return true
	}
	host := normalHost(u.Hostname())
	ip := net.ParseIP(host)
	for _, e := range s.bypass {
		if e.match(host, portOf(u), ip) {
			return true
		}
	}
	return false
}

func portOf(u *url.URL) string {
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			return strconv.Itoa(n)
		}
		return p
	}
	return defaultPorts[strings.ToLower(u.Scheme)]
}

// parse checks one proxy value. The value itself is never quoted back: it
// may carry the proxy's password.
func parse(name, raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	refuse := func(why string) error {
		return fmt.Errorf("%s is not a valid proxy URL (scheme://host:port, scheme %s): %s",
			name, strings.Join(Schemes, ", "), why)
	}
	if strings.ContainsAny(raw, " \t\r\n") {
		return nil, refuse("it contains white space")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		if strings.Contains(raw, "://") {
			return nil, refuse("it does not parse as a URL")
		}
		// A bare host:port is http://host:port, as Go and curl read it.
		if u, err = url.Parse("http://" + raw); err != nil {
			return nil, refuse("it does not parse as a URL")
		}
	}
	supported := false
	for _, sc := range Schemes {
		supported = supported || u.Scheme == sc
	}
	if !supported {
		return nil, refuse("scheme " + strconv.Quote(u.Scheme) + " is not one this client reaches a proxy over")
	}
	if u.Hostname() == "" {
		return nil, refuse("it names no host")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return nil, refuse("the port is not a number from 1 to 65535")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, refuse("the port is empty")
	}
	if u.Path != "" && u.Path != "/" {
		return nil, refuse("a proxy URL has no path")
	}
	if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || u.Opaque != "" || strings.Contains(raw, "#") {
		return nil, refuse("a proxy URL has no query or fragment")
	}
	u.Host = strings.ToLower(u.Host)
	return u, nil
}

// Configured reports whether any proxy variable is set.
func (s *Settings) Configured() bool {
	return s != nil && (s.https != nil || s.http != nil)
}

// Proxy is an http.Transport's Proxy function: nil for a direct connection.
func (s *Settings) Proxy(req *http.Request) (*url.URL, error) {
	if s == nil || req == nil {
		return nil, nil
	}
	return s.ProxyFor(req.URL), nil
}

// ProxyFor is the proxy a request to u goes through, or nil for direct: an
// https or wss destination uses HTTPS_PROXY, an http or ws one HTTP_PROXY,
// any other scheme none.
func (s *Settings) ProxyFor(u *url.URL) *url.URL {
	if s == nil || u == nil {
		return nil
	}
	var p *url.URL
	switch strings.ToLower(u.Scheme) {
	case "https", "wss":
		p = s.https
	case "http", "ws":
		p = s.http
	}
	if p == nil || s.AlwaysDirect(u.Hostname()) || s.bypassed(u) {
		return nil
	}
	return p
}

// AlwaysDirect reports whether host is one no proxy is ever used for:
// loopback (localhost, *.localhost, 127.0.0.0/8, ::1), link-local
// (169.254.0.0/16, fe80::/10), the metadata names (metadata.google.internal,
// fd00:ec2::254, fd00:ec2::23) and the in-cluster Kubernetes API
// (KUBERNETES_SERVICE_HOST, kubernetes.default, kubernetes.default.svc and
// the names under it).
func (s *Settings) AlwaysDirect(host string) bool {
	h := normalHost(host)
	switch h {
	case "", "localhost", "metadata.google.internal", "kubernetes.default", "kubernetes.default.svc":
		return true
	}
	if strings.HasSuffix(h, ".localhost") || strings.HasPrefix(h, "kubernetes.default.svc.") {
		return true
	}
	ip := net.ParseIP(h)
	if s != nil && s.kubernetesHost != "" {
		if h == s.kubernetesHost {
			return true
		}
		if k := net.ParseIP(s.kubernetesHost); k != nil && ip != nil && k.Equal(ip) {
			return true
		}
	}
	if ip == nil {
		// 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518: not
		// an address to the URL parser, but one to a resolver that reads
		// the host as inet_aton does.
		ip = inetAton(h)
	}
	if ip == nil {
		return false
	}
	if v4 := nat64(ip); v4 != nil {
		ip = v4
	}
	return ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.Equal(awsIMDSv6) || ip.Equal(awsPodIdentityV6)
}

// nat64Prefix is the NAT64 well-known prefix, 64:ff9b::/96.
var nat64Prefix = net.ParseIP("64:ff9b::")

// nat64 is the IPv4 address an address in 64:ff9b::/96 embeds, or nil.
func nat64(ip net.IP) net.IP {
	if ip.To4() != nil || len(ip) != net.IPv6len || !ip[:12].Equal(nat64Prefix[:12]) {
		return nil
	}
	return net.IPv4(ip[12], ip[13], ip[14], ip[15])
}

// inetAton reads host as inet_aton does: one to four parts, each decimal,
// 0x hex or 0-led octal, the last filling the remaining bytes. It returns nil
// for anything else (a name).
func inetAton(host string) net.IP {
	parts := strings.Split(host, ".")
	if len(parts) > 4 {
		return nil
	}
	vals := make([]uint64, len(parts))
	for i, p := range parts {
		base, digits := 10, p
		switch {
		case len(p) > 2 && (p[:2] == "0x" || p[:2] == "0X"):
			base, digits = 16, p[2:]
		case len(p) > 1 && p[0] == '0':
			base, digits = 8, p[1:]
		}
		if digits == "" {
			return nil
		}
		v, err := strconv.ParseUint(digits, base, 32)
		if err != nil {
			return nil
		}
		vals[i] = v
	}
	var n uint64
	for i, v := range vals[:len(vals)-1] {
		if v > 0xff {
			return nil
		}
		n |= v << (8 * (3 - i))
	}
	last := vals[len(vals)-1]
	if last >= 1<<(8*(5-len(vals))) {
		return nil
	}
	n |= last
	// Through the dotted text: no narrowing conversion of n.
	return net.ParseIP(fmt.Sprintf("%d.%d.%d.%d", n>>24, n>>16&0xff, n>>8&0xff, n&0xff))
}

var (
	awsIMDSv6        = net.ParseIP("fd00:ec2::254")
	awsPodIdentityV6 = net.ParseIP("fd00:ec2::23")
)

func normalHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	h = strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
	if i := strings.IndexByte(h, '%'); i >= 0 { // fe80::1%eth0
		h = h[:i]
	}
	return strings.TrimSuffix(h, ".")
}

// Record is what a run's evidence carries: the proxy as scheme://host:port
// with any credentials replaced by REDACTED, both as "https:<a> http:<b>"
// when HTTPS_PROXY and HTTP_PROXY differ, or nil when there is none.
func (s *Settings) Record() *string {
	if s == nil || (s.https == nil && s.http == nil) {
		return nil
	}
	var v string
	switch hs, h := Redacted(s.https), Redacted(s.http); {
	case s.http == nil || hs == h:
		v = hs
	case s.https == nil:
		v = h
	default:
		v = "https:" + hs + " http:" + h
	}
	return &v
}

// Canonical is scheme://host:port of a proxy URL, credentials left out and
// the scheme's default port written.
func Canonical(u *url.URL) string {
	if u == nil {
		return ""
	}
	return u.Scheme + "://" + hostPort(u)
}

func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = defaultPorts[u.Scheme]
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// Redacted is a proxy URL fit for a log line or a record: scheme, host and
// port, with any credentials shown only as REDACTED.
func Redacted(u *url.URL) string {
	if u == nil {
		return ""
	}
	creds := ""
	if u.User != nil {
		creds = "REDACTED@"
	}
	return u.Scheme + "://" + creds + hostPort(u)
}

// Warning is the once-per-process statement of a proxy in use, or "" when
// none is configured.
func (s *Settings) Warning() string {
	if !s.Configured() {
		return ""
	}
	var via []string
	if s.https != nil {
		via = append(via, fmt.Sprintf("https:// through %s (%s)", Redacted(s.https), s.httpsName))
	}
	if s.http != nil {
		via = append(via, fmt.Sprintf("http:// through %s (%s)", Redacted(s.http), s.httpName))
	}
	noProxy := s.noProxy
	if noProxy == "" {
		noProxy = "(unset)"
	}
	return "WARNING: outbound HTTP goes through a proxy: " + strings.Join(via, "; ") +
		"; NO_PROXY=" + noProxy + ". The proxy chooses the address each proxied connection reaches; " +
		"TLS is still end to end and verified against the destination's name, never the proxy's. " +
		"Always direct: loopback, link-local and metadata addresses, and the in-cluster Kubernetes API."
}

var (
	processMu       sync.Mutex
	processLoaded   bool
	processSettings *Settings
	processErr      error
	warnOnce        sync.Once
)

// Process is this process's reading of the environment, made once.
func Process() (*Settings, error) {
	processMu.Lock()
	defer processMu.Unlock()
	if !processLoaded {
		processSettings, processErr = FromEnv(os.Getenv)
		processLoaded = true
	}
	return processSettings, processErr
}

// SetProcess replaces the process's settings and returns what restores the
// previous ones. For tests, which cannot change the environment once it has
// been read.
func SetProcess(s *Settings) (restore func()) {
	processMu.Lock()
	defer processMu.Unlock()
	loaded, settings, err := processLoaded, processSettings, processErr
	processLoaded, processSettings, processErr = true, s, nil
	return func() {
		processMu.Lock()
		defer processMu.Unlock()
		processLoaded, processSettings, processErr = loaded, settings, err
	}
}

// Proxy is the process-wide Proxy function every hand-built http.Transport
// in this module sets. A malformed proxy variable fails the request, naming
// the variable; Startup refuses it before any request is made.
func Proxy(req *http.Request) (*url.URL, error) {
	s, err := Process()
	if err != nil {
		return nil, err
	}
	return s.Proxy(req)
}

// Record is the process's proxy for a run's evidence; nil when there is none
// or the variables did not parse (Startup refuses that).
func Record() *string {
	s, err := Process()
	if err != nil {
		return nil
	}
	return s.Record()
}

// Transport is http.DefaultTransport's settings with this package's Proxy.
func Transport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = Proxy
	return tr
}

// Startup reads the variables, refuses malformed ones, writes the warning to
// w once per process when a proxy is configured, and makes Proxy the
// default transport's, so a library client built on http.DefaultTransport or
// http.DefaultClient follows the same rules. Call it first thing in main.
func Startup(w io.Writer) (*Settings, error) {
	s, err := Process()
	if err != nil {
		return nil, err
	}
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		dt.Proxy = Proxy
	}
	warnOnce.Do(func() {
		if msg := s.Warning(); msg != "" {
			fmt.Fprintln(w, msg)
		}
	})
	return s, nil
}
