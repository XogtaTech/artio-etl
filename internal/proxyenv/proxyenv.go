// Package proxyenv is where every HTTP client in this module takes its proxy
// from: HTTPS_PROXY, HTTP_PROXY and NO_PROXY (or their lower-case forms),
// read once per process with the rules of Go's own http.ProxyFromEnvironment
// (HTTPS_PROXY for https, HTTP_PROXY for http; NO_PROXY entries are host
// names matching themselves and their subdomains, ".name" for subdomains
// only, an optional :port, IP addresses, CIDR ranges, or "*"), plus three
// things that function does not do.
//
//   - A malformed proxy value is refused, naming the variable, instead of
//     failing each request with an error about a URL nobody can see.
//   - Some destinations are always reached directly, whatever the variables
//     say: loopback, link-local and cloud metadata addresses (169.254.0.0/16,
//     fe80::/10, fd00:ec2::254, fd00:ec2::23, metadata.google.internal) and
//     the in-cluster Kubernetes API (KUBERNETES_SERVICE_HOST). They are
//     host-local by definition: a proxy cannot reach them, and the
//     credentials sent to them must not travel through one.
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

// noProxyEntry is one NO_PROXY entry.
type noProxyEntry struct {
	cidr   *net.IPNet
	ip     net.IP
	domain string // "foo.com" or ".foo.com" (subdomains only)
	port   string
}

// FromEnv reads the variables through getenv. The upper-case name wins over
// the lower-case one, as in Go's own reader.
func FromEnv(getenv func(string) string) (*Settings, error) {
	pick := func(upper string) (string, string) {
		if v := getenv(upper); v != "" {
			return upper, v
		}
		lower := strings.ToLower(upper)
		return lower, getenv(lower)
	}
	s := &Settings{kubernetesHost: normalHost(getenv("KUBERNETES_SERVICE_HOST"))}
	var httpsRaw, httpRaw string
	s.httpsName, httpsRaw = pick("HTTPS_PROXY")
	s.httpName, httpRaw = pick("HTTP_PROXY")
	_, s.noProxy = pick("NO_PROXY")
	var err error
	if s.https, err = parse(s.httpsName, httpsRaw); err != nil {
		return nil, err
	}
	if s.http, err = parse(s.httpName, httpRaw); err != nil {
		return nil, err
	}
	s.parseNoProxy()
	return s, nil
}

// parseNoProxy reads NO_PROXY as Go does, best effort: an entry it cannot
// read is skipped.
func (s *Settings) parseNoProxy() {
	for _, p := range strings.Split(s.noProxy, ",") {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if p == "*" {
			s.bypassAll = true
			return
		}
		if _, cidr, err := net.ParseCIDR(p); err == nil {
			s.bypass = append(s.bypass, noProxyEntry{cidr: cidr})
			continue
		}
		host, port, err := net.SplitHostPort(p)
		if err != nil {
			host, port = p, ""
		}
		host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
		if ip := net.ParseIP(host); ip != nil {
			s.bypass = append(s.bypass, noProxyEntry{ip: ip, port: port})
			continue
		}
		host = strings.TrimPrefix(host, "*")
		host = strings.TrimSuffix(host, ".")
		if host == "" || host == "." {
			continue
		}
		s.bypass = append(s.bypass, noProxyEntry{domain: host, port: port})
	}
}

// bypassed reports whether NO_PROXY names the URL's host.
func (s *Settings) bypassed(u *url.URL) bool {
	if s.bypassAll {
		return true
	}
	host := normalHost(u.Hostname())
	port := u.Port()
	if port == "" {
		port = map[string]string{"https": "443", "http": "80"}[u.Scheme]
	}
	ip := net.ParseIP(host)
	for _, e := range s.bypass {
		switch {
		case e.cidr != nil:
			if ip != nil && e.cidr.Contains(ip) {
				return true
			}
		case e.ip != nil:
			if ip != nil && e.ip.Equal(ip) && (e.port == "" || e.port == port) {
				return true
			}
		default:
			if e.port != "" && e.port != port {
				continue
			}
			if strings.HasPrefix(e.domain, ".") {
				if strings.HasSuffix(host, e.domain) {
					return true
				}
			} else if host == e.domain || strings.HasSuffix(host, "."+e.domain) {
				return true
			}
		}
	}
	return false
}

// parse checks one proxy value. The value itself is never quoted back: it
// may carry the proxy's password.
func parse(name, raw string) (*url.URL, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	refuse := func(why string) error {
		return fmt.Errorf("%s is not a valid proxy URL (scheme://host:port, scheme http, https, socks5 or socks5h): %s", name, why)
	}
	if !strings.Contains(raw, "://") {
		// What Go does with a bare host:port: it is an http proxy.
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, refuse("it does not parse as a URL")
	}
	switch u.Scheme {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, refuse("the scheme is not http, https, socks5 or socks5h")
	}
	if u.Hostname() == "" {
		return nil, refuse("it names no host")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return nil, refuse("the port is not 1-65535")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, refuse("the port is empty")
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return nil, refuse("a proxy URL has no path, query or fragment")
	}
	return u, nil
}

// Configured reports whether any proxy variable is set.
func (s *Settings) Configured() bool {
	return s != nil && (s.https != nil || s.http != nil)
}

// Proxy is an http.Transport's Proxy function: nil for a direct connection.
func (s *Settings) Proxy(req *http.Request) (*url.URL, error) {
	if s == nil || req == nil || req.URL == nil {
		return nil, nil
	}
	if s.AlwaysDirect(req.URL.Hostname()) {
		return nil, nil
	}
	var p *url.URL
	switch req.URL.Scheme {
	case "https", "wss":
		p = s.https
	case "http", "ws":
		p = s.http
	}
	if p == nil || s.bypassed(req.URL) {
		return nil, nil
	}
	return p, nil
}

// AlwaysDirect reports whether host is one no proxy is ever used for.
func (s *Settings) AlwaysDirect(host string) bool {
	h := normalHost(host)
	if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") || h == "metadata.google.internal" {
		return true
	}
	if s != nil && s.kubernetesHost != "" && h == s.kubernetesHost {
		return true
	}
	ip := net.ParseIP(h)
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsUnspecified() ||
		ip.Equal(awsIMDSv6) || ip.Equal(awsPodIdentityV6)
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

// Record is what a run's evidence carries: the HTTPS proxy as host:port,
// never its credentials, or nil when there is none.
func (s *Settings) Record() *string {
	if s == nil || s.https == nil {
		return nil
	}
	v := hostPort(s.https)
	return &v
}

func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "https":
			port = "443"
		case "socks5", "socks5h":
			port = "1080"
		default:
			port = "80"
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// Redacted is a proxy URL fit for a log line: scheme, host and port, with
// any credentials shown only as "***".
func Redacted(u *url.URL) string {
	if u == nil {
		return ""
	}
	creds := ""
	if u.User != nil {
		creds = "***@"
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
