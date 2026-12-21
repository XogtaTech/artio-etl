package proxyenv_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/proxyenv/proxytest"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func get(t *testing.T, s *proxyenv.Settings, rawURL string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	u, err := s.Proxy(req)
	if err != nil {
		t.Fatal(err)
	}
	if u == nil {
		return ""
	}
	return u.Host
}

// An https request goes through the proxy's CONNECT tunnel, the proxy's
// credentials go to the proxy, and TLS is verified against the destination
// named in the URL, not the proxy.
func TestHTTPSGoesThroughAConnectTunnelAndTLSIsVerifiedAgainstTheDestination(t *testing.T) {
	// httptest's certificate is for example.com; the proxy splices every
	// tunnel to the server, so example.com never needs to resolve.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "through")
	}))
	defer srv.Close()
	proxy := proxytest.Start(t, srv.Listener.Addr().String())
	s, err := proxyenv.FromEnv(env(map[string]string{"HTTPS_PROXY": "http://ops:s3cret@" + proxy.Addr}))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr := proxyenv.Transport()
	tr.Proxy = s.Proxy
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	client := &http.Client{Transport: tr}
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())

	resp, err := client.Get("https://example.com:" + port + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "through" {
		t.Fatalf("body %q", body)
	}
	tunnels := proxy.Tunnels()
	if len(tunnels) != 1 || tunnels[0].Target != "example.com:"+port {
		t.Fatalf("tunnels %+v, want one CONNECT example.com:%s", tunnels, port)
	}
	if want := "Basic " + base64.StdEncoding.EncodeToString([]byte("ops:s3cret")); tunnels[0].Authorization != want {
		t.Errorf("Proxy-Authorization %q", tunnels[0].Authorization)
	}

	// The same tunnel to a name the certificate does not carry fails: the
	// proxy reached the server, the client still checked whose it was.
	tr.CloseIdleConnections()
	if _, err := client.Get("https://not-the-destination.test:" + port + "/"); err == nil ||
		!strings.Contains(err.Error(), "certificate") {
		t.Fatalf("a certificate for another name was accepted through the proxy: %v", err)
	}
}

func TestNoProxyIsHonoured(t *testing.T) {
	s, err := proxyenv.FromEnv(env(map[string]string{
		"HTTPS_PROXY": "proxy.corp:3128", "NO_PROXY": ".internal.corp,vault.corp,10.0.0.0/8",
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"https://a.internal.corp/x", "https://vault.corp:8200/", "https://kv.vault.corp/", "https://10.1.2.3/"} {
		if got := get(t, s, u); got != "" {
			t.Errorf("%s went to proxy %s; NO_PROXY names it", u, got)
		}
	}
	for _, u := range []string{"https://api.github.com/", "https://internal.corp/", "https://notvault.corp/", "https://11.0.0.1/"} {
		if got := get(t, s, u); got != "proxy.corp:3128" {
			t.Errorf("%s proxy %q", u, got)
		}
	}
	ported, err := proxyenv.FromEnv(env(map[string]string{"HTTPS_PROXY": "proxy.corp:3128", "NO_PROXY": "vault.corp:8200, 192.0.2.7"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := get(t, ported, "https://vault.corp:8200/"); got != "" {
		t.Errorf("vault.corp:8200 proxied: %q", got)
	}
	if got := get(t, ported, "https://vault.corp/"); got == "" {
		t.Error("vault.corp:443 bypassed by an entry for port 8200")
	}
	if got := get(t, ported, "https://192.0.2.7/"); got != "" {
		t.Errorf("192.0.2.7 proxied: %q", got)
	}
	all, err := proxyenv.FromEnv(env(map[string]string{"HTTPS_PROXY": "proxy.corp:3128", "no_proxy": "*"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := get(t, all, "https://api.github.com/"); got != "" {
		t.Errorf("NO_PROXY=* still proxied: %q", got)
	}
	// HTTPS_PROXY is for https only, as in Go's own reader.
	if got := get(t, s, "http://api.github.com/"); got != "" {
		t.Errorf("http:// used the HTTPS proxy %q", got)
	}
}

// Loopback, link-local, metadata and the in-cluster API are reached directly
// even with a proxy set and nothing in NO_PROXY.
func TestHostLocalDestinationsAreAlwaysDirect(t *testing.T) {
	s, err := proxyenv.FromEnv(env(map[string]string{
		"HTTPS_PROXY": "http://proxy.corp:3128", "HTTP_PROXY": "http://proxy.corp:3128",
		"KUBERNETES_SERVICE_HOST": "10.96.0.1",
	}))
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://169.254.170.2/v2/credentials/x",
		"http://169.254.170.23/v1/credentials",
		"http://metadata.google.internal/computeMetadata/v1/",
		"http://METADATA.GOOGLE.INTERNAL./computeMetadata/v1/",
		"http://[fd00:ec2::254]/latest/",
		"http://[fd00:ec2::23]/v1/credentials",
		"http://[fe80::1%25eth0]/",
		"https://127.0.0.1:8200/",
		"https://[::1]:8200/",
		"https://localhost:8200/",
		"https://10.96.0.1:443/api",
	} {
		if got := get(t, s, u); got != "" {
			t.Errorf("%s went to proxy %s", u, got)
		}
	}
	if got := get(t, s, "https://10.96.0.2/"); got != "proxy.corp:3128" {
		t.Errorf("an ordinary private address bypassed the proxy: %q", got)
	}
}

func TestMalformedProxyIsRefusedNamingTheVariable(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"HTTPS_PROXY", "http://"},
		{"HTTPS_PROXY", "http://ops:pa55word@proxy.corp:99999"},
		{"HTTPS_PROXY", "http://proxy.corp:port"},
		{"HTTPS_PROXY", "ftp://proxy.corp:21"},
		{"HTTPS_PROXY", "http://proxy.corp:3128/path"},
		{"HTTPS_PROXY", "http://proxy.corp:"},
		{"https_proxy", "http://%zz"},
		{"HTTP_PROXY", "http://proxy.corp:3128?x=1"},
	} {
		_, err := proxyenv.FromEnv(env(map[string]string{tc.name: tc.value}))
		if err == nil {
			t.Errorf("%s=%q accepted", tc.name, tc.value)
			continue
		}
		if !strings.HasPrefix(err.Error(), tc.name+" ") {
			t.Errorf("%s=%q: error does not name the variable: %v", tc.name, tc.value, err)
		}
		if strings.Contains(err.Error(), "pa55word") || strings.Contains(err.Error(), tc.value) {
			t.Errorf("%s: the error repeats the value: %v", tc.name, err)
		}
	}
	for _, ok := range []string{"proxy.corp:3128", "http://proxy.corp", "https://proxy.corp:443/", "socks5://127.0.0.1:1080", "http://[2001:db8::1]:3128"} {
		if _, err := proxyenv.FromEnv(env(map[string]string{"HTTPS_PROXY": ok})); err != nil {
			t.Errorf("HTTPS_PROXY=%q refused: %v", ok, err)
		}
	}
}

func TestWarningAndRecordNeverCarryTheCredentials(t *testing.T) {
	s, err := proxyenv.FromEnv(env(map[string]string{
		"HTTPS_PROXY": "http://ops:pa55word@proxy.corp:3128", "NO_PROXY": "vault.corp",
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := s.Warning()
	for _, want := range []string{"http://REDACTED@proxy.corp:3128", "HTTPS_PROXY", "NO_PROXY=vault.corp", "chooses the address", "verified against the destination"} {
		if !strings.Contains(w, want) {
			t.Errorf("warning lacks %q: %s", want, w)
		}
	}
	if strings.Contains(w, "pa55word") || strings.Contains(w, "ops") {
		t.Errorf("warning carries the credentials: %s", w)
	}
	if r := s.Record(); r == nil || *r != "http://REDACTED@proxy.corp:3128" {
		t.Errorf("record %v", r)
	}

	none, err := proxyenv.FromEnv(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if none.Configured() || none.Warning() != "" || none.Record() != nil {
		t.Errorf("no proxy configured, yet %v %q %v", none.Configured(), none.Warning(), none.Record())
	}
	if r := mustSettings(t, "proxy.corp").Record(); r == nil || *r != "http://proxy.corp:80" {
		t.Errorf("default port record %v", r)
	}
}

func mustSettings(t *testing.T, httpsProxy string) *proxyenv.Settings {
	t.Helper()
	s, err := proxyenv.FromEnv(env(map[string]string{"HTTPS_PROXY": httpsProxy}))
	if err != nil {
		t.Fatal(err)
	}
	return s
}
