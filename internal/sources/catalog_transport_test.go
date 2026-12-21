package sources

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/proxyenv/proxytest"
)

// A REST catalog's credential is Artio-held: it is sent to the catalog uri
// and the token endpoint. Over plain http it crosses the network in the
// clear, and nothing said so. A plaintext endpoint carrying a credential is
// refused before anything is sent; a literal loopback address is accepted
// only with ARTIO_ALLOW_LOOPBACK_HTTP=1, for a catalog on this host in
// development or test.
func TestAPlaintextCatalogCarryingCredentialsIsRefused(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/oauth/tokens"):
			_, _ = w.Write([]byte(`{"access_token":"t","token_type":"bearer","issued_token_type":"urn:ietf:params:oauth:token-type:access_token"}`))
		default:
			_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
		}
	}))
	defer srv.Close()

	t.Setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "")
	for _, c := range []struct {
		what  string
		props map[string]string
	}{
		{"credential over http to a remote host", map[string]string{"uri": "http://catalog.example.invalid/api", "credential": "id:secret"}},
		{"token over http to a remote host", map[string]string{"uri": "http://catalog.example.invalid/api", "token": "t0k"}},
		{"an Authorization header over http", map[string]string{"uri": "http://catalog.example.invalid/api", "header.Authorization": "Bearer x"}},
		{"an https catalog with an http token endpoint", map[string]string{"uri": "https://catalog.example.invalid/api", "credential": "id:secret", "oauth2-server-uri": "http://idp.example.invalid/token"}},
		{"the rest.authorization-url alias over http", map[string]string{"uri": "https://catalog.example.invalid/api", "credential": "id:secret", "rest.authorization-url": "http://idp.example.invalid/token"}},
		{"loopback without the opt-in", map[string]string{"uri": srv.URL, "credential": "id:secret"}},
	} {
		_, err := openCatalog(context.Background(), "lake", CatalogDef{Kind: "rest", Properties: c.props})
		if err == nil || !strings.Contains(err.Error(), "UNSUPPORTED_CATALOG") || !strings.Contains(err.Error(), "http://") {
			t.Errorf("%s: err = %v, want UNSUPPORTED_CATALOG naming the plaintext endpoint", c.what, err)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: the error carries the credential: %v", c.what, err)
		}
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("a refused catalog was sent %d requests", n)
	}

	// With the opt-in, a literal loopback address is accepted.
	t.Setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
	if _, err := openCatalog(context.Background(), "lake", CatalogDef{Kind: "rest",
		Properties: map[string]string{"uri": srv.URL, "credential": "id:secret"}}); err != nil {
		t.Fatalf("loopback with ARTIO_ALLOW_LOOPBACK_HTTP=1: %v", err)
	}
	// A plaintext catalog with no credential of Artio's is the customer's
	// choice of transport and is opened.
	t.Setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "")
	if _, err := openCatalog(context.Background(), "lake", CatalogDef{Kind: "rest",
		Properties: map[string]string{"uri": srv.URL}}); err != nil {
		t.Fatalf("plaintext without a credential: %v", err)
	}
}

// The REST catalog's own transport follows the process's proxy rule
// (internal/proxyenv), not http.ProxyFromEnvironment, which this process
// never configured: a catalog behind HTTPS_PROXY is reached through its
// CONNECT tunnel.
func TestTheRESTCatalogFollowsTheProcessProxyRule(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
	}))
	defer srv.Close()
	proxy := proxytest.Start(t, srv.Listener.Addr().String())
	settings, err := proxyenv.FromEnv(func(k string) string {
		if k == "HTTPS_PROXY" {
			return "http://" + proxy.Addr
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxyenv.SetProcess(settings))
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	// The test server's certificate is not trusted, so the open fails after
	// the tunnel; what matters is that the tunnel was asked for.
	_, _ = openCatalog(context.Background(), "lake", CatalogDef{Kind: "rest",
		Properties: map[string]string{"uri": "https://catalog.example.test:" + port}})
	if tunnels := proxy.Tunnels(); len(tunnels) == 0 || tunnels[0].Target != "catalog.example.test:"+port {
		t.Fatalf("the catalog was not reached through the proxy: tunnels %+v", tunnels)
	}
}

// Through the re-pinned fork: a catalog server's /v1/config may not turn off
// certificate verification or move the token endpoint; the catalog is not
// opened.
func TestACatalogServerCannotOverrideTLSOrTheTokenEndpoint(t *testing.T) {
	for key, val := range map[string]string{
		"rest.tls.skip-verify": "true",
		"oauth2-server-uri":    "http://203.0.113.7/token",
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{key: val}})
		}))
		_, err := openCatalog(context.Background(), "lake", CatalogDef{Kind: "rest", Properties: map[string]string{"uri": srv.URL}})
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("override %s=%s: err = %v, want the catalog refused naming the key", key, val, err)
		}
	}
}
