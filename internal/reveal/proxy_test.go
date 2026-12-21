package reveal

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/proxyenv/proxytest"
)

// The vault is reached through HTTPS_PROXY's CONNECT tunnel, with TLS
// verified against the vault's own name.
func TestTheVaultIsReachedThroughTheProxyTunnel(t *testing.T) {
	srv := httptest.NewTLSServer(&fakeVault{})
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
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok-one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	vault := "https://example.com:" + port
	c, err := New(Config{CustodyURI: vault, KeyringURI: vault, TokenFile: tok,
		TLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, Proxy: settings.Proxy})
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Detokenize(context.Background(), req, []string{"a"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "PAN-a" {
		t.Fatalf("got %v", got)
	}
	if tunnels := proxy.Tunnels(); len(tunnels) != 1 || tunnels[0].Target != "example.com:"+port {
		t.Fatalf("tunnels %+v", tunnels)
	}
}

// Without a Proxy of its own the client takes the process's, never nil.
func TestTheClientAlwaysHasAProxyFunction(t *testing.T) {
	c, _ := newClient(t, &fakeVault{}, 4)
	tr, ok := c.http.Transport.(*http.Transport)
	if !ok || tr.Proxy == nil {
		t.Fatal("the vault transport has no Proxy function")
	}
	r, _ := http.NewRequest(http.MethodGet, "https://169.254.169.254/", nil)
	if u, err := tr.Proxy(r); err != nil || u != nil {
		t.Fatalf("a link-local address would go to %v (%v)", u, err)
	}
}
