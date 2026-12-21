package sources

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
)

// envAllowLoopbackHTTP is the opt-in, shared with the vault client, for
// plain http to a literal loopback address on this host (development and
// test only).
const envAllowLoopbackHTTP = "ARTIO_ALLOW_LOOPBACK_HTTP"

// catalogCredentialKeys are the REST catalog properties that carry a
// credential of Artio's: sent to the catalog or its token endpoint.
func carriesCredential(props iceberg.Properties) bool {
	for k, v := range props {
		if v == "" {
			continue
		}
		switch strings.ToLower(k) {
		case "credential", "token", "header.authorization":
			return true
		}
	}
	return false
}

// checkCatalogTransport refuses a REST catalog whose uri or token endpoint
// is plain http while the entry carries a credential: the credential is
// Artio-held and would cross the network in the clear. http to a literal
// loopback address is accepted with ARTIO_ALLOW_LOOPBACK_HTTP=1. A plaintext
// catalog that carries no credential of Artio's is the customer's choice of
// transport and is left alone.
func checkCatalogTransport(name string, props iceberg.Properties) error {
	if !carriesCredential(props) {
		return nil
	}
	allow := os.Getenv(envAllowLoopbackHTTP) == "1"
	for _, key := range []string{"uri", "oauth2-server-uri", "rest.authorization-url"} {
		raw := props[key]
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil || !strings.EqualFold(u.Scheme, "http") {
			continue
		}
		host := u.Hostname()
		ip := net.ParseIP(host)
		if ip != nil && ip.IsLoopback() && allow {
			continue
		}
		hint := "use https"
		if ip != nil && ip.IsLoopback() {
			hint = "use https, or set " + envAllowLoopbackHTTP + "=1 for a development or test catalog on this host"
		}
		return fmt.Errorf("UNSUPPORTED_CATALOG: catalog %q has %s http://%s: its credential would be sent in the clear; %s",
			name, key, u.Host, hint)
	}
	return nil
}
