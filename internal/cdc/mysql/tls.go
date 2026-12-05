package mysql

import (
	"crypto/tls"

	"github.com/xogtatech/artio-etl/internal/tlsmin"
	"strings"
)

// tlsConfig is the client TLS configuration for the replication connection,
// from the connection URL's tls= (or ssl-mode=) value: "true"/"required"/
// "verify_ca"/"verify_identity" verify the server's certificate, anything else
// ("skip-verify", "preferred") does not.
func tlsConfig(host, mode string) *tls.Config {
	switch strings.ToLower(mode) {
	case "true", "required", "verify_ca", "verify_identity":
		return &tls.Config{ServerName: host, MinVersion: tlsmin.Version()}
	}
	return &tls.Config{ServerName: host, InsecureSkipVerify: true, MinVersion: tlsmin.Version()} //nolint:gosec // the operator asked for skip-verify
}
