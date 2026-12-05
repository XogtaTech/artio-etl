// Package tlsmin is the TLS floor for connections to systems outside Artio.
package tlsmin

import (
	"crypto/tls"
	"os"
	"strings"
)

// Version is TLS 1.3 unless ARTIO_TLS_MIN=1.2.
//
// TLS 1.3 is where Go negotiates the hybrid post-quantum key exchange,
// X25519MLKEM768, so it is the default. ARTIO_TLS_MIN=1.2 is the path for an
// older server that cannot speak 1.3; a session at 1.2 has no post-quantum key
// exchange, and choosing it is the operator's decision, made once per process.
func Version() uint16 {
	if strings.TrimSpace(os.Getenv("ARTIO_TLS_MIN")) == "1.2" {
		return tls.VersionTLS12
	}
	return tls.VersionTLS13
}
