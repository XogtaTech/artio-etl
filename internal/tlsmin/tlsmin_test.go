package tlsmin

import (
	"crypto/tls"
	"testing"
)

func TestVersion(t *testing.T) {
	t.Setenv("ARTIO_TLS_MIN", "")
	if Version() != tls.VersionTLS13 {
		t.Fatal("the default is not TLS 1.3")
	}
	t.Setenv("ARTIO_TLS_MIN", "1.2")
	if Version() != tls.VersionTLS12 {
		t.Fatal("ARTIO_TLS_MIN=1.2 did not lower the floor")
	}
	t.Setenv("ARTIO_TLS_MIN", "1.1")
	if Version() != tls.VersionTLS13 {
		t.Fatal("an unsupported value lowered the floor")
	}
}
