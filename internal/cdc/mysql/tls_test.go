package mysql

import (
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
)

func parseTLS(t *testing.T, query string) (string, error) {
	t.Helper()
	_, _, _, _, mode, _, err := parseConnection(cdc.Config{Connection: contract.Connection{URL: "mysql://u:p@db.example:3306/app?" + query}})
	return mode, err
}

// An unknown tls (ssl-mode) value is refused, naming it; it never falls back
// to a mode that skips verification.
func TestAnUnknownTLSModeIsRefused(t *testing.T) {
	for _, q := range []string{"tls=verify-full", "ssl-mode=REQUIRE", "tls=yes", "ssl-mode=skip_verify"} {
		_, err := parseTLS(t, q)
		if err == nil || cdc.CodeOf(err) != cdc.ErrOptionInvalid || !strings.Contains(err.Error(), `"`+strings.SplitN(q, "=", 2)[1]+`"`) ||
			!strings.Contains(err.Error(), "verify_identity") {
			t.Errorf("%s: %v", q, err)
		}
	}
}

func TestTLSModes(t *testing.T) {
	for _, c := range []struct {
		query, tls string
		skip       bool
		config     bool
	}{
		{"", cdc.TLSOff, false, false},
		{"tls=false", cdc.TLSOff, false, false},
		{"ssl-mode=DISABLED", cdc.TLSOff, false, false},
		{"tls=true", cdc.TLSVerified, false, true},
		{"ssl-mode=REQUIRED", cdc.TLSVerified, false, true},
		{"ssl-mode=VERIFY_CA", cdc.TLSVerified, false, true},
		{"ssl-mode=verify_identity", cdc.TLSVerified, false, true},
		{"tls=skip-verify", cdc.TLSUnverified, true, true},
		{"ssl-mode=PREFERRED", cdc.TLSUnverified, true, true},
	} {
		mode, err := parseTLS(t, c.query)
		if err != nil {
			t.Fatalf("%q: %v", c.query, err)
		}
		tr := transport(mode)
		cfg := tlsConfig("db.example", mode)
		if tr.TLS != c.tls || (cfg != nil) != c.config || (cfg != nil && (cfg.InsecureSkipVerify != c.skip || cfg.ServerName != "db.example")) {
			t.Errorf("%q: transport %+v config %+v", c.query, tr, cfg)
		}
		if c.tls == cdc.TLSUnverified && !strings.Contains(tr.Note, "not verified") {
			t.Errorf("%q: note %q", c.query, tr.Note)
		}
		var rep cdc.TransportReporter = &conn{tlsName: mode}
		if rep.Transport() != tr {
			t.Errorf("%q: reporter", c.query)
		}
	}
}
