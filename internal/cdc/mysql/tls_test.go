package mysql

import (
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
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

// A mysql connection's tls values mean the same to a table read
// (internal/sources/transport.go) as to cdc: the lists are equal, so one
// connections-file entry is never accepted by one and refused by the other.
func TestTLSModesMatchTheTableReads(t *testing.T) {
	var cdcValues []string
	for k := range tlsModes {
		if k != "" {
			cdcValues = append(cdcValues, k)
		}
	}
	sort.Strings(cdcValues)
	if got := sources.MySQLTLSValues(); !slices.Equal(got, cdcValues) {
		t.Fatalf("table reads accept %v, cdc %v", got, cdcValues)
	}
	for _, v := range cdcValues {
		tr, err := sources.DSNTransport(contract.Connection{URL: "mysql://h:3306/d?tls=" + v})
		if err != nil {
			t.Fatalf("tls=%s: %v", v, err)
		}
		want := map[string]string{tlsOff: sources.TransportPlaintext, tlsVerified: sources.TransportVerified, tlsUnverified: sources.TransportUnverified}[tlsModes[v]]
		if tr.Mode != want {
			t.Errorf("tls=%s: table reads record %s, cdc means %s", v, tr.Mode, tlsModes[v])
		}
	}
}
