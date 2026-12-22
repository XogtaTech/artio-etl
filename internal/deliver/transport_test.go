package deliver

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

func dbTarget() contract.Target {
	return contract.Target{Block: "b", Deliver: &contract.Deliver{Connection: "db", Kind: contract.DeliverDatabase, Table: "t", Mode: "append"}}
}

// A database delivery's TLS setting is read strictly before anything is
// opened: a malformed one is refused, naming the setting and never the URL.
func TestADatabaseDeliveryRefusesAMalformedTLSSettingBeforeConnecting(t *testing.T) {
	for _, u := range []string{
		"postgres://u:synthetic@127.0.0.1:1/d?sslmode=verify_full",
		"sqlserver://u:synthetic@127.0.0.1:1?database=d&encrypt=mandatory",
		"sqlserver://u:synthetic@127.0.0.1:1?database=d&encrypt=true&TrustServerCertificate=yes",
		"oracle://u:synthetic@127.0.0.1:1/S?SSL=enable",
	} {
		conns := &contract.Connections{Connections: map[string]contract.Connection{"db": {URL: u}}}
		_, err := Open(context.Background(), conns, 0, dbTarget(), nil, Run{Revealed: true})
		if err == nil || deliveryError(t, err).Code != CodeRefused || strings.Contains(err.Error(), "synthetic") {
			t.Errorf("%s: %v", strings.ReplaceAll(u, "synthetic", "***"), err)
		}
	}
}

// A run that reveals and delivers over plaintext or unverified TLS is warned
// about, naming the transport and the setting; verified TLS, or a run that
// reveals nothing, is not. Nothing is refused.
func TestRevealedDeliveryOverAnUnverifiedTransportIsWarned(t *testing.T) {
	var buf bytes.Buffer
	old := warnOut
	warnOut = &buf
	t.Cleanup(func() { warnOut = old })
	run := Run{Pipeline: "p", RunID: "r", Revealed: true}
	for _, c := range []struct {
		t    sources.Transport
		warn bool
	}{
		{sources.Transport{Mode: sources.TransportPlaintext, Setting: "sslmode=disable"}, true},
		{sources.Transport{Mode: sources.TransportUnverified, Setting: "encrypt=true, trustservercertificate=true"}, true},
		{sources.Transport{Mode: sources.TransportVerified, Setting: "sslmode=verify-full"}, false},
	} {
		buf.Reset()
		warnTransport(run, "database table t", c.t)
		got := buf.String()
		if c.warn != (got != "") {
			t.Errorf("%+v: warning %q", c.t, got)
		}
		if c.warn && (!strings.Contains(got, c.t.Mode) || !strings.Contains(got, c.t.Setting) || !strings.Contains(got, "database table t")) {
			t.Errorf("%+v: warning %q does not name the transport and setting", c.t, got)
		}
		buf.Reset()
		warnTransport(Run{Pipeline: "p"}, "database table t", c.t)
		if buf.Len() != 0 {
			t.Errorf("a run that reveals nothing was warned: %q", buf.String())
		}
	}
}

// A postgres sslmode that negotiates (prefer, the default) is settled from
// the connection made: a server that declined TLS is recorded plaintext.
func TestANegotiatedPostgresTransportIsSettledFromTheConnection(t *testing.T) {
	prefer := sources.Transport{Mode: sources.TransportUnverified, Setting: "sslmode=prefer", Negotiated: true}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if got := negotiated(prefer, a); got.Mode != sources.TransportPlaintext || !strings.Contains(got.Setting, "declined") {
		t.Errorf("plain connection: %+v", got)
	}
	verified := sources.Transport{Mode: sources.TransportVerified, Setting: "sslmode=verify-full"}
	if got := negotiated(verified, a); got != verified {
		t.Errorf("verify-full changed: %+v", got)
	}
}
