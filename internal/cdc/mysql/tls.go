package mysql

import (
	"crypto/tls"
	"fmt"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/tlsmin"
)

// TLS modes of the connection URL's tls= (or ssl-mode=) value, in any case.
const (
	tlsOff        = "off"
	tlsVerified   = "verified"
	tlsUnverified = "unverified"
)

// tlsModes maps every accepted value to what it means. Anything else is a
// configuration error, never a weaker mode.
var tlsModes = map[string]string{
	"": tlsOff, "false": tlsOff, "disable": tlsOff, "disabled": tlsOff,
	"true": tlsVerified, "required": tlsVerified, "verify_ca": tlsVerified, "verify_identity": tlsVerified,
	"skip-verify": tlsUnverified, "preferred": tlsUnverified,
}

// acceptedTLSModes lists the values for an error message.
const acceptedTLSModes = "false, disable, disabled (no TLS); true, required, verify_ca, verify_identity " +
	"(TLS, the server's certificate and name verified); skip-verify, preferred (TLS, not verified)"

// tlsMode reads a tls= or ssl-mode= value. An unknown value is refused, naming
// it: a typo must not turn verification off.
func tlsMode(value string) (string, error) {
	m, ok := tlsModes[strings.ToLower(value)]
	if !ok {
		return "", cdc.Errorf(cdc.ErrOptionInvalid, "the connection URL's tls (ssl-mode) is %q; it is one of %s", value, acceptedTLSModes)
	}
	return m, nil
}

// transport is the run's evidence of how the connector reaches the server.
func transport(value string) cdc.Transport {
	switch m, _ := tlsMode(value); m {
	case tlsVerified:
		return cdc.Transport{TLS: cdc.TLSVerified}
	case tlsUnverified:
		return cdc.Transport{TLS: cdc.TLSUnverified, Note: fmt.Sprintf(
			"the connection's tls (ssl-mode) is %q: the replication connection is encrypted but the server's certificate is not verified", value)}
	}
	return cdc.Transport{TLS: cdc.TLSOff, Note: "the connection's tls (ssl-mode) is off: changes are read unencrypted"}
}

// tlsConfig is the client TLS configuration for the replication connection,
// or nil for none. value has been accepted by tlsMode.
func tlsConfig(host, value string) *tls.Config {
	switch m, _ := tlsMode(value); m {
	case tlsVerified:
		return &tls.Config{ServerName: host, MinVersion: tlsmin.Version()}
	case tlsUnverified:
		// Only for the explicit skip-verify or preferred value, the customer's
		// own setting for its MySQL server; the run records it as unverified
		// and warns (transport, cdcserve).
		return &tls.Config{ServerName: host, InsecureSkipVerify: true, MinVersion: tlsmin.Version()} // #nosec G402 -- reached only for an explicit ssl-mode skip-verify or preferred, the customer's choice for its own server; recorded as tls unverified in the run's evidence and warned (artio-etl docs/adr/0004-deliveries-enforce-within-artios-boundary.md) // nosemgrep: problem-based-packs.insecure-transport.go-stdlib.bypass-tls-verification.bypass-tls-verification -- explicit customer ssl-mode, recorded and warned, see ADR 0004
	}
	return nil
}
