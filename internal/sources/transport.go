package sources

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// How a database connection's bytes travel, as the run records it.
const (
	// TransportVerified: TLS, with the server's certificate verified.
	TransportVerified = "tls-verified"
	// TransportUnverified: TLS that does not verify the server's
	// certificate, or (sslmode allow or prefer, mysql preferred) TLS the
	// server may decline, leaving plaintext.
	TransportUnverified = "tls-unverified"
	// TransportPlaintext: no encryption of the rows.
	TransportPlaintext = "plaintext"
)

// Transport is a database connection's transport, read from its own TLS
// settings. Mode is empty for a dialect whose transport is not classified
// (trino, snowflake, databricks, teradata, odbc:// data sources).
type Transport struct {
	Mode string
	// Setting is what Mode was read from, e.g. "sslmode=verify-full" or
	// "encrypt unset (the driver encrypts only the login)".
	Setting string
	// Negotiated says the connection settles TLS with the server
	// (postgres sslmode allow or prefer): what it used is known only once
	// connected, and may be plaintext.
	Negotiated bool
}

// DSNTransport classifies a connection's transport from its TLS settings,
// read strictly: an unknown or malformed value, or the same setting given
// twice, is refused, never read as a weaker one. A customer's choice of
// plaintext or of not verifying the server is classified, not refused
// (docs/adr/0004-deliveries-enforce-within-artios-boundary.md).
func DSNTransport(c contract.Connection) (Transport, error) {
	_, _, t, err := resolve(c)
	return t, err
}

// tlsErr is a refused TLS setting. It names the setting and what it
// accepts, never the value: a pasted URL fragment may hold anything.
func tlsErr(scheme, key, accepted string) error {
	return fmt.Errorf("CONNECTION_UNAVAILABLE: the %s connection's %s is not one of %s; a TLS setting is read strictly, so a typo never weakens it",
		scheme, key, accepted)
}

// oneParam finds key in q, matching its name with match (exact, or folded
// for a driver that folds names). A setting given more than once, in one
// spelling or several, is refused: which one the driver would take is not
// for the run to guess.
func oneParam(q url.Values, scheme, key string, fold bool) (string, bool, error) {
	var names []string
	for k := range q {
		if k == key || (fold && strings.EqualFold(k, key)) {
			names = append(names, k)
		} else if !fold && strings.EqualFold(k, key) {
			// A driver that matches names exactly would ignore it, and a
			// setting that is ignored is a setting dropped.
			return "", false, fmt.Errorf("CONNECTION_UNAVAILABLE: the %s connection spells %s in another case; it is %s", scheme, key, key)
		}
	}
	sort.Strings(names)
	switch {
	case len(names) == 0:
		return "", false, nil
	case len(names) > 1 || len(q[names[0]]) > 1:
		return "", false, fmt.Errorf("CONNECTION_UNAVAILABLE: the %s connection gives %s more than once", scheme, key)
	}
	return q.Get(names[0]), true, nil
}

// postgresTLSKeys are the libpq TLS settings a postgres connection may give
// in its properties as well as its URL (pgjdbc reads them as properties).
var postgresTLSKeys = []string{"sslmode", "sslrootcert", "sslcert", "sslkey"}

var postgresModes = map[string]string{
	"disable": TransportPlaintext, "allow": TransportUnverified, "prefer": TransportUnverified,
	"require": TransportUnverified, "verify-ca": TransportVerified, "verify-full": TransportVerified,
}

// postgresTLS reads sslmode and states it in q. Unset is the driver's own
// default, prefer, written out so PGSSLMODE cannot change it unrecorded.
// require is recorded unverified even with sslrootcert: only verify-ca and
// verify-full check the server's certificate in every client.
func postgresTLS(q url.Values, props map[string]string) (Transport, error) {
	for _, k := range postgresTLSKeys {
		u, inURL, err := oneParam(q, "postgres", k, false)
		if err != nil {
			return Transport{}, err
		}
		p, inProps := props[k]
		switch {
		case inURL && inProps && u != p:
			return Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the postgres connection's %s in its URL and in its properties differ", k)
		case inProps && !inURL:
			q.Set(k, p)
		}
	}
	mode, set, _ := oneParam(q, "postgres", "sslmode", false)
	if !set {
		q.Set("sslmode", "prefer")
		return Transport{Mode: TransportUnverified, Setting: "sslmode=prefer (unset; the driver's default)", Negotiated: true}, nil
	}
	m, ok := postgresModes[mode]
	if !ok {
		return Transport{}, tlsErr("postgres", "sslmode", "disable, allow, prefer, require, verify-ca, verify-full")
	}
	return Transport{Mode: m, Setting: "sslmode=" + mode, Negotiated: mode == "allow" || mode == "prefer"}, nil
}

// mysqlTLSModes maps the tls= (or ssl-mode=) values a mysql connection
// accepts, the same list mysql cdc accepts (internal/cdc/mysql/tls.go, kept
// equal by a test there), onto the go-sql-driver value that means it.
var mysqlTLSModes = map[string]string{
	"false": "false", "disable": "false", "disabled": "false",
	"true": "true", "required": "true", "verify_ca": "true", "verify_identity": "true",
	"skip-verify": "skip-verify", "preferred": "preferred",
}

// MySQLTLSValues lists the accepted mysql tls values, for the cdc test.
func MySQLTLSValues() []string {
	out := make([]string, 0, len(mysqlTLSModes))
	for k := range mysqlTLSModes {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// mysqlTLS reads tls= or ssl-mode= and returns the driver's tls value. Any
// other query parameter is refused: the DSN is rebuilt by the driver's own
// formatter, and a parameter it would not carry is a setting dropped.
func mysqlTLS(q url.Values) (string, Transport, error) {
	for k := range q {
		if k != "tls" && k != "ssl-mode" {
			return "", Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the mysql connection's URL parameter %q is not passed to the driver; tls (or ssl-mode) is the one it takes", k)
		}
	}
	tlsV, hasTLS, err := oneParam(q, "mysql", "tls", false)
	if err != nil {
		return "", Transport{}, err
	}
	modeV, hasMode, err := oneParam(q, "mysql", "ssl-mode", false)
	if err != nil {
		return "", Transport{}, err
	}
	key, v := "tls", tlsV
	switch {
	case hasTLS && hasMode:
		return "", Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the mysql connection gives both tls and ssl-mode; give one")
	case hasMode:
		key, v = "ssl-mode", modeV
	case !hasTLS:
		return "false", Transport{Mode: TransportPlaintext, Setting: "tls unset (the driver's default: no TLS)"}, nil
	}
	drv, ok := mysqlTLSModes[strings.ToLower(v)]
	if !ok {
		return "", Transport{}, tlsErr("mysql", key, strings.Join(MySQLTLSValues(), ", "))
	}
	t := Transport{Setting: key + "=" + strings.ToLower(v)}
	switch drv {
	case "true":
		t.Mode = TransportVerified
	case "false":
		t.Mode = TransportPlaintext
	default:
		t.Mode = TransportUnverified
		t.Negotiated = drv == "preferred"
	}
	return drv, t, nil
}

// strictBool reads true or false, in any case; nothing else.
func strictBool(v string) (bool, bool) {
	switch strings.ToLower(v) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

// clickhouseTLS reads secure and skip_verify.
func clickhouseTLS(q url.Values) (Transport, error) {
	sv, hasSecure, err := oneParam(q, "clickhouse", "secure", false)
	if err != nil {
		return Transport{}, err
	}
	kv, hasSkip, err := oneParam(q, "clickhouse", "skip_verify", false)
	if err != nil {
		return Transport{}, err
	}
	secure, skip := false, false
	if hasSecure {
		var ok bool
		if secure, ok = strictBool(sv); !ok {
			return Transport{}, tlsErr("clickhouse", "secure", "true, false")
		}
	}
	if hasSkip {
		var ok bool
		if skip, ok = strictBool(kv); !ok {
			return Transport{}, tlsErr("clickhouse", "skip_verify", "true, false")
		}
		if !secure {
			return Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the clickhouse connection gives skip_verify but secure is not true; set secure to true")
		}
	}
	switch {
	case !secure:
		return Transport{Mode: TransportPlaintext, Setting: "secure=" + strings.ToLower(orDefault(sv, "false (unset)"))}, nil
	case skip:
		return Transport{Mode: TransportUnverified, Setting: "secure=true, skip_verify=true"}, nil
	}
	return Transport{Mode: TransportVerified, Setting: "secure=true"}, nil
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// sqlserverTLS reads encrypt and TrustServerCertificate, whose names
// go-mssqldb folds. Only the canonical values are accepted: the driver's
// other spellings (mandatory, yes, t, optional, ...) are the aliases a
// reader of the connections file would misread.
//
// encrypt unset or false encrypts only the login, and disable nothing; both
// leave the rows in plaintext. true verifies the server's certificate unless
// TrustServerCertificate is true; strict always verifies it.
func sqlserverTLS(q url.Values) (Transport, error) {
	ev, hasEnc, err := oneParam(q, "sqlserver", "encrypt", true)
	if err != nil {
		return Transport{}, err
	}
	tv, hasTrust, err := oneParam(q, "sqlserver", "trustservercertificate", true)
	if err != nil {
		return Transport{}, err
	}
	trust := false
	if hasTrust {
		var ok bool
		if trust, ok = strictBool(tv); !ok {
			return Transport{}, tlsErr("sqlserver", "TrustServerCertificate", "true, false")
		}
	}
	enc := strings.ToLower(ev)
	switch {
	case !hasEnc:
		return Transport{Mode: TransportPlaintext, Setting: "encrypt unset (the driver encrypts only the login)"}, nil
	case enc == "disable":
		return Transport{Mode: TransportPlaintext, Setting: "encrypt=disable"}, nil
	case enc == "false":
		return Transport{Mode: TransportPlaintext, Setting: "encrypt=false (only the login is encrypted)"}, nil
	case enc == "strict":
		return Transport{Mode: TransportVerified, Setting: "encrypt=strict"}, nil
	case enc == "true" && trust:
		return Transport{Mode: TransportUnverified, Setting: "encrypt=true, trustservercertificate=true"}, nil
	case enc == "true":
		return Transport{Mode: TransportVerified, Setting: "encrypt=true"}, nil
	}
	return Transport{}, tlsErr("sqlserver", "encrypt", "true, false, strict, disable")
}

// oracleTLS reads go-ora's SSL and SSL VERIFY, whose names it folds. A
// connStr is refused: it replaces the URL's address, protocol included, so
// the transport could not be read from the settings. Native network
// encryption (ENCRYPTION=REQUIRED) encrypts without authenticating the
// server, and is recorded as unverified.
func oracleTLS(q url.Values) (Transport, error) {
	if _, has, err := oneParam(q, "oracle", "connStr", true); err != nil || has {
		if err != nil {
			return Transport{}, err
		}
		return Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the oracle connection gives a connStr; give the host and service in the URL, with SSL and SSL VERIFY as its parameters")
	}
	sv, hasSSL, err := oneParam(q, "oracle", "SSL", true)
	if err != nil {
		return Transport{}, err
	}
	vv, hasVerify, err := oneParam(q, "oracle", "SSL VERIFY", true)
	if err != nil {
		return Transport{}, err
	}
	ev, _, err := oneParam(q, "oracle", "ENCRYPTION", true)
	if err != nil {
		return Transport{}, err
	}
	ssl, verify := false, true
	if hasSSL {
		var ok bool
		if ssl, ok = strictBool(sv); !ok {
			return Transport{}, tlsErr("oracle", "SSL", "true, false")
		}
	}
	if hasVerify {
		var ok bool
		if verify, ok = strictBool(vv); !ok {
			return Transport{}, tlsErr("oracle", "SSL VERIFY", "true, false")
		}
		if !ssl {
			return Transport{}, fmt.Errorf("CONNECTION_UNAVAILABLE: the oracle connection gives SSL VERIFY but SSL is not true; set SSL to true")
		}
	}
	switch {
	case ssl && verify:
		return Transport{Mode: TransportVerified, Setting: "ssl=true"}, nil
	case ssl:
		return Transport{Mode: TransportUnverified, Setting: "ssl=true, ssl verify=false"}, nil
	case strings.EqualFold(ev, "REQUIRED"):
		return Transport{Mode: TransportUnverified, Setting: "ssl unset, encryption=REQUIRED (native network encryption; the server is not authenticated)"}, nil
	}
	return Transport{Mode: TransportPlaintext, Setting: "ssl unset (the driver's default: no TLS)"}, nil
}

// db2TLS reads the CLI keyword Security, which ODBC matches in any case.
// SSL verifies the server against the keystore or SSLServerCertificate the
// connection names; unset is plaintext.
func db2TLS(q url.Values) (Transport, error) {
	v, has, err := oneParam(q, "db2", "Security", true)
	if err != nil {
		return Transport{}, err
	}
	if !has {
		return Transport{Mode: TransportPlaintext, Setting: "Security unset (no TLS)"}, nil
	}
	if !strings.EqualFold(v, "SSL") {
		return Transport{}, tlsErr("db2", "Security", "SSL")
	}
	return Transport{Mode: TransportVerified, Setting: "Security=SSL"}, nil
}
