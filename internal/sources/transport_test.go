package sources

import (
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// A database connection's transport is read from its own TLS settings and
// classified: tls-verified, tls-unverified or plaintext, with the setting it
// was read from. A customer's choice of plaintext or an unverified
// certificate is classified, never refused (ADR 0004).
func TestDatabaseTransportIsClassifiedFromTheConnectionsOwnSettings(t *testing.T) {
	cases := []struct {
		url     string
		props   map[string]string
		mode    string
		setting string
	}{
		{"postgres://h/db", nil, TransportUnverified, "sslmode=prefer"},
		{"postgres://h/db?sslmode=disable", nil, TransportPlaintext, "sslmode=disable"},
		{"postgres://h/db?sslmode=allow", nil, TransportUnverified, "sslmode=allow"},
		{"postgres://h/db?sslmode=prefer", nil, TransportUnverified, "sslmode=prefer"},
		{"postgres://h/db?sslmode=require", nil, TransportUnverified, "sslmode=require"},
		{"postgres://h/db?sslmode=verify-ca", nil, TransportVerified, "sslmode=verify-ca"},
		{"postgres://h/db?sslmode=verify-full", nil, TransportVerified, "sslmode=verify-full"},
		{"postgres://h/db", map[string]string{"sslmode": "verify-full"}, TransportVerified, "sslmode=verify-full"},

		{"sqlserver://h?database=d", nil, TransportPlaintext, "encrypt"},
		{"sqlserver://h?database=d&encrypt=disable", nil, TransportPlaintext, "encrypt=disable"},
		{"sqlserver://h?database=d&encrypt=false", nil, TransportPlaintext, "encrypt=false"},
		{"sqlserver://h?database=d&encrypt=true", nil, TransportVerified, "encrypt=true"},
		{"sqlserver://h?database=d&encrypt=true&TrustServerCertificate=true", nil, TransportUnverified, "trustservercertificate=true"},
		{"sqlserver://h?database=d&encrypt=strict", nil, TransportVerified, "encrypt=strict"},
		{"jdbc:sqlserver://h;databaseName=d;encrypt=true;trustServerCertificate=true", nil, TransportUnverified, "trustservercertificate=true"},

		{"oracle://h:1521/S", nil, TransportPlaintext, "ssl"},
		{"oracle://h:1521/S?SSL=true", nil, TransportVerified, "ssl=true"},
		{"oracle://h:1521/S?SSL=true&SSL+VERIFY=false", nil, TransportUnverified, "ssl verify=false"},

		{"clickhouse://h:9000/d", nil, TransportPlaintext, "secure"},
		{"clickhouse://h:9440/d?secure=true", nil, TransportVerified, "secure=true"},
		{"clickhouse://h:9440/d?secure=true&skip_verify=true", nil, TransportUnverified, "skip_verify=true"},

		{"mysql://h:3306/d", nil, TransportPlaintext, "tls"},
		{"mysql://h:3306/d?tls=true", nil, TransportVerified, "tls=true"},
		{"mysql://h:3306/d?tls=skip-verify", nil, TransportUnverified, "tls=skip-verify"},
		{"mysql://h:3306/d?tls=preferred", nil, TransportUnverified, "tls=preferred"},
		{"mysql://h:3306/d?tls=false", nil, TransportPlaintext, "tls=false"},
	}
	for _, c := range cases {
		tr, err := DSNTransport(contract.Connection{URL: c.url, Properties: c.props})
		if err != nil {
			t.Errorf("%s: %v", c.url, err)
			continue
		}
		if tr.Mode != c.mode || !strings.Contains(tr.Setting, c.setting) {
			t.Errorf("%s %v: got %+v, want %s with %q", c.url, c.props, tr, c.mode, c.setting)
		}
	}
}

// Postgres no longer defaults to sslmode=disable: unset, the driver's own
// default (prefer) is asked for explicitly, so PGSSLMODE in the environment
// cannot change what the run records.
func TestPostgresDoesNotDefaultToPlaintext(t *testing.T) {
	_, target, err := dsn(contract.Connection{URL: "postgres://u:p@h:5432/db"})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgx.ParseConfig(target)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TLSConfig == nil {
		t.Fatalf("postgres without an sslmode connects without TLS: %s", strings.ReplaceAll(target, "u:p", "***"))
	}
	if !strings.Contains(target, "sslmode=prefer") {
		t.Fatal("the default sslmode is not stated explicitly")
	}
}

// A sslmode in the connection's properties reaches the driver; one that
// contradicts the URL's is refused.
func TestPostgresSSLModeFromPropertiesReachesTheDriver(t *testing.T) {
	_, target, err := dsn(contract.Connection{URL: "postgres://h/db", Properties: map[string]string{"sslmode": "verify-full"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(target, "sslmode=verify-full") {
		t.Fatalf("properties.sslmode dropped: %s", target)
	}
	if _, _, err := dsn(contract.Connection{URL: "postgres://h/db?sslmode=disable", Properties: map[string]string{"sslmode": "verify-full"}}); err == nil {
		t.Fatal("a URL sslmode contradicting properties.sslmode was accepted")
	}
}

// mysql's tls= reached nothing: the DSN was rebuilt without it, so a
// connection asking for TLS connected in plaintext.
func TestMySQLTLSReachesTheDriver(t *testing.T) {
	for _, v := range []string{"true", "skip-verify", "preferred", "false"} {
		_, target, err := dsn(contract.Connection{URL: "mysql://u:p@h:3306/d?tls=" + v})
		if err != nil {
			t.Fatalf("tls=%s: %v", v, err)
		}
		cfg, err := mysqldriver.ParseDSN(target)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.TLSConfig != v {
			t.Errorf("tls=%s reached the driver as %q", v, cfg.TLSConfig)
		}
	}
	// The verified spellings mysql cdc accepts mean the same here.
	_, target, err := dsn(contract.Connection{URL: "mysql://h:3306/d?ssl-mode=verify_identity"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg, _ := mysqldriver.ParseDSN(target); cfg == nil || cfg.TLSConfig != "true" {
		t.Errorf("ssl-mode=verify_identity did not reach the driver as tls=true")
	}
}

// A TLS setting that is not one of the accepted values is refused, never
// read as a weaker one, and the refusal names the setting, not its value
// (which may be anything an operator pasted).
func TestMalformedDatabaseTLSSettingsAreRefused(t *testing.T) {
	for _, u := range []string{
		"postgres://h/db?sslmode=verify_full",
		"postgres://h/db?sslmode=Require",
		"postgres://h/db?sslmode=disable&sslmode=verify-full",
		"postgres://h/db?SSLMODE=verify-full",
		"sqlserver://h?encrypt=mandatory",
		"sqlserver://h?encrypt=yes",
		"sqlserver://h?encrypt=t",
		"sqlserver://h?encrypt=true&trustservercertificate=yes",
		"sqlserver://h?encrypt=true&Encrypt=false",
		"jdbc:sqlserver://h;encrypt=true;Encrypt=false",
		"oracle://h:1521/S?SSL=enable",
		"oracle://h:1521/S?SSL=true&ssl=false",
		"oracle://h:1521/S?SSL+VERIFY=false",
		"oracle://h:1521/S?connStr=x",
		"clickhouse://h/d?secure",
		"clickhouse://h/d?secure=1",
		"clickhouse://h/d?skip_verify=true",
		"mysql://h/d?tls=custom",
		"mysql://h/d?tls=yes",
		"mysql://h/d?tls=true&ssl-mode=disabled",
		"mysql://h/d?charset=utf8mb4",
	} {
		conn := contract.Connection{URL: u, Properties: map[string]string{"password": "synthetic-secret"}}
		_, _, err := dsn(conn)
		if err == nil {
			t.Errorf("%s was accepted", u)
			continue
		}
		if !strings.HasPrefix(err.Error(), "CONNECTION_UNAVAILABLE: ") || strings.Contains(err.Error(), "synthetic") {
			t.Errorf("%s: %v", u, err)
		}
		if _, terr := DSNTransport(conn); terr == nil {
			t.Errorf("%s: DSNTransport accepted it", u)
		}
	}
}
