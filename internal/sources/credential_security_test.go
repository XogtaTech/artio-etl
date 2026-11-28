package sources

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

func TestMalformedConnectionDoesNotDiscloseCredentials(t *testing.T) {
	conn := contract.Connection{URL: "postgres://alice:synthetic-password@host:bad-port/db?token=synthetic-token"}
	_, _, err := dsn(conn)
	if err == nil {
		t.Fatal("expected invalid port refusal")
	}
	if strings.Contains(err.Error(), "synthetic") || strings.Contains(err.Error(), "alice") {
		t.Fatal("connection parsing error disclosed credentials")
	}
}

func TestDriverConfigurationErrorDoesNotDiscloseCredentials(t *testing.T) {
	conn := contract.Connection{URL: "postgres://alice:synthetic-password@127.0.0.1/db?sslmode=synthetic-invalid-mode"}
	driver, target, err := dsn(conn)
	if err != nil {
		t.Fatal(err)
	}
	// Invalid sslmode fails in the real pgx parser, before any network access.
	db, err := openWithGrace(context.Background(), driver, target, conn)
	if db != nil {
		db.Close()
	}
	if err == nil {
		t.Fatal("expected invalid sslmode refusal")
	}
	if strings.Contains(err.Error(), "synthetic") || strings.Contains(err.Error(), "alice") {
		t.Fatal("driver error disclosed the connection or its credential")
	}
}

func TestLineageNeverFallsBackToCredentialBearingURL(t *testing.T) {
	for _, raw := range []string{
		"postgres://alice:synthetic-password@host:bad-port/db",
		"jdbc:sqlserver://host;UID=alice;PWD=synthetic-password;databaseName=db",
		"jdbc:databricks://host;PWD=synthetic-token;httpPath=/sql/1.0/warehouses/x",
	} {
		ds := datasetOf(contract.Source{Mode: "table", Table: "orders"}, contract.Connection{URL: raw})
		if strings.Contains(ds.Namespace, "synthetic") || strings.Contains(ds.Namespace, "alice") {
			t.Fatal("lineage disclosed connection credentials")
		}
	}
}

func TestJDBCFailurePreservesOnlySafeErrorClasses(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		err := jdbcFailure("READ_FAILED", fmt.Errorf("synthetic-secret: %w", cause))
		if !errors.Is(err, cause) || strings.Contains(err.Error(), "synthetic") {
			t.Fatal("safe cancellation identity was lost or private error text leaked")
		}
	}
	err := jdbcFailure("READ_FAILED", errors.New("password authentication failed for synthetic-user"))
	if !strings.Contains(err.Error(), "authentication failed") || strings.Contains(err.Error(), "synthetic") {
		t.Fatal("authentication classification was lost or the identity leaked")
	}
}
