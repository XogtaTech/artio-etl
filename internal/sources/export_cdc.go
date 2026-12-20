package sources

import (
	"github.com/xogtatech/artio-etl/internal/cdc"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// FieldsFromArrowSchema reads an Arrow schema as the frame fields a scan of it
// would produce.
func FieldsFromArrowSchema(s *arrow.Schema) ([]frame.Field, error) { return fieldsFromArrowSchema(s) }

// ParseText reads a driver's text for a value into the field's type, as a
// JDBC read does: an unreadable value is null.
func ParseText(s string, f frame.Field) frame.Value { return parseIntoField(s, f) }

// PostgresDSN is the pgx connection string for a Postgres connection, built
// the way a JDBC read builds it: the same URL dialects, the same credential
// rules, the same sslmode default, so a cdc source and a table read of one
// connection reach the same server the same way.
func PostgresDSN(c contract.Connection) (string, error) {
	driver, target, err := dsn(c)
	if err != nil {
		return "", err
	}
	if driver != "pgx" {
		return "", cdc.Errorf(cdc.ErrUnsupportedConnection, "a postgres cdc source needs a postgres connection URL")
	}
	return target, nil
}
