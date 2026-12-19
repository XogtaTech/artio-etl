package snowflake

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sf "github.com/snowflakedb/gosnowflake/v2"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// failure turns a driver error into one that never carries the connection
// string or a row.
func failure(what string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("%s: %w", what, context.Canceled)
	}
	var se *sf.SnowflakeError
	if errors.As(err, &se) {
		return fmt.Errorf("%s: %s (Snowflake error %d)", what, scrub(se.Message), se.Number)
	}
	return fmt.Errorf("%s: %s", what, scrub(err.Error()))
}

func scrub(s string) string {
	if i := strings.Index(s, "snowflake://"); i >= 0 {
		return s[:i] + "(connection string withheld)"
	}
	return s
}

func isNotExist(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "does not exist")
}

// classify turns an error of a statement into a typed one where the message
// says what is wrong that a retry will not cure, and a plain one (retried by
// the stream) where it does not.
func classify(err error, what string) error {
	if err == nil || cdc.IsFatal(err) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	msg := err.Error()
	var se *sf.SnowflakeError
	if errors.As(err, &se) {
		msg = se.Message
	}
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "no active warehouse"):
		return checkWarehouse("")
	case strings.Contains(low, "change tracking") && (strings.Contains(low, "not enabled") || strings.Contains(low, "not turned on") || strings.Contains(low, "is not on") || strings.Contains(low, "must be enabled")):
		return cdc.Errorf(cdc.ErrChangeTrackingOff, "%s: change tracking is off on the table (Snowflake says: %s). Run ALTER TABLE <table> SET CHANGE_TRACKING = TRUE", what, scrub(msg))
	case strings.Contains(low, "time travel data is not available"),
		strings.Contains(low, "beyond the allowed time travel"),
		strings.Contains(low, "exceeds the time travel"),
		strings.Contains(low, "before change tracking was"),
		strings.Contains(low, "earlier than the") && strings.Contains(low, "change tracking"),
		strings.Contains(low, "outside of the time travel"):
		return cdc.Errorf(cdc.ErrPositionUnavailable,
			"%s: the position is older than the table's time travel keeps, or older than change tracking on it (Snowflake says: %s). "+
				"The retention is DATA_RETENTION_TIME_IN_DAYS (ALTER TABLE <table> SET DATA_RETENTION_TIME_IN_DAYS = <days>). "+
				"Read the table again with snapshot \"when-needed\" or empty the target", what, scrub(msg))
	case strings.Contains(low, "insufficient privileges"):
		return cdc.Errorf(cdc.ErrPrivilege,
			"%s: the role cannot read the table (Snowflake says: %s). Grant it USAGE on the database and schema and SELECT on the table, and USAGE on the warehouse", what, scrub(msg))
	}
	return failure(what, err)
}
