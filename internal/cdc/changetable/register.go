package changetable

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// captureStaleAfter is how long a registration's SYNCHTIME may stand still
// before the capture is taken to be down. ASN Capture advances it at every
// commit interval (30 seconds by default) whether or not the source changed.
// A variable so tests can shorten it.
var captureStaleAfter = 10 * time.Minute

// registerTable is where SQL Replication keeps what it captures, in the
// default capture schema. A capture schema other than ASN is used by naming
// changeTable, which skips the lookup.
const registerTable = "ASN.IBMSNAP_REGISTER"

// checkRegister reads the source's registration from ASN.IBMSNAP_REGISTER. It
// resolves the change table when the document did not name it, fills the
// before-image prefix the registration was made with, and refuses, with what
// to run, when the source is not registered or Capture is not running.
func (c *conn) checkRegister(ctx context.Context) error {
	owner, name, _ := strings.Cut(c.cfg.Table, ".")
	q := "SELECT PHYS_CHANGE_OWNER, PHYS_CHANGE_TABLE, BEFORE_IMG_PREFIX, STATE, SYNCHTIME, CURRENT_TIMESTAMP FROM " + registerTable + // nosemgrep: go.lang.security.audit.database.string-formatted-query.string-formatted-query -- the table is a constant and values are bound with param(n)
		" WHERE SOURCE_OWNER = " + c.dial.param(1) + " AND SOURCE_TABLE = " + c.dial.param(2) + " AND GLOBAL_RECORD = 'N'"
	var cdOwner, cdTable, prefix, state sql.NullString
	var synch, now sql.NullTime
	err := c.db.QueryRowContext(ctx, q, owner, name).Scan(&cdOwner, &cdTable, &prefix, &state, &synch, &now)
	switch {
	case err == sql.ErrNoRows:
		return cdc.Errorf(cdc.ErrNotRegistered,
			"%s is not registered for SQL Replication capture: %s has no row for it. Register it and start Capture: "+
				"in ASNCLP, SET SERVER CAPTURE TO DB <database>; SET CAPTURE SCHEMA SOURCE ASN; "+
				"CREATE REGISTRATION (%s.%s) DIFFERENTIAL REFRESH STAGE <cd_owner>.CD%s (OPTIONS INCLUDE BEFORE IMAGE PREFIX X) "+
				"(statement names as in the ASNCLP reference for your DB2 version), then run asncap capture_server=<database> capture_schema=ASN. "+
				"If the capture schema is not ASN, name the change table in the document (changeTable) and this check is skipped",
			c.cfg.Table, registerTable, owner, name, name)
	case err != nil && missingObject(err):
		if c.lay.changeTable != "" {
			c.log.Info("the SQL Replication register table is not readable; not checking that Capture runs", "table", registerTable)
			return nil
		}
		return cdc.Errorf(cdc.ErrNotRegistered,
			"%s does not exist or is not readable by this login, so the CD table of %s cannot be looked up. "+
				"Create the SQL Replication control tables (ASNCLP CREATE CONTROL TABLES FOR CAPTURE SERVER), register the table and start asncap, "+
				"or name the CD table in the document (changeTable)", registerTable, c.cfg.Table)
	case err != nil:
		return failure("reading "+registerTable, err)
	}
	if st := strings.TrimSpace(state.String); st != "" && st != "A" {
		return c.notRunning("its registration is in state " + st + " (A is active)")
	}
	// The database's own clock, read in the same statement: SYNCHTIME is a
	// timestamp without a zone in the server's local time, so it is only
	// comparable with the server's idea of now.
	age := time.Since(synch.Time)
	if now.Valid {
		age = now.Time.Sub(synch.Time)
	}
	if synch.Valid && age > captureStaleAfter {
		return c.notRunning(fmt.Sprintf("its registration (SYNCHTIME %s) has not advanced for %s", synch.Time.Format("2006-01-02 15:04:05"), age.Round(time.Second)))
	}
	if c.lay.changeTable == "" {
		o, t := strings.TrimSpace(cdOwner.String), strings.TrimSpace(cdTable.String)
		if t == "" {
			return cdc.Errorf(cdc.ErrNotRegistered, "the registration of %s in %s names no change table (PHYS_CHANGE_TABLE is empty)", c.cfg.Table, registerTable)
		}
		c.lay.changeTable = t
		if o != "" {
			c.lay.changeTable = o + "." + t
		}
		c.log.Info("resolved the CD table from the register", "changeTable", c.lay.changeTable)
	}
	if c.lay.beforePrefix == "" && !c.lay.beforeRow {
		c.lay.beforePrefix = strings.TrimSpace(prefix.String)
	}
	return nil
}

func (c *conn) notRunning(why string) error {
	return cdc.Errorf(cdc.ErrCaptureNotRunning,
		"SQL Replication Capture is not running for %s: %s. Start it with: asncap capture_server=<database> capture_schema=ASN "+
			"(check ASN.IBMSNAP_TRACE and the Capture log for why it stopped, and asnccmd capture_server=<database> status for its threads)", c.cfg.Table, why)
}
