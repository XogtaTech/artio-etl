package oracle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/sijms/go-ora/v2/network"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// catalogRows is everything the connector asks the database before it starts,
// as plain values: the rows of V$DATABASE, SESSION_PRIVS, ALL_TAB_COLS and
// their neighbours. Reading them is readCatalog; judging them is check, which
// is pure, so every refusal is tested on rows recorded from a real database
// (testdata/*.json) without one.
type catalogRows struct {
	// V$DATABASE
	DBName     string `json:"dbName"`
	LogMode    string `json:"logMode"`
	SuppMin    string `json:"suppMin"`
	SuppAll    bool   `json:"suppAll"`
	SuppPK     bool   `json:"suppPK"`
	CDB        bool   `json:"cdb"`
	CurrentSCN uint64 `json:"currentSCN"`
	// The session: SYS_CONTEXT('USERENV', ...).
	User      string `json:"user"`
	Container string `json:"container"`
	ConID     int    `json:"conID"`
	Charset   string `json:"charset"`
	// The pluggable database the document names, from V$PDBS.
	PDB *pdbRow `json:"pdb,omitempty"`

	// What the login can do.
	SessionPrivs []string `json:"sessionPrivs"`
	// ViewsDenied are the dictionary views a probe query could not read.
	ViewsDenied []string `json:"viewsDenied"`
	// LogMinerExec says DBMS_LOGMNR can be called.
	LogMinerExec bool `json:"logMinerExec"`

	Table tableRows `json:"table"`
}

type pdbRow struct {
	Name     string `json:"name"`
	ConID    int    `json:"conID"`
	OpenMode string `json:"openMode"`
}

type tableRows struct {
	Found     bool      `json:"found"`
	ObjectID  int64     `json:"objectID"`
	Kind      string    `json:"kind"` // OBJECT_TYPE
	Temporary bool      `json:"temporary"`
	Columns   []colInfo `json:"columns"`
	PK        []string  `json:"pk"`
	// LogGroups are LOG_GROUP_TYPE of ALL_LOG_GROUPS for the table.
	LogGroups []string `json:"logGroups"`
	// SelectDenied and FlashbackDenied are the ORA- code a probe of the
	// snapshot query met, 0 when it ran.
	SelectDenied    int `json:"selectDenied"`
	FlashbackDenied int `json:"flashbackDenied"`
}

// requirements are what the document asks of the table.
type requirements struct {
	Owner, Table string
	PDB          string
	Keys         []string
	Declared     map[string]string
}

func (r requirements) qualified() string { return r.Owner + "." + r.Table }

// wants says the block projects the column (or merges on it).
func (r requirements) wants(name string) bool {
	for d := range r.Declared {
		if strings.EqualFold(d, name) {
			return true
		}
	}
	for _, k := range r.Keys {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
}

// hasAllColumns: the table logs every column on every change.
func (c catalogRows) hasAllColumns() bool {
	if c.SuppAll {
		return true
	}
	for _, g := range c.Table.LogGroups {
		if g == "ALL COLUMN LOGGING" {
			return true
		}
	}
	return false
}

func (c catalogRows) hasPriv(p string) bool {
	for _, s := range c.SessionPrivs {
		if strings.EqualFold(s, p) {
			return true
		}
	}
	return false
}

func (c catalogRows) denied(view string) bool {
	for _, v := range c.ViewsDenied {
		if strings.EqualFold(v, view) {
			return true
		}
	}
	return false
}

// miningViews are the dictionary views a cycle reads; the user needs SELECT on
// each (SELECT_CATALOG_ROLE has them all).
var miningViews = []string{"V$DATABASE", "V$LOG", "V$LOGFILE", "V$ARCHIVED_LOG", "V$TRANSACTION", "V$LOCKED_OBJECT", "V$LOGMNR_CONTENTS"}

// tableConID is the container the table is in, as V$ views number it: the
// named pluggable database, else the one the session is in.
func (c catalogRows) tableConID() int {
	if c.PDB != nil {
		return c.PDB.ConID
	}
	return c.ConID
}

// check judges the rows against the requirements, in the order an operator
// fixes them: where LogMiner can run, the log mode, the supplemental logging,
// the login's privileges, then the table.
func check(c catalogRows, r requirements) error {
	if err := checkEnv(c, r); err != nil {
		return err
	}
	return checkTable(c, r)
}

func (c catalogRows) user() string {
	if c.User == "" {
		return "<the connector's user>"
	}
	return c.User
}

// checkEnv is what does not depend on the table.
func checkEnv(c catalogRows, r requirements) error {

	// A container database is mined from CDB$ROOT.
	if c.CDB && !strings.EqualFold(c.Container, "CDB$ROOT") {
		return cdc.Errorf(cdc.ErrContainer,
			"the connection is to the pluggable database %s of the container database %s. This connector mines a container database from CDB$ROOT, with a common user "+
				"that sees every container's redo and open transactions: connect to the CDB's own service (not %s's), name the pluggable database in the document's \"pdb\" field, "+
				"and use a common user, e.g. as SYSDBA in CDB$ROOT: CREATE USER C##SNOOK IDENTIFIED BY <password> CONTAINER=ALL; "+
				"GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE, SELECT ANY TRANSACTION, FLASHBACK ANY TABLE, SELECT ANY TABLE TO C##SNOOK CONTAINER=ALL; "+
				"GRANT EXECUTE ON SYS.DBMS_LOGMNR TO C##SNOOK CONTAINER=ALL",
			c.Container, c.DBName, c.Container)
	}
	if r.PDB != "" {
		switch {
		case !c.CDB:
			return cdc.Errorf(cdc.ErrOptionInvalid, "option \"pdb\" of the oracle driver is %q, but %s is not a container database; leave it out", r.PDB, c.DBName)
		case c.PDB == nil:
			return cdc.Errorf(cdc.ErrContainer,
				"the container database %s has no pluggable database named %s that %s can see (SELECT NAME, OPEN_MODE FROM V$PDBS lists them). "+
					"A common user sees the V$ rows of a pluggable database, its open transactions among them, only when granted: ALTER USER %s SET CONTAINER_DATA = ALL CONTAINER = CURRENT",
				c.DBName, r.PDB, c.user(), c.user())
		case !strings.HasPrefix(c.PDB.OpenMode, "READ"):
			return cdc.Errorf(cdc.ErrContainer, "the pluggable database %s is %s; open it with ALTER PLUGGABLE DATABASE %s OPEN", c.PDB.Name, c.PDB.OpenMode, c.PDB.Name)
		}
	}

	if !strings.EqualFold(c.LogMode, "ARCHIVELOG") {
		return cdc.Errorf(cdc.ErrArchivelog,
			"database %s is in %s mode: LogMiner reads the archived copies of the redo, and the online logs are overwritten without them. "+
				"As SYSDBA: SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;",
			c.DBName, c.LogMode)
	}
	if !strings.EqualFold(c.SuppMin, "YES") && !strings.EqualFold(c.SuppMin, "IMPLICIT") {
		return cdc.Errorf(cdc.ErrSupplementalLogging,
			"minimal supplemental logging is off on database %s, so the redo does not carry what LogMiner needs to rebuild a row change. As SYSDBA: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;", c.DBName)
	}

	return checkPrivileges(c, r)
}

// checkPrivileges is what the login must be allowed to do.
func checkPrivileges(c catalogRows, r requirements) error {
	user := c.user()
	var grants []string
	if !c.hasPriv("CREATE SESSION") {
		grants = append(grants, "GRANT CREATE SESSION TO "+user)
	}
	if !c.hasPriv("LOGMINING") {
		grants = append(grants, "GRANT LOGMINING TO "+user)
	}
	if !c.LogMinerExec {
		grants = append(grants, "GRANT EXECUTE ON SYS.DBMS_LOGMNR TO "+user)
	}
	var views []string
	for _, v := range miningViews {
		if c.denied(v) {
			views = append(views, strings.Replace(v, "$", "_$", 1))
		}
	}
	for _, v := range views {
		grants = append(grants, "GRANT SELECT ON SYS."+v+" TO "+user)
	}
	if r.PDB != "" && !c.hasPriv("SET CONTAINER") {
		grants = append(grants, "GRANT SET CONTAINER TO "+user+" CONTAINER=ALL")
	}
	if len(grants) > 0 {
		return cdc.Errorf(cdc.ErrPrivilege,
			"%s lacks privileges the connector needs. As a privileged user: %s;  (GRANT SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE TO %s covers the dictionary views and DBMS_LOGMNR in one go)",
			user, strings.Join(grants, "; "), user)
	}
	return nil
}

// checkTable is what the table must be and provide.
func checkTable(c catalogRows, r requirements) error {
	user := c.user()
	t := c.Table
	if !t.Found || (t.Kind != "" && t.Kind != "TABLE") {
		what := "does not exist, or is not visible to " + user
		if t.Found {
			what = "is a " + strings.ToLower(t.Kind) + ", not a table"
		}
		return cdc.Errorf(cdc.ErrTableNotFound, "%s %s. A change stream follows a table; if it exists, GRANT SELECT ON %s TO %s", r.qualified(), what, r.qualified(), user)
	}
	if t.Temporary {
		return cdc.Errorf(cdc.ErrTableNotFound, "%s is a temporary table, whose rows are private to a session and not in the redo", r.qualified())
	}
	if t.SelectDenied != 0 {
		return cdc.Errorf(cdc.ErrPrivilege, "%s cannot read %s (ORA-%05d). The snapshot reads it: GRANT SELECT ON %s TO %s", user, r.qualified(), t.SelectDenied, r.qualified(), user)
	}
	if t.FlashbackDenied != 0 {
		return cdc.Errorf(cdc.ErrPrivilege,
			"%s cannot read %s as of an SCN (ORA-%05d), which the snapshot does to get a consistent copy without a lock. GRANT FLASHBACK ON %s TO %s",
			user, r.qualified(), t.FlashbackDenied, r.qualified(), user)
	}

	keys := r.Keys
	if len(keys) == 0 {
		keys = t.PK
	}
	if len(keys) == 0 {
		return cdc.Errorf(cdc.ErrNoKey, "%s has no primary key and the target names no merge key, so a change cannot be matched to a row", r.qualified())
	}
	for _, k := range keys {
		found := false
		for _, col := range t.Columns {
			if strings.EqualFold(col.Name, k) && !col.Hidden {
				found = true
			}
		}
		if !found {
			return cdc.Errorf(cdc.ErrColumnNotFound, "the merge key %q is not a column of %s", k, r.qualified())
		}
	}

	if !c.hasAllColumns() {
		covered := ""
		if c.SuppPK || containsStr(t.LogGroups, "PRIMARY KEY LOGGING") {
			covered = " Primary key logging is on, which covers the merge key but not the rest of the row: an update would carry only the columns it changed, and the target holds whole rows."
		}
		return cdc.Errorf(cdc.ErrSupplementalLogging,
			"%s does not log every column. Without it an update names only the columns it changed and a delete only the key, and the connector cannot rebuild the row the target needs.%s "+
				"As %s or the table's owner: ALTER TABLE %s ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;",
			r.qualified(), covered, "a privileged user", r.qualified())
	}
	return nil
}

func containsStr(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// ---- reading ---------------------------------------------------------------

// querier is what *sql.DB and *sql.Conn share.
type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// oraCode is the ORA- number of a driver error, or 0.
func oraCode(err error) int {
	var oe *network.OracleError
	if errors.As(err, &oe) {
		return oe.ErrCode
	}
	return 0
}

// oraText is the error's message without the connection details.
func oraText(err error) string {
	var oe *network.OracleError
	if errors.As(err, &oe) {
		return strings.TrimSpace(oe.ErrMsg)
	}
	return err.Error()
}

// readCatalog asks the database. mine is the connection LogMiner runs on
// (CDB$ROOT for a container database); data reads the table (the pluggable
// database's session, or the same pool).
func readCatalog(ctx context.Context, mine, data querier, r requirements) (catalogRows, error) {
	var c catalogRows
	var suppAll, suppPK, cdb string
	err := mine.QueryRowContext(ctx, `SELECT NAME, LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL, SUPPLEMENTAL_LOG_DATA_PK, CDB, CURRENT_SCN FROM V$DATABASE`).
		Scan(&c.DBName, &c.LogMode, &c.SuppMin, &suppAll, &suppPK, &cdb, &c.CurrentSCN)
	dbDenied := false
	if err != nil {
		if oraCode(err) != 942 && oraCode(err) != 1031 {
			return c, fmt.Errorf("reading V$DATABASE: %s", oraText(err))
		}
		// Nothing about the database is readable: what the login has and
		// lacks is the whole answer.
		dbDenied = true
	}
	c.SuppAll, c.SuppPK, c.CDB = suppAll == "YES", suppPK == "YES", cdb == "YES"

	if err := mine.QueryRowContext(ctx, `SELECT SYS_CONTEXT('USERENV','SESSION_USER'), SYS_CONTEXT('USERENV','CON_NAME'), NVL(TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID')),0) FROM DUAL`).
		Scan(&c.User, &c.Container, &c.ConID); err != nil {
		return c, fmt.Errorf("reading the session: %s", oraText(err))
	}
	if err := mine.QueryRowContext(ctx, `SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER = 'NLS_CHARACTERSET'`).Scan(&c.Charset); err != nil {
		return c, fmt.Errorf("reading the database character set: %s", oraText(err))
	}
	_ = dbDenied
	rows, err := mine.QueryContext(ctx, `SELECT PRIVILEGE FROM SESSION_PRIVS`)
	if err != nil {
		return c, fmt.Errorf("reading SESSION_PRIVS: %s", oraText(err))
	}
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			rows.Close()
			return c, err
		}
		c.SessionPrivs = append(c.SessionPrivs, p)
	}
	rows.Close()
	sort.Strings(c.SessionPrivs)
	for _, v := range miningViews {
		if _, err := mine.ExecContext(ctx, "BEGIN FOR r IN (SELECT 1 FROM "+v+" WHERE 1 = 0) LOOP NULL; END LOOP; END;"); err != nil {
			// V$LOGMNR_CONTENTS answers ORA-01306 (no LogMiner session yet)
			// when the login may read it.
			if oraCode(err) == 1306 && v == "V$LOGMNR_CONTENTS" {
				continue
			}
			if code := oraCode(err); code == 942 || code == 1031 || code == 6550 {
				c.ViewsDenied = append(c.ViewsDenied, v)
				continue
			}
			return c, fmt.Errorf("reading %s: %s", v, oraText(err))
		}
	}
	// DBMS_LOGMNR callable? END_LOGMNR with no session open raises ORA-01307,
	// which is the answer yes; a compile error (PLS-00201) is the answer no.
	if _, err := mine.ExecContext(ctx, `BEGIN DBMS_LOGMNR.END_LOGMNR; EXCEPTION WHEN OTHERS THEN IF SQLCODE <> -1307 THEN RAISE; END IF; END;`); err != nil {
		if code := oraCode(err); code != 6550 && code != 1031 && code != 6598 {
			return c, fmt.Errorf("probing DBMS_LOGMNR: %s", oraText(err))
		}
	} else {
		c.LogMinerExec = true
	}

	if dbDenied {
		return c, checkPrivileges(c, r)
	}
	if r.PDB != "" && c.CDB {
		var p pdbRow
		err := mine.QueryRowContext(ctx, `SELECT NAME, CON_ID, OPEN_MODE FROM V$PDBS WHERE UPPER(NAME) = UPPER(:1)`, r.PDB).Scan(&p.Name, &p.ConID, &p.OpenMode)
		switch {
		case err == nil:
			c.PDB = &p
		case errors.Is(err, sql.ErrNoRows):
		case oraCode(err) == 942 || oraCode(err) == 1031:
			return c, cdc.Errorf(cdc.ErrPrivilege, "%s cannot read V$PDBS, which names the pluggable database. As a privileged user: GRANT SELECT ON SYS.V_$PDBS TO %s", c.user(), c.user())
		default:
			return c, fmt.Errorf("reading V$PDBS: %s", oraText(err))
		}
	}
	// A refusal that does not depend on the table is reported before it is
	// read: the table may not even be reachable from here.
	if err := checkEnv(c, r); err != nil {
		return c, err
	}
	if err := readTable(ctx, data, r, &c.Table); err != nil {
		return c, err
	}
	return c, nil
}

// readTable reads the table's definition, key, logging and what the login can
// do with it, from the session that sees it.
func readTable(ctx context.Context, q querier, r requirements, t *tableRows) error {
	err := q.QueryRowContext(ctx, `SELECT OBJECT_TYPE, OBJECT_ID FROM ALL_OBJECTS WHERE OWNER = :1 AND OBJECT_NAME = :2 AND OBJECT_TYPE IN ('TABLE','VIEW','SYNONYM','MATERIALIZED VIEW') ORDER BY DECODE(OBJECT_TYPE, 'TABLE', 0, 1) FETCH FIRST 1 ROWS ONLY`,
		r.Owner, r.Table).Scan(&t.Kind, &t.ObjectID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading ALL_OBJECTS: %s", oraText(err))
	}
	t.Found = true
	var temp string
	if err := q.QueryRowContext(ctx, `SELECT TEMPORARY FROM ALL_TABLES WHERE OWNER = :1 AND TABLE_NAME = :2`, r.Owner, r.Table).Scan(&temp); err == nil {
		t.Temporary = temp == "Y"
	}
	rows, err := q.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, NVL(DATA_PRECISION, -1000), NVL(DATA_SCALE, -1000), NVL(CHAR_LENGTH, 0), NVL(DATA_LENGTH, 0),
		NVL(SEGMENT_COLUMN_ID, 0), NVL(COLUMN_ID, 0), VIRTUAL_COLUMN, HIDDEN_COLUMN
		FROM ALL_TAB_COLS WHERE OWNER = :1 AND TABLE_NAME = :2 ORDER BY NVL(SEGMENT_COLUMN_ID, 0), COLUMN_NAME`, r.Owner, r.Table)
	if err != nil {
		return fmt.Errorf("reading ALL_TAB_COLS: %s", oraText(err))
	}
	for rows.Next() {
		var c colInfo
		var virt, hid string
		if err := rows.Scan(&c.Name, &c.Type, &c.Precision, &c.Scale, &c.CharLen, &c.DataLen, &c.SegCol, &c.ColID, &virt, &hid); err != nil {
			rows.Close()
			return err
		}
		c.Virtual, c.Hidden = virt == "YES", hid == "YES"
		t.Columns = append(t.Columns, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("reading ALL_TAB_COLS: %s", oraText(err))
	}
	rows, err = q.QueryContext(ctx, `SELECT cc.COLUMN_NAME FROM ALL_CONSTRAINTS c JOIN ALL_CONS_COLUMNS cc ON cc.OWNER = c.OWNER AND cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME
		WHERE c.OWNER = :1 AND c.TABLE_NAME = :2 AND c.CONSTRAINT_TYPE = 'P' ORDER BY cc.POSITION`, r.Owner, r.Table)
	if err != nil {
		return fmt.Errorf("reading the primary key: %s", oraText(err))
	}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return err
		}
		t.PK = append(t.PK, n)
	}
	rows.Close()
	rows, err = q.QueryContext(ctx, `SELECT DISTINCT LOG_GROUP_TYPE FROM ALL_LOG_GROUPS WHERE OWNER = :1 AND TABLE_NAME = :2`, r.Owner, r.Table)
	if err != nil {
		return fmt.Errorf("reading ALL_LOG_GROUPS: %s", oraText(err))
	}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			rows.Close()
			return err
		}
		t.LogGroups = append(t.LogGroups, n)
	}
	rows.Close()
	sort.Strings(t.LogGroups)

	qn := quoteName(r.Owner) + "." + quoteName(r.Table)
	if _, err := q.ExecContext(ctx, "BEGIN FOR r IN (SELECT 1 FROM "+qn+" WHERE 1 = 0) LOOP NULL; END LOOP; END;"); err != nil {
		t.SelectDenied = max(oraCode(err), 1)
		return nil
	}
	var scn uint64
	if err := q.QueryRowContext(ctx, `SELECT CURRENT_SCN FROM V$DATABASE`).Scan(&scn); err != nil {
		scn = 1
	}
	if _, err := q.ExecContext(ctx, fmt.Sprintf("BEGIN FOR r IN (SELECT 1 FROM %s AS OF SCN %d WHERE 1 = 0) LOOP NULL; END LOOP; END;", qn, scn)); err != nil {
		// ORA-01555 (snapshot too old), ORA-01466 (the table was altered a
		// moment ago) and ORA-08181 are about the SCN, not the privilege; only
		// a refusal counts here.
		if code := oraCode(err); code == 1031 || code == 942 {
			t.FlashbackDenied = code
		}
	}
	return nil
}

// quoteName quotes an identifier for SQL.
func quoteName(n string) string { return `"` + strings.ReplaceAll(n, `"`, `""`) + `"` }
