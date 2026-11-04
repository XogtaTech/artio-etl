package oracle

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// loadRecorded reads the dictionary rows recorded from a live Oracle Free 23ai
// (TestLiveReadCatalogAndRecord with SNOOK_CDC_ORACLE_RECORD=testdata).
func loadRecorded(t *testing.T) catalogRows {
	t.Helper()
	raw, err := os.ReadFile("testdata/free23_catalog.json")
	if err != nil {
		t.Fatal(err)
	}
	var c catalogRows
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func recordedReq() requirements {
	return requirements{Owner: "C##SNOOKCDC", Table: "CAT_T", PDB: "FREEPDB1", Declared: map[string]string{"id": "bigint", "customer": "string"}}
}

func TestRecordedDatabasePassesEveryCheck(t *testing.T) {
	c := loadRecorded(t)
	if err := check(c, recordedReq()); err != nil {
		t.Fatalf("%v", err)
	}
	if c.Table.ObjectID == 0 || len(c.Table.Columns) != 5 || c.Table.Columns[0].SegCol != 1 || c.Table.Columns[1].Type != "VARCHAR2" {
		t.Errorf("recorded table = %+v", c.Table)
	}
	// The recorded logs plan cleanly from the first of them to a later SCN.
	raw, err := os.ReadFile("testdata/free23_logs.json")
	if err != nil {
		t.Fatal(err)
	}
	var logs []logFile
	if err := json.Unmarshal(raw, &logs); err != nil || len(logs) == 0 {
		t.Fatalf("%v %v", logs, err)
	}
	last := logs[len(logs)-1]
	if _, err := planLogs(logs, last.FirstSCN, last.FirstSCN+10); err != nil {
		t.Errorf("planning from the newest log's first SCN: %v", err)
	}
	if _, err := planLogs(logs, 1000, last.FirstSCN+10); cdc.CodeOf(err) != cdc.ErrPositionUnavailable {
		t.Errorf("planning from before the oldest log: %v", err)
	}
}

// Each refusal is the recorded rows with one thing changed, as the database
// would answer after it.
func TestEveryPrerequisiteIsRefusedWithTheStatementThatFixesIt(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(c *catalogRows, r *requirements)
		code   string
		want   []string
	}{
		"noarchivelog": {func(c *catalogRows, r *requirements) { c.LogMode = "NOARCHIVELOG" }, cdc.ErrArchivelog,
			[]string{"NOARCHIVELOG", "SHUTDOWN IMMEDIATE", "STARTUP MOUNT", "ALTER DATABASE ARCHIVELOG", "ALTER DATABASE OPEN"}},
		"no minimal supplemental logging": {func(c *catalogRows, r *requirements) { c.SuppMin = "NO" }, cdc.ErrSupplementalLogging,
			[]string{"ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;"}},
		"implicit minimal logging is enough": {func(c *catalogRows, r *requirements) { c.SuppMin = "IMPLICIT" }, "", nil},
		"table logs nothing": {func(c *catalogRows, r *requirements) { c.Table.LogGroups = nil }, cdc.ErrSupplementalLogging,
			[]string{"ALTER TABLE C##SNOOKCDC.CAT_T ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"}},
		"table logs the key only": {func(c *catalogRows, r *requirements) { c.Table.LogGroups = []string{"PRIMARY KEY LOGGING"} }, cdc.ErrSupplementalLogging,
			[]string{"Primary key logging is on", "ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"}},
		"database logs every column": {func(c *catalogRows, r *requirements) { c.Table.LogGroups = nil; c.SuppAll = true }, "", nil},
		"no LOGMINING": {func(c *catalogRows, r *requirements) { c.SessionPrivs = []string{"CREATE SESSION", "SET CONTAINER"} }, cdc.ErrPrivilege,
			[]string{"GRANT LOGMINING TO "}},
		"no execute on DBMS_LOGMNR": {func(c *catalogRows, r *requirements) { c.LogMinerExec = false }, cdc.ErrPrivilege,
			[]string{"GRANT EXECUTE ON SYS.DBMS_LOGMNR TO "}},
		"cannot read the v$ views": {func(c *catalogRows, r *requirements) { c.ViewsDenied = []string{"V$LOG", "V$TRANSACTION"} }, cdc.ErrPrivilege,
			[]string{"GRANT SELECT ON SYS.V_$LOG TO ", "GRANT SELECT ON SYS.V_$TRANSACTION TO ", "SELECT_CATALOG_ROLE"}},
		"no SET CONTAINER": {func(c *catalogRows, r *requirements) { c.SessionPrivs = []string{"CREATE SESSION", "LOGMINING"} }, cdc.ErrPrivilege,
			[]string{"GRANT SET CONTAINER TO "}},
		"connected to a pluggable database": {func(c *catalogRows, r *requirements) { c.Container = "FREEPDB1"; c.ConID = 3 }, cdc.ErrContainer,
			[]string{"FREEPDB1", "CDB$ROOT", "common user", `"pdb" field`, "CREATE USER C##", "CONTAINER=ALL"}},
		"pdb named for a non-container database": {func(c *catalogRows, r *requirements) { c.CDB = false; c.Container = "ORCL"; c.PDB = nil }, cdc.ErrOptionInvalid,
			[]string{`"pdb"`}},
		"pdb not visible": {func(c *catalogRows, r *requirements) { c.PDB = nil }, cdc.ErrContainer,
			[]string{"CONTAINER_DATA = ALL CONTAINER = CURRENT", "V$PDBS"}},
		"pdb closed": {func(c *catalogRows, r *requirements) { c.PDB.OpenMode = "MOUNTED" }, cdc.ErrContainer,
			[]string{"ALTER PLUGGABLE DATABASE FREEPDB1 OPEN"}},
		"a table in root of a container database": {func(c *catalogRows, r *requirements) { r.PDB = ""; c.PDB = nil }, "", nil},
		"non-container database":                  {func(c *catalogRows, r *requirements) { c.CDB = false; c.Container = "ORCL"; c.PDB = nil; r.PDB = "" }, "", nil},
		"table missing": {func(c *catalogRows, r *requirements) { c.Table = tableRows{} }, cdc.ErrTableNotFound,
			[]string{"C##SNOOKCDC.CAT_T", "GRANT SELECT ON"}},
		"table is a view":    {func(c *catalogRows, r *requirements) { c.Table.Kind = "VIEW" }, cdc.ErrTableNotFound, []string{"is a view, not a table"}},
		"table is temporary": {func(c *catalogRows, r *requirements) { c.Table.Temporary = true }, cdc.ErrTableNotFound, []string{"temporary"}},
		"cannot select the table": {func(c *catalogRows, r *requirements) { c.Table.SelectDenied = 942 }, cdc.ErrPrivilege,
			[]string{"ORA-00942", "GRANT SELECT ON C##SNOOKCDC.CAT_T TO "}},
		"cannot flash the table back": {func(c *catalogRows, r *requirements) { c.Table.FlashbackDenied = 1031 }, cdc.ErrPrivilege,
			[]string{"as of an SCN", "GRANT FLASHBACK ON C##SNOOKCDC.CAT_T TO "}},
		"no key":                          {func(c *catalogRows, r *requirements) { c.Table.PK = nil }, cdc.ErrNoKey, []string{"no primary key"}},
		"no key but the target names one": {func(c *catalogRows, r *requirements) { c.Table.PK = nil; r.Keys = []string{"customer"} }, "", nil},
		"a merge key that is no column":   {func(c *catalogRows, r *requirements) { r.Keys = []string{"nope"} }, cdc.ErrColumnNotFound, []string{`"nope"`}},
	} {
		t.Run(name, func(t *testing.T) {
			c, r := loadRecorded(t), recordedReq()
			if c.PDB != nil {
				p := *c.PDB
				c.PDB = &p
			}
			tc.mutate(&c, &r)
			err := check(c, r)
			if tc.code == "" {
				if err != nil {
					t.Fatalf("refused a good setup: %v", err)
				}
				return
			}
			if cdc.CodeOf(err) != tc.code {
				t.Fatalf("err = %v, want %s", err, tc.code)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("the message lacks %q:\n%s", w, err)
				}
			}
		})
	}
}

// The checks run in the order an operator fixes things: the database, then
// the login, then the table, so a person is never sent to a table's logging
// before the database can mine at all.
func TestRefusalsComeInTheOrderOfTheFix(t *testing.T) {
	c, r := loadRecorded(t), recordedReq()
	c.LogMode = "NOARCHIVELOG"
	c.SuppMin = "NO"
	c.SessionPrivs = nil
	c.Table.LogGroups = nil
	for _, want := range []string{cdc.ErrArchivelog, cdc.ErrSupplementalLogging, cdc.ErrPrivilege, cdc.ErrSupplementalLogging} {
		err := check(c, r)
		if cdc.CodeOf(err) != want {
			t.Fatalf("got %v, want %s", err, want)
		}
		switch want {
		case cdc.ErrArchivelog:
			c.LogMode = "ARCHIVELOG"
		case cdc.ErrPrivilege:
			c.SessionPrivs = []string{"CREATE SESSION", "LOGMINING", "SET CONTAINER"}
		default:
			if c.SuppMin == "NO" {
				c.SuppMin = "YES"
			} else {
				c.Table.LogGroups = []string{"ALL COLUMN LOGGING"}
			}
		}
	}
	if err := check(c, r); err != nil {
		t.Fatal(err)
	}
}

func TestKeyNamesMatchCaseInsensitively(t *testing.T) {
	c, r := loadRecorded(t), recordedReq()
	r.Keys = []string{"Id"}
	if err := check(c, r); err != nil {
		t.Fatal(err)
	}
}
