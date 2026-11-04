package oracle

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/xogtatech/snook-etl/internal/cdc"
	"github.com/xogtatech/snook-etl/internal/contract"
)

// Reads the dictionary of a live database through the connector's own
// queries. It skips unless SNOOK_CDC_ORACLE_DSN is set (see
// internal/runner/cdc_oracle_live_test.go for the database), and with
// SNOOK_CDC_ORACLE_RECORD=<dir> it writes the rows it read to testdata/, which
// the unit tests in catalog_test.go judge without a database.
func TestLiveReadCatalogAndRecord(t *testing.T) {
	dsn := os.Getenv("SNOOK_CDC_ORACLE_DSN")
	if dsn == "" {
		t.Skip("SNOOK_CDC_ORACLE_DSN is not set")
	}
	u, _ := url.Parse(dsn)
	u.Path = "/FREEPDB1"
	ddl, err := sql.Open("oracle", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer ddl.Close()
	for _, q := range []string{
		`DROP TABLE "C##SNOOKCDC"."CAT_T" PURGE`,
	} {
		_, _ = ddl.Exec(q)
	}
	for _, q := range []string{
		`CREATE TABLE "C##SNOOKCDC"."CAT_T" (id NUMBER(18) PRIMARY KEY, customer VARCHAR2(50), amount NUMBER(12,2), created TIMESTAMP(6), note CLOB)`,
		`ALTER TABLE "C##SNOOKCDC"."CAT_T" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`,
	} {
		if _, err := ddl.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	defer ddl.Exec(`DROP TABLE "C##SNOOKCDC"."CAT_T" PURGE`)
	time.Sleep(2 * time.Second)

	c, err := open(cdc.Config{Block: "b", Table: "C##SNOOKCDC.CAT_T", Connection: contract.Connection{URL: dsn, Driver: "oracle"},
		Options: cdc.Options{OptPDB: "FREEPDB1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	oc := c.(*conn)
	ctx := context.Background()
	r := requirements{Owner: "C##SNOOKCDC", Table: "CAT_T", PDB: "FREEPDB1", Declared: map[string]string{"id": "bigint", "customer": "string"}}
	cat, err := readCatalog(ctx, oc.mine, oc.data, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := check(cat, r); err != nil {
		t.Fatalf("a correctly set up database is refused: %v", err)
	}
	if !cat.CDB || cat.LogMode != "ARCHIVELOG" || !cat.hasAllColumns() || len(cat.Table.PK) != 1 || cat.PDB == nil || cat.PDB.ConID < 3 {
		t.Errorf("catalog = %+v", cat)
	}
	sh, err := buildShape(cat, r, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(sh.skipped) != 1 || sh.skipped[0] != "NOTE" {
		t.Errorf("skipped = %v (the CLOB is not projected)", sh.skipped)
	}
	logs, err := listLogs(ctx, oc.mine)
	if err != nil || len(logs) == 0 {
		t.Fatalf("logs: %v %v", logs, err)
	}
	if dir := os.Getenv("SNOOK_CDC_ORACLE_RECORD"); dir != "" {
		cat.CurrentSCN = 2149537 // a recorded database is not a moving one
		for name, v := range map[string]any{"free23_catalog.json": cat, "free23_logs.json": logs} {
			b, _ := json.MarshalIndent(v, "", "  ")
			if err := os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}
