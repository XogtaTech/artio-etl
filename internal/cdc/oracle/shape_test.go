package oracle

import (
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// testCatalog is ALL_TAB_COLS of
//
//	CREATE TABLE APP.ORDERS (ID NUMBER(18) PRIMARY KEY, CUSTOMER VARCHAR2(50), AMOUNT NUMBER(12,2),
//	                         CREATED TIMESTAMP(6), NOTE CLOB)
//
// as the live database returns it.
func testCatalog() catalogRows {
	return catalogRows{
		DBName: "FREE", LogMode: "ARCHIVELOG", SuppMin: "YES", CDB: true, User: "C##ARTIO", Container: "CDB$ROOT", ConID: 1, Charset: "AL32UTF8",
		SessionPrivs: []string{"CREATE SESSION", "LOGMINING", "SELECT ANY TRANSACTION", "SET CONTAINER"}, LogMinerExec: true,
		PDB: &pdbRow{Name: "FREEPDB1", ConID: 3, OpenMode: "READ WRITE"},
		Table: tableRows{Found: true, Kind: "TABLE", ObjectID: 100,
			Columns: []colInfo{
				{Name: "ID", Type: "NUMBER", Precision: 18, Scale: 0, SegCol: 1, ColID: 1},
				{Name: "CUSTOMER", Type: "VARCHAR2", Precision: noValue, Scale: noValue, CharLen: 50, DataLen: 50, SegCol: 2, ColID: 2},
				{Name: "AMOUNT", Type: "NUMBER", Precision: 12, Scale: 2, SegCol: 3, ColID: 3},
				{Name: "CREATED", Type: "TIMESTAMP(6)", Precision: noValue, Scale: 6, SegCol: 4, ColID: 4},
				{Name: "NOTE", Type: "CLOB", Precision: noValue, Scale: noValue, SegCol: 5, ColID: 5},
			},
			PK: []string{"ID"}, LogGroups: []string{"ALL COLUMN LOGGING"}},
	}
}

func testReq() requirements {
	return requirements{Owner: "APP", Table: "ORDERS", PDB: "FREEPDB1",
		Declared: map[string]string{"id": "bigint", "customer": "string", "amount": "", "created": ""}, Keys: []string{"id"}}
}

func testShape(t *testing.T) *shape {
	t.Helper()
	sh, err := buildShape(testCatalog(), testReq(), 1)
	if err != nil {
		t.Fatal(err)
	}
	return sh
}

func TestBuildShapeNamesFollowTheDocumentAndSkipTheUnreadable(t *testing.T) {
	sh := testShape(t)
	var names []string
	for _, f := range sh.schema.Fields {
		names = append(names, f.Name)
	}
	if len(names) != 4 || names[0] != "id" || names[1] != "customer" || names[2] != "amount" || names[3] != "created" {
		t.Errorf("fields = %v: Oracle's upper case must take the document's spelling", names)
	}
	if len(sh.skipped) != 1 || sh.skipped[0] != "NOTE" {
		t.Errorf("skipped = %v", sh.skipped)
	}
	if len(sh.schema.Key) != 1 || sh.schema.Key[0] != "id" || sh.schema.Identity != "full" {
		t.Errorf("key %v identity %s", sh.schema.Key, sh.schema.Identity)
	}
	if f := sh.schema.Fields[2]; f.Kind != frame.KindDecimal || f.Scale() != 2 {
		t.Errorf("amount = %+v", f)
	}
	if sh.schema.Fields[3].Kind != frame.KindTimestamp {
		t.Error("created")
	}
	if got := sh.selectList(); got != `TO_CHAR("ID", 'TM9'), "CUSTOMER", TO_CHAR("AMOUNT", 'TM9'), TO_CHAR("CREATED", 'YYYY-MM-DD HH24:MI:SS.FF9')` {
		t.Errorf("select list = %s", got)
	}
}

func TestBuildShapeRefusesTheUnreadableWhenItIsProjected(t *testing.T) {
	r := testReq()
	r.Declared["note"] = "string"
	if _, err := buildShape(testCatalog(), r, 1); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Fatalf("a projected CLOB: %v", err)
	}
	// A block that names no columns reads them all, and the CLOB is a refusal.
	r = requirements{Owner: "APP", Table: "ORDERS", Keys: []string{"id"}}
	if _, err := buildShape(testCatalog(), r, 1); cdc.CodeOf(err) != cdc.ErrUnsupportedType {
		t.Fatalf("select all with a CLOB: %v", err)
	}
	c := testCatalog()
	c.Table.Columns = append(c.Table.Columns, colInfo{Name: "TOTAL", Type: "NUMBER", Virtual: true})
	r = testReq()
	r.Declared["total"] = ""
	if _, err := buildShape(c, r, 1); cdc.CodeOf(err) != cdc.ErrGeneratedColumn {
		t.Fatalf("a projected virtual column: %v", err)
	}
	r = testReq()
	r.Keys = []string{"nope"}
	if _, err := buildShape(testCatalog(), r, 1); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Fatalf("missing key: %v", err)
	}
}

func TestNewColumnsFollowTheDocumentsCase(t *testing.T) {
	c := testCatalog()
	c.Table.Columns = append(c.Table.Columns, colInfo{Name: "NOTE2", Type: "VARCHAR2", Precision: noValue, Scale: noValue, SegCol: 6, ColID: 6})
	sh, err := buildShape(c, testReq(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if sh.schema.FieldIndex("note2") < 0 {
		t.Error("a column the document does not name takes its lower-case style")
	}
	r := testReq()
	r.Declared = map[string]string{"ID": "", "CUSTOMER": ""}
	r.Keys = []string{"ID"}
	if sh, _ = buildShape(c, r, 2); sh.schema.FieldIndex("NOTE2") < 0 {
		t.Error("a document in upper case keeps Oracle's")
	}
}

func str(s string) redoValue { return redoValue{Kind: vString, S: s} }

func TestDecodeInsertUpdateDelete(t *testing.T) {
	sh := testShape(t)
	ins, err := sh.decode(mustParse(t, `insert into "APP"."ORDERS"("ID","CUSTOMER","AMOUNT","CREATED","NOTE") values ('7','ann','12.50',TO_TIMESTAMP('2020-02-03 04:05:06.123456'),EMPTY_CLOB())`))
	if err != nil {
		t.Fatal(err)
	}
	if ins.Op != cdc.Insert || ins.Before != nil || ins.After[0] != frame.Int(7) || ins.After[1] != frame.Str("ann") || ins.After[2] != frame.Decimal(1250, 2) {
		t.Errorf("insert = %+v", ins)
	}
	if want := frame.Time(time.Date(2020, 2, 3, 4, 5, 6, 123456000, time.UTC)); ins.After[3] != want {
		t.Errorf("created = %+v", ins.After[3])
	}
	if len(ins.Key) != 1 || ins.Key[0] != frame.Int(7) || ins.OldKey != nil {
		t.Errorf("key = %v old %v", ins.Key, ins.OldKey)
	}

	// An update's new row is its before image with the set list over it.
	upd, err := sh.decode(mustParse(t, `update "APP"."ORDERS" set "CUSTOMER" = 'bob', "AMOUNT" = NULL where "ID" = '7' and "CUSTOMER" = 'ann' and "AMOUNT" = '12.50' and "CREATED" IS NULL`))
	if err != nil {
		t.Fatal(err)
	}
	if upd.Before[1] != frame.Str("ann") || upd.After[1] != frame.Str("bob") || !upd.After[2].Null || upd.After[0] != frame.Int(7) || !upd.After[3].Null {
		t.Errorf("update = before %+v after %+v", upd.Before, upd.After)
	}
	if upd.OldKey != nil || upd.Key[0] != frame.Int(7) {
		t.Errorf("update key %v old %v", upd.Key, upd.OldKey)
	}

	// A key change carries the old key.
	mv, err := sh.decode(mustParse(t, `update "APP"."ORDERS" set "ID" = '8' where "ID" = '7' and "CUSTOMER" = 'ann' and "AMOUNT" IS NULL and "CREATED" IS NULL`))
	if err != nil {
		t.Fatal(err)
	}
	if mv.Key[0] != frame.Int(8) || len(mv.OldKey) != 1 || mv.OldKey[0] != frame.Int(7) {
		t.Errorf("key change: key %v old %v", mv.Key, mv.OldKey)
	}

	del, err := sh.decode(mustParse(t, `delete from "APP"."ORDERS" where "ID" = '7' and "CUSTOMER" = 'ann' and "AMOUNT" IS NULL and "CREATED" IS NULL`))
	if err != nil {
		t.Fatal(err)
	}
	if del.Op != cdc.Delete || del.After != nil || del.Key[0] != frame.Int(7) || del.Before[1] != frame.Str("ann") {
		t.Errorf("delete = %+v", del)
	}
}

func TestDecodeRefusesAnUpdateTheTableDoesNotLogWhole(t *testing.T) {
	sh := testShape(t)
	_, err := sh.decode(mustParse(t, `update "APP"."ORDERS" set "CUSTOMER" = 'bob' where "ID" = '7'`))
	if cdc.CodeOf(err) != cdc.ErrBeforeImageMissing {
		t.Fatalf("%v", err)
	}
	if want := "ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"; !contains(err.Error(), want) {
		t.Errorf("no fix in %v", err)
	}
	_, err = sh.decode(mustParse(t, `delete from "APP"."ORDERS" where "ID" = '7'`))
	if cdc.CodeOf(err) != cdc.ErrBeforeImageMissing {
		t.Fatalf("delete: %v", err)
	}
}

// Redo written before an ALTER TABLE names columns by position and carries the
// stored bytes; the shape reads them by segment column.
func TestDecodePositionalRedo(t *testing.T) {
	sh := testShape(t)
	ch, err := sh.decode(mustParse(t, `insert into "APP"."ORDERS"("COL 1","COL 2","COL 3","COL 4","COL 5","COL 6") values (HEXTORAW('c108'),HEXTORAW('616e6e'),HEXTORAW('c10d33'),NULL,HEXTORAW(''),HEXTORAW('6e'))`))
	if err != nil {
		t.Fatal(err)
	}
	// COL 6 is a column added later: not in this shape, ignored. 0xc1 0x0d 0x33
	// is 12.50: exponent 0, base-100 digits 0x0d-1 = 12 and 0x33-1 = 50.
	if ch.After[0] != frame.Int(7) || ch.After[1] != frame.Str("ann") || ch.After[2] != frame.Decimal(1250, 2) {
		t.Errorf("after = %+v", ch.After)
	}
	if !ch.After[3].Null {
		t.Error("created should be null")
	}
	// Missing columns in a positional update are null, not an error: the old
	// shape of the table is not something the statement can be checked against.
	if _, err := sh.decode(mustParse(t, `update "APP"."ORDERS" set "COL 2" = HEXTORAW('626f62') where "COL 1" = HEXTORAW('c108') and "COL 2" = HEXTORAW('616e6e')`)); err != nil {
		t.Fatal(err)
	}
}

func TestCompareShapes(t *testing.T) {
	base := testShape(t)
	r := testReq()
	next := func(mutate func(c *catalogRows)) *shape {
		c := testCatalog()
		mutate(&c)
		sh, err := buildShape(c, r, 2)
		if err != nil {
			t.Fatal(err)
		}
		return sh
	}
	// A column added: fine, and a new version.
	added := next(func(c *catalogRows) {
		c.Table.Columns = append(c.Table.Columns, colInfo{Name: "TAG", Type: "VARCHAR2", Precision: noValue, Scale: noValue, SegCol: 6, ColID: 6})
	})
	if err := base.compare(added, r); err != nil || base.same(added) {
		t.Errorf("added: %v same=%v", err, base.same(added))
	}
	// Widened: not a change at all.
	widened := next(func(c *catalogRows) { c.Table.Columns[1].CharLen, c.Table.Columns[1].DataLen = 200, 200 })
	if err := base.compare(widened, r); err != nil || !base.same(widened) {
		t.Errorf("widened: %v same=%v", err, base.same(widened))
	}
	// A type change.
	retyped := next(func(c *catalogRows) { c.Table.Columns[2].Scale = 4 })
	if err := base.compare(retyped, r); cdc.CodeOf(err) != cdc.ErrTypeChanged {
		t.Errorf("retyped: %v", err)
	}
	// A projected column dropped, a key dropped, a column the block does not
	// name dropped.
	dropped := func(name string) *shape {
		return next(func(c *catalogRows) {
			var keep []colInfo
			for _, col := range c.Table.Columns {
				if col.Name != name {
					keep = append(keep, col)
				}
			}
			c.Table.Columns = keep
		})
	}
	r2 := r
	r2.Keys = nil // so dropping ID does not fail the build of the new shape
	_ = r2
	if err := base.compare(dropped("AMOUNT"), r); cdc.CodeOf(err) != cdc.ErrColumnDropped {
		t.Errorf("projected column dropped: %v", err)
	}
	loose := requirements{Owner: "APP", Table: "ORDERS", Declared: map[string]string{"id": "bigint"}, Keys: []string{"id"}}
	b2, _ := buildShape(testCatalog(), loose, 1)
	n2, _ := buildShape(func() catalogRows {
		c := testCatalog()
		c.Table.Columns = append(c.Table.Columns[:2:2], c.Table.Columns[3:]...)
		return c
	}(), loose, 2)
	if err := b2.compare(n2, loose); err != nil {
		t.Errorf("an unnamed column dropped: %v", err)
	}
	// A key drop is found where the key is read: the build refuses it (the
	// connector turns that into CDC_KEY_DROPPED, see TestLive).
	c := testCatalog()
	c.Table.Columns = c.Table.Columns[1:]
	if _, err := buildShape(c, r, 2); cdc.CodeOf(err) != cdc.ErrColumnNotFound {
		t.Errorf("key dropped: %v", err)
	}
}
