package sqlserver

import (
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/frame"
)

var (
	bigint = colType{Name: "bigint", Precision: 19}
	nvc    = colType{Name: "nvarchar", MaxLen: 50}
)

// good is the catalog of a healthy table: dbo.orders(id, customer, amount) with
// one capture instance covering all three.
func good() catalogRows {
	return catalogRows{
		Database: "shop", DBCDCEnabled: true, SnapshotIsolation: true, Agent: agentRunning, CaptureJob: "ok",
		TableFound: true, TableTracked: true, ObjectID: 100, PK: []string{"id"},
		Base: []baseCol{{"id", 1, bigint}, {"customer", 2, nvc}, {"amount", 3, bigint}},
		Instances: []instanceInfo{{
			Name: "dbo_orders", ObjectID: 200, Created: time.Unix(1000, 0), MinLSN: mustLSNp("0x00000025000001380003"),
			Columns: []capturedCol{{"id", 1, bigint}, {"customer", 2, nvc}, {"amount", 3, bigint}},
		}},
	}
}

func mustLSNp(s string) LSN { l, _ := ParseLSN(s); return l }

func req() requirements {
	return requirements{Schema: "dbo", Table: "orders", Keys: []string{"id"},
		Declared: map[string]string{"id": "bigint", "customer": "string", "amount": "bigint"}}
}

func code(err error) string { return cdc.CodeOf(err) }

func TestHealthyCatalogPasses(t *testing.T) {
	insts, err := plan(good(), req())
	if err != nil || len(insts) != 1 || insts[0].Name != "dbo_orders" {
		t.Fatalf("%v %v", insts, err)
	}
}

func TestDatabaseWithoutCDCIsRefusedWithTheExactProcedure(t *testing.T) {
	c := good()
	c.DBCDCEnabled = false
	_, err := plan(c, req())
	if code(err) != cdc.ErrNotEnabled || !strings.Contains(err.Error(), "EXEC sys.sp_cdc_enable_db") {
		t.Fatalf("%v", err)
	}
}

func TestTableWithoutACaptureInstanceNamesTheEnableStatement(t *testing.T) {
	c := good()
	c.TableTracked, c.Instances = false, nil
	_, err := plan(c, req())
	want := "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'orders', @role_name = NULL, @supports_net_changes = 0"
	if code(err) != cdc.ErrTableNotEnabled || !strings.Contains(err.Error(), want) {
		t.Fatalf("%v", err)
	}
	c = good()
	c.TableFound = false
	if _, err := plan(c, req()); code(err) != cdc.ErrTableNotFound {
		t.Fatalf("%v", err)
	}
}

func TestAgentAndCaptureJob(t *testing.T) {
	c := good()
	c.Agent = agentStopped
	if _, err := plan(c, req()); code(err) != cdc.ErrAgentNotRunning {
		t.Fatalf("%v", err)
	}
	c = good()
	c.Agent = agentUnknown // Azure SQL Database, or a login that cannot see sessions
	if _, err := plan(c, req()); err != nil {
		t.Fatalf("unknown agent state must not refuse: %v", err)
	}
	c = good()
	c.CaptureJob = "missing"
	if _, err := plan(c, req()); code(err) != cdc.ErrCaptureJob {
		t.Fatalf("%v", err)
	}
	c.CaptureJob = "disabled"
	if _, err := plan(c, req()); code(err) != cdc.ErrCaptureJob {
		t.Fatalf("%v", err)
	}
}

func TestInstanceMustCoverTheBlocksColumnsAndTheKeys(t *testing.T) {
	c := good()
	c.Instances[0].Columns = []capturedCol{{"id", 1, bigint}, {"customer", 2, nvc}} // amount left out on purpose... but the block projects it
	_, err := plan(c, req())
	if code(err) != cdc.ErrCaptureColumns || !strings.Contains(err.Error(), "amount") {
		t.Fatalf("%v", err)
	}
	// A column left out of the middle of a partial capture list and not projected is fine.
	c = good()
	c.Instances[0].Columns = []capturedCol{{"id", 1, bigint}, {"amount", 3, bigint}}
	r := req()
	r.Declared = map[string]string{"id": "bigint", "amount": "bigint"}
	if _, err := plan(c, r); err != nil {
		t.Fatalf("a deliberate partial capture: %v", err)
	}
	// The merge key must be captured even when the block does not name it.
	r.Keys = []string{"customer"}
	if _, err := plan(c, r); code(err) != cdc.ErrCaptureColumns {
		t.Fatalf("key not captured: %v", err)
	}
}

func TestAddedColumnIsCaptureStaleNamingTheSecondInstance(t *testing.T) {
	c := good()
	c.Base = append(c.Base, baseCol{"note", 4, nvc})
	_, err := plan(c, req())
	if code(err) != cdc.ErrCaptureStale {
		t.Fatalf("%v", err)
	}
	for _, want := range []string{"note", "sys.sp_cdc_enable_table", "@capture_instance = N'dbo_orders_v2'", "sys.sp_cdc_disable_table"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("message lacks %q: %v", want, err)
		}
	}
}

func TestAColumnAddedWhileStreamingIsSeenThroughTheBaseline(t *testing.T) {
	// The instance was made with a column list that stops short of the table's
	// last column, so by id alone the new column looks deliberate; the baseline
	// of the columns present at start says it is new.
	c := good()
	c.Instances[0].Columns = []capturedCol{{"id", 1, bigint}, {"customer", 2, nvc}, {"amount", 3, bigint}}
	c.Base = append(c.Base, baseCol{"note", 2, nvc}) // id inside the captured range
	r := req()
	if _, err := plan(c, r); err != nil {
		t.Fatalf("without a baseline it is a deliberate gap: %v", err)
	}
	r.Baseline = map[string]bool{"id": true, "customer": true, "amount": true}
	if _, err := plan(c, r); code(err) != cdc.ErrCaptureStale {
		t.Fatalf("with a baseline: %v", err)
	}
}

func TestDroppedProjectedColumnIsStale(t *testing.T) {
	c := good()
	c.Base = c.Base[:2] // amount dropped
	if _, err := plan(c, req()); code(err) != cdc.ErrCaptureStale {
		t.Fatalf("%v", err)
	}
}

func TestTypeChangeOfAProjectedColumn(t *testing.T) {
	c := good()
	c.Base[2].Type = colType{Name: "nvarchar", MaxLen: 20}
	_, err := plan(c, req())
	if code(err) != cdc.ErrTypeChanged || !strings.Contains(err.Error(), `"amount"`) {
		t.Fatalf("%v", err)
	}
	// Not projected: not the stream's concern.
	r := req()
	r.Declared = map[string]string{"id": "bigint", "customer": "string"}
	if _, err := plan(c, r); err != nil {
		t.Fatalf("unprojected type change: %v", err)
	}
	// A widened string is a change: the change table keeps the old length.
	c = good()
	c.Base[1].Type = colType{Name: "nvarchar", MaxLen: 100}
	if _, err := plan(c, req()); code(err) != cdc.ErrTypeChanged {
		t.Fatalf("widened: %v", err)
	}
}

func TestSecondInstanceSwitchOverPlan(t *testing.T) {
	c := good()
	c.Base = append(c.Base, baseCol{"note", 4, nvc})
	c.Instances = append(c.Instances, instanceInfo{
		Name: "dbo_orders_v2", ObjectID: 201, Created: time.Unix(2000, 0), MinLSN: mustLSNp("0x00000025000009000001"),
		Columns: []capturedCol{{"id", 1, bigint}, {"customer", 2, nvc}, {"amount", 3, bigint}, {"note", 4, nvc}},
	})
	insts, err := plan(c, req())
	if err != nil || len(insts) != 2 || insts[0].Name != "dbo_orders" || insts[1].Name != "dbo_orders_v2" {
		t.Fatalf("%v %v", insts, err)
	}
	r := req()
	r.Pinned = "dbo_orders"
	if _, err := plan(c, r); code(err) != cdc.ErrCaptureStale {
		t.Fatalf("a pinned stale instance is refused: %v", err)
	}
	r.Pinned = "nope"
	if _, err := plan(c, r); code(err) != cdc.ErrCaptureInstance {
		t.Fatalf("%v", err)
	}
}

func TestTypeMapping(t *testing.T) {
	cases := []struct {
		t    colType
		decl string
		kind frame.Kind
		code string
	}{
		{colType{Name: "int"}, "", frame.KindInt, ""}, {colType{Name: "tinyint"}, "", frame.KindInt, ""},
		{colType{Name: "bit"}, "", frame.KindBool, ""}, {colType{Name: "real"}, "", frame.KindFloat, ""},
		{colType{Name: "decimal", Precision: 12, Scale: 2}, "", frame.KindDecimal, ""},
		{colType{Name: "decimal", Precision: 30, Scale: 2}, "", frame.KindDecimal, ""},
		{colType{Name: "money"}, "", frame.KindDecimal, ""}, {colType{Name: "smallmoney"}, "", frame.KindDecimal, ""},
		{colType{Name: "date"}, "", frame.KindDate, ""}, {colType{Name: "datetimeoffset", Scale: 7}, "", frame.KindTimestamp, ""},
		{colType{Name: "uniqueidentifier"}, "", frame.KindString, ""}, {colType{Name: "xml"}, "", frame.KindString, ""},
		{colType{Name: "varbinary", MaxLen: 16}, "", 0, cdc.ErrUnsupportedType},
		{colType{Name: "varbinary", MaxLen: 16}, "string", frame.KindString, ""},
		{colType{Name: "varbinary", MaxLen: 16}, "bigint", 0, cdc.ErrUnsupportedType},
		{colType{Name: "timestamp"}, "string", 0, cdc.ErrUnsupportedType},
		{colType{Name: "geography"}, "", 0, cdc.ErrUnsupportedType},
		{colType{Name: "geography"}, "string", frame.KindString, ""},
	}
	for _, c := range cases {
		f, err := fieldFor("dbo.t", "c", c.t, c.decl)
		if code(err) != c.code {
			t.Errorf("%v/%q: %v", c.t, c.decl, err)
			continue
		}
		if c.code == "" && f.Kind != c.kind {
			t.Errorf("%v/%q: kind %v, want %v", c.t, c.decl, f.Kind, c.kind)
		}
	}
}

func TestValueConversions(t *testing.T) {
	dec := frame.DecimalField("d", 12, 2)
	v, err := toValue("1234.50", dec, colType{Name: "decimal"})
	if err != nil || v.I != 123450 {
		t.Fatalf("%v %v", v, err)
	}
	if _, err := toValue("1.005", dec, colType{Name: "decimal"}); code(err) != cdc.ErrBadValue {
		t.Fatalf("a value with more places than the column is refused: %v", err)
	}
	s, _ := toValue([]byte{0, 1, 255}, frame.Field{Name: "b", Kind: frame.KindString}, colType{Name: "varbinary"})
	if s.S != "AAH/" {
		t.Errorf("base64 %q", s.S)
	}
	ts, _ := toValue(time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600)), frame.Field{Name: "t", Kind: frame.KindTimestamp}, colType{Name: "datetimeoffset"})
	if !ts.T.Equal(time.Date(2026, 1, 2, 2, 4, 5, 0, time.UTC)) || ts.T.Location() != time.UTC {
		t.Errorf("datetimeoffset to UTC: %v", ts.T)
	}
	n, _ := toValue(nil, frame.Field{Name: "x", Kind: frame.KindInt}, colType{Name: "int"})
	if !n.Null {
		t.Error("null")
	}
}
