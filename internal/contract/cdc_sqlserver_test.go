package contract

import "testing"

func TestSQLServerSourceFields(t *testing.T) {
	mk := func(s Source) *Document {
		s.Kind, s.Connection, s.Table = "cdc", "ms", "dbo.orders"
		return &Document{Version: "1.9", Pipeline: Pipeline{Name: "p",
			Blocks:  []Block{{Name: "b", Source: s, Columns: []Column{{Name: "id", Type: "bigint", Keep: true}}}},
			Targets: []Target{{Block: "b", Format: "iceberg", Catalog: "c", Table: "t", Load: Load{Mode: "cdc", Keys: []string{"id"}, OperationColumn: "_cdc_op", Operations: &Operations{Delete: []string{"D"}}}}}}}
	}
	d := mk(Source{Driver: "sqlserver", CaptureInstance: "dbo_orders_v2", PollInterval: "250ms"})
	if err := d.Validate(); err != nil {
		t.Fatal(err)
	}
	if s := d.Pipeline.Blocks[0].Source; s.Publication != "" || s.Slot != "" {
		t.Errorf("validation must not write the driver's settings into publication or slot: %q, %q", s.Publication, s.Slot)
	}
	if err := d.Validate(); err != nil { // idempotent, as after a write and read back
		t.Fatal(err)
	}
	if err := mk(Source{Driver: "sqlserver"}).Validate(); err != nil {
		t.Errorf("neither field is required: %v", err)
	}
	for name, s := range map[string]Source{
		"short poll":   {Driver: "sqlserver", PollInterval: "1ms"},
		"bad poll":     {Driver: "sqlserver", PollInterval: "soon"},
		"a slot":       {Driver: "sqlserver", Slot: "s"},
		"wrong driver": {Driver: "postgres", Publication: "p", Slot: "s", CaptureInstance: "x"},
	} {
		if err := mk(s).Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
