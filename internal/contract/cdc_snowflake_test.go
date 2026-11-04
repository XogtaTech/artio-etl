package contract

import "testing"

func TestSnowflakeSourceFields(t *testing.T) {
	mk := func(s Source) *Document {
		s.Kind, s.Connection = "cdc", "sf"
		if s.Table == "" {
			s.Table = "public.orders"
		}
		return &Document{Version: "1.9", Pipeline: Pipeline{Name: "p",
			Blocks:  []Block{{Name: "b", Source: s, Columns: []Column{{Name: "id", Type: "bigint", Keep: true}}}},
			Targets: []Target{{Block: "b", Format: "iceberg", Catalog: "c", Table: "t", Load: Load{Mode: "cdc", Keys: []string{"id"}, OperationColumn: "_cdc_op", Operations: &Operations{Delete: []string{"D"}}}}}}}
	}
	for _, ok := range []Source{
		{Driver: "snowflake"},
		{Driver: "snowflake", PollInterval: "1s", OnNewColumn: "ignore"},
		{Driver: "snowflake", PollInterval: "5m", Snapshot: "never", StartAt: &StartAt{Timestamp: "2026-11-03T10:00:00Z"}},
	} {
		if err := mk(ok).Validate(); err != nil {
			t.Errorf("%+v: %v", ok, err)
		}
	}
	for name, s := range map[string]Source{
		"sub-second poll":     {Driver: "snowflake", PollInterval: "500ms"},
		"bad poll":            {Driver: "snowflake", PollInterval: "soon"},
		"a capture instance":  {Driver: "snowflake", CaptureInstance: "x"},
		"three-part name":     {Driver: "snowflake", Table: "db.public.orders"},
		"an lsn":              {Driver: "snowflake", Snapshot: "never", StartAt: &StartAt{LSN: "0/1"}},
		"poll on a pg source": {Driver: "postgres", Publication: "p", Slot: "s", PollInterval: "10s"},
	} {
		if err := mk(s).Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
