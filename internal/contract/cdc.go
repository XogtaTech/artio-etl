package contract

import (
	"fmt"
	"strings"
	"time"
)

// A cdc source reads a table as a log of changes (contract 1.9).
//
// The block's columns are the projection of the changed rows, with transforms
// exactly as on any block, so whatever a batch run would do to a column —
// including a tokenizing transform the host application supplies — happens to
// every change on its way to the target. What a cdc block is NOT is a
// relation a join or an aggregate can read: a join needs both sides at one
// instant and an aggregate needs all of its input, and a stream has neither.
// Those are refused here, by name, rather than computed over whatever batch
// happened to be in hand.

// CDCSnapshotModes are the values of source.snapshot.
var CDCSnapshotModes = map[string]bool{"initial": true, "never": true, "when-needed": true}

// IsCDC says the block reads a change log.
func (b Block) IsCDC() bool { return b.Source.Kind == "cdc" }

// HasCDC says the document has a block that reads a change log, which makes it
// a document for `serve`, not for `run`.
func (d *Document) HasCDC() bool {
	for _, b := range d.Pipeline.Blocks {
		if b.IsCDC() {
			return true
		}
	}
	return false
}

// validateCDC checks what the block alone can say about its cdc source.
func (b Block) validateCDC(ptr, version string) error {
	s := b.Source
	sp := ptr + "/source"
	if versionBefore(version, "1.9") {
		return errAt("UNDECLARED_FEATURE", sp+"/kind",
			"a cdc source needs version 1.9; this document declares %s", version)
	}
	if s.Connection == "" {
		return errAt("MISSING_CONNECTION", sp+"/connection", "a cdc source names a connection")
	}
	if s.Driver == "" {
		return errAt("MISSING_DRIVER", sp+"/driver", "a cdc source names its driver, e.g. \"postgres\"")
	}
	if s.Driver == "kafka" {
		if err := b.validateKafka(ptr); err != nil {
			return err
		}
	} else if schema, table, ok := strings.Cut(s.Table, "."); !ok || schema == "" || table == "" || (strings.Contains(table, ".") && s.Driver != "databricks") {
		return errAt("MISSING_TABLE", sp+"/table", "a cdc source names its table as schema.table, not %q", s.Table)
	} else if kafkaFieldsSet(s) {
		return errAt("INVALID_KAFKA_FIELD", sp, "topic, format, onBadRecord and consumerGroup belong to a kafka source, not %q", s.Driver)
	}
	if s.Driver == "postgres" {
		if s.Publication == "" {
			return errAt("MISSING_PUBLICATION", sp+"/publication", "a postgres cdc source names the publication the table is in")
		}
		if s.Slot == "" {
			return errAt("MISSING_SLOT", sp+"/slot", "a postgres cdc source names its replication slot")
		}
	} else if s.Publication != "" || s.Slot != "" {
		return errAt("INVALID_POSTGRES_FIELD", sp, "publication and slot belong to a postgres source, not %q", s.Driver)
	}
	if s.Driver != "mysql" && s.ServerID != 0 {
		return errAt("INVALID_SERVER_ID", sp+"/serverId", "serverId belongs to a mysql source, not %q", s.Driver)
	}
	if err := validateSQLServer(s, sp); err != nil {
		return err
	}
	if err := validateChangeTable(s, sp); err != nil {
		return err
	}
	if err := validateOracle(s, sp); err != nil {
		return err
	}
	if err := validateDatabricks(s, sp); err != nil {
		return err
	}
	if err := validateSnowflake(s, sp); err != nil {
		return err
	}
	if s.Driver == "mongodb" {
		switch s.FullDocument {
		case "", "updateLookup", "whenAvailable", "required":
		default:
			return errAt("INVALID_FULL_DOCUMENT", sp+"/fullDocument", "%q is updateLookup, whenAvailable or required", s.FullDocument)
		}
	} else if s.FullDocument != "" {
		return errAt("INVALID_FULL_DOCUMENT", sp+"/fullDocument", "fullDocument belongs to a mongodb source, not %q", s.Driver)
	}
	if s.Snapshot != "" && !CDCSnapshotModes[s.Snapshot] {
		return errAt("UNSUPPORTED_SNAPSHOT", sp+"/snapshot",
			"%q is not a snapshot mode; it is initial, never or when-needed", s.Snapshot)
	}
	if s.StartAt != nil && s.Driver != "kafka" && s.StartAt.Position != "" {
		return errAt("INVALID_START_AT", sp+"/startAt/position", "position (earliest or latest) belongs to a kafka source, not %q", s.Driver)
	}
	if s.StartAt != nil && s.Driver != "kafka" {
		if s.Driver != "mysql" && (s.StartAt.GTID != "" || s.StartAt.Binlog != "") {
			return errAt("INVALID_START_AT", sp+"/startAt", "gtid and binlog belong to a mysql source, not %q", s.Driver)
		}
		set := 0
		for _, v := range []string{s.StartAt.LSN, s.StartAt.Timestamp, s.StartAt.GTID, s.StartAt.Binlog} {
			if v != "" {
				set++
			}
		}
		if set != 1 {
			return errAt("INVALID_START_AT", sp+"/startAt", "startAt names an lsn or a timestamp, one of them (a mysql source may name a gtid or a binlog position instead)")
		}
		if s.Snapshot != "never" {
			return errAt("INVALID_START_AT", sp+"/startAt",
				"startAt positions a stream that takes no snapshot; with snapshot %q the stream starts where the snapshot says", orInitial(s.Snapshot))
		}
	}
	switch s.OnNewColumn {
	case "", "add", "ignore":
	default:
		return errAt("INVALID_ON_NEW_COLUMN", sp+"/onNewColumn", "%q is add or ignore", s.OnNewColumn)
	}
	for _, f := range []struct {
		set  bool
		name string
	}{
		{len(b.Filters) > 0, "filters"}, {b.Limit != nil, "limit"}, {b.Generator != nil, "generator"},
		{b.When != nil, "when"}, {b.Quality != nil, "quality"},
	} {
		if f.set {
			return errAt("CDC_UNSUPPORTED_BLOCK", ptr+"/"+f.name,
				"a cdc block does not take %q yet: a change stream has no whole dataset for it to apply to", f.name)
		}
	}
	for j, c := range b.Columns {
		if c.Transform != nil && c.Transform.Window != nil {
			return errAt("CDC_UNSUPPORTED_BLOCK", fmt.Sprintf("%s/columns/%d/transform/window", ptr, j),
				"a window function over a change stream has no peers to rank against; it is not supported on a cdc block")
		}
	}
	return nil
}

func orInitial(s string) string {
	if s == "" {
		return "initial"
	}
	return s
}

// validateCDCGraph checks what a cdc block may feed.
func (d *Document) validateCDCGraph() error {
	p := &d.Pipeline
	if !d.HasCDC() {
		return nil
	}
	cdc := map[string]bool{}
	for _, b := range p.Blocks {
		if b.IsCDC() {
			cdc[b.Name] = true
		}
	}
	for i, b := range p.Blocks {
		if !b.IsCDC() {
			return errAt("CDC_MIXED_DOCUMENT", fmt.Sprintf("/pipeline/blocks/%d/source/kind", i),
				"a document with a cdc block has only cdc blocks, and %q is a %s block; "+
					"the stream runs until stopped and the batch block would never finish", b.Name, b.Source.Kind)
		}
	}
	for i, j := range p.Joins {
		for _, in := range []string{j.Left, j.Right} {
			if cdc[in] {
				return errAt("CDC_STREAM_JOIN", fmt.Sprintf("/pipeline/joins/%d", i),
					"%q reads the cdc block %q: streaming joins and aggregates are not supported; "+
						"a cdc block feeds transforms and a merge into its target, nothing else", j.Name, in)
			}
		}
	}
	fed := map[string]bool{}
	for i, t := range p.Targets {
		ptr := fmt.Sprintf("/pipeline/targets/%d", i)
		if !cdc[t.Block] {
			continue
		}
		if fed[t.Block] {
			return errAt("CDC_TARGET", ptr+"/block", "the cdc block %q already has a target; a change stream is merged into one table", t.Block)
		}
		fed[t.Block] = true
		if t.Quality != nil {
			return errAt("CDC_TARGET", ptr+"/quality",
				"a cdc block's target does not take quality: a change stream has no whole dataset for it to apply to, and a rule that is not applied is not accepted")
		}
		if t.Catalog == "" || (t.Format != "" && t.Format != "iceberg") {
			return errAt("CDC_TARGET", ptr, "a cdc block's target is an Iceberg table in a catalog")
		}
		switch t.Load.Mode {
		case "cdc":
			if err := t.Load.validateCDC(ptr + "/load"); err != nil {
				return err
			}
		case "scd2":
			if t.Load.Deletes == nil || t.Load.Deletes.DetectedBy != "operation" {
				return errAt("CDC_TARGET", ptr+"/load/deletes",
					"a historized (scd2) cdc target takes its deletes from the operation column: deletes.detectedBy is \"operation\"")
			}
		default:
			return errAt("CDC_TARGET", ptr+"/load/mode",
				"a cdc block merges into its target: load mode is cdc (the current row of each key) or scd2 (every version of it), not %q", t.Load.Mode)
		}
	}
	for _, b := range p.Blocks {
		if !fed[b.Name] {
			return errAt("CDC_TARGET", "/pipeline/targets",
				"the cdc block %q has no target; a change stream with nowhere to merge it is not a pipeline", b.Name)
		}
	}
	return nil
}

func (l Load) validateCDC(ptr string) error {
	if len(l.Keys) == 0 {
		return errAt("MISSING_MERGE_KEYS", ptr+"/keys", "a cdc load needs keys")
	}
	if l.OperationColumn == "" {
		return errAt("MISSING_OPERATION_COLUMN", ptr+"/operationColumn", "a cdc load names the column carrying each row's operation")
	}
	if l.Operations == nil || len(l.Operations.Delete) == 0 {
		return errAt("MISSING_OPERATIONS", ptr+"/operations", "a cdc load says which operation codes are deletes")
	}
	switch l.DeleteMode {
	case "", "hard", "soft":
	default:
		return errAt("INVALID_DELETE_MODE", ptr+"/deleteMode", "%q is hard or soft", l.DeleteMode)
	}
	return nil
}

// validateSQLServer checks the sqlserver driver's own fields, and that no other
// driver is given them.
func validateSQLServer(s Source, sp string) error {
	if s.Driver != "sqlserver" {
		if s.CaptureInstance != "" || (s.PollInterval != "" && s.Driver != "databricks" && s.Driver != "changetable" && s.Driver != "snowflake" && s.Driver != "oracle") {
			return errAt("INVALID_SQLSERVER_FIELD", sp, "captureInstance and pollInterval belong to a sqlserver source, not %q", s.Driver)
		}
		return nil
	}
	if s.PollInterval != "" {
		if d, err := time.ParseDuration(s.PollInterval); err != nil || d < 50*time.Millisecond {
			return errAt("INVALID_POLL_INTERVAL", sp+"/pollInterval", "%q is not a duration of at least 50ms, like \"500ms\" or \"2s\"", s.PollInterval)
		}
	}
	if strings.ContainsAny(s.CaptureInstance, "[]'\";") {
		return errAt("INVALID_CAPTURE_INSTANCE", sp+"/captureInstance", "%q is not a capture instance name", s.CaptureInstance)
	}
	return nil
}

// validateDatabricks checks the databricks driver's own rules: a Unity Catalog
// three-part table name, and a poll interval of at least a second (every poll
// is a query on a SQL warehouse).
func validateDatabricks(s Source, sp string) error {
	if s.Driver != "databricks" {
		return nil
	}
	parts := strings.Split(s.Table, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return errAt("MISSING_TABLE", sp+"/table",
			"a databricks cdc source names its table as the Unity Catalog three-part name catalog.schema.table, not %q; "+
				"qualify it with its catalog (SELECT current_catalog() names the session's)", s.Table)
	}
	if s.PollInterval != "" {
		if d, err := time.ParseDuration(s.PollInterval); err != nil || d < time.Second {
			return errAt("INVALID_POLL_INTERVAL", sp+"/pollInterval",
				"%q is not a duration of at least 1s, like \"10s\" or \"1m\"; each poll is a query on the SQL warehouse", s.PollInterval)
		}
	}
	return nil
}

// validateSnowflake checks the snowflake driver's own rules: a poll interval of
// at least a second (every poll is a query on a warehouse, which Snowflake
// bills by the second), and no startAt lsn, since a position in a Snowflake
// table's history is a time.
func validateSnowflake(s Source, sp string) error {
	if s.Driver != "snowflake" {
		return nil
	}
	if s.PollInterval != "" {
		if d, err := time.ParseDuration(s.PollInterval); err != nil || d < time.Second {
			return errAt("INVALID_POLL_INTERVAL", sp+"/pollInterval",
				"%q is not a duration of at least 1s, like \"10s\" or \"5m\"; each poll is a query on the warehouse, which Snowflake bills by the second", s.PollInterval)
		}
	}
	if s.StartAt != nil && s.StartAt.LSN != "" {
		return errAt("INVALID_START_AT", sp+"/startAt/lsn", "a snowflake source is positioned by time: startAt names a timestamp, not an lsn")
	}
	return nil
}
