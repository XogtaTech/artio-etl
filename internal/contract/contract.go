// Package contract parses the pipeline document.
//
// The document is the same JSON the PySpark engine consumes — the same file, not
// a translation of it. That is the point of building a second engine against a
// declarative contract rather than porting an implementation: the two engines
// disagree only where their execution differs, never about what was asked for.
//
// Parsing is strict and produces typed errors carrying a JSON pointer to the
// offending part of the document, so a bad pipeline fails here with a location
// rather than deep inside an operator.
package contract

import (
	"context"
	"errors"

	"encoding/json"
	"fmt"
	"github.com/xogtatech/artio-ingest/artio-secrets"
	"os"
	"path/filepath"
	"strings"

	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/quality"
)

// Error is a typed failure with a pointer into the document.
type Error struct {
	Code    string
	Pointer string
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s at %s: %s", e.Code, e.Pointer, e.Message)
}

func errAt(code, pointer, format string, a ...any) *Error {
	return &Error{Code: code, Pointer: pointer, Message: fmt.Sprintf(format, a...)}
}

// Document is a whole pipeline file.
type Document struct {
	Version  string   `json:"version"`
	Pipeline Pipeline `json:"pipeline"`
}

// Pipeline is the body: what to read, how to combine it, where to write it.
type Pipeline struct {
	Name string `json:"name"`
	// Parameters are the run parameters the document expects. A `${name}`
	// in a block filter or a source's snapshotId is expanded from the value
	// supplied at launch, or from the declared default when none is.
	Parameters []Parameter `json:"parameters,omitempty"`
	Blocks     []Block     `json:"blocks"`
	Joins      []Join      `json:"joins"`
	Targets    []Target    `json:"targets"`
}

// Parameter declares one run parameter.
type Parameter struct {
	Name        string `json:"name"`
	Type        string `json:"type,omitempty"`
	Description string `json:"description,omitempty"`
	// Default applies when the launch supplies no value. A parameter with no
	// default is required by every placeholder that names it.
	Default *string `json:"default,omitempty"`
}

// Block reads one source and projects columns from it.
type Block struct {
	Name    string   `json:"name"`
	Source  Source   `json:"source"`
	Columns []Column `json:"columns"`
	// Filters are predicates pushed to the source: composed into the WHERE
	// clause of a database read, compiled into an Iceberg scan filter that
	// prunes manifests, partitions and data files before any byte moves.
	// They reference declared column names.
	Filters []string `json:"filters,omitempty"`
	// Limit caps how many rows this block reads. It is pushed into the source
	// where the dialect can express it, and enforced over the batch stream
	// regardless, so the cap holds for every source kind rather than only the
	// ones that can say LIMIT.
	Limit *int `json:"limit,omitempty"`
	// Generator expands rows: Spark's explode, posexplode and inline (and
	// their _outer forms) over one projected column. Declaring it needs
	// version 1.7. See Generator for where it runs relative to the rest of
	// the block.
	Generator *Generator    `json:"generator,omitempty"`
	When      *guards.Guard `json:"when,omitempty"`
	Quality   *quality.Spec `json:"quality,omitempty"`
	// PreserveOrder asks a block with window columns to hand its rows on in
	// the order they were read. Left out, the rows may leave grouped by
	// window partition instead, which is what lets the engine answer the
	// windows a run of partitions at a time and hold no row's answers past
	// its own piece; it does so where that moves less than answering in
	// input order. The values are the same either way. Declaring it needs
	// version 1.11. A block with no window column streams in the order it
	// reads whatever this says.
	PreserveOrder bool `json:"preserveOrder,omitempty"`
}

// Generator is one row-expanding function over one of the block's projected
// columns, as Spark's `LATERAL VIEW explode(col) ...` or a SELECT-list
// `explode(col)`.
//
// A block takes exactly one. Order of evaluation within a block:
//
//	source read (and the filters that name only source columns, pushed)
//	-> projection (transforms)
//	-> generator
//	-> filters that name a generated column
//	-> limit
//	-> quality gate
//
// The generated columns follow the block's own columns, as they do after a
// LATERAL VIEW. A limit counts generated rows, as Spark's LIMIT does, so it is
// not pushed to the source. Every other column repeats once per generated row.
type Generator struct {
	// Fn is explode, explode_outer, posexplode, posexplode_outer, inline or
	// inline_outer. The _outer forms emit one row of nulls for a null or
	// empty input; the others emit none.
	Fn string `json:"fn"`
	// Column is the output name of a projected column holding an array (a map
	// for explode and posexplode; an array of structs for inline).
	Column string `json:"column"`
	// As names the generated columns. Absent, they are Spark's defaults: col;
	// key and value; pos and col; pos, key and value; or the struct's field
	// names. Present, there is one name per generated column, and any other
	// count is UDTF_ALIAS_NUMBER_MISMATCH.
	As []string `json:"as,omitempty"`
	// DropInput leaves the exploded column out of the output, which is what
	// `SELECT id, explode(arr)` does. Absent, the column repeats beside its
	// elements, as it does after a LATERAL VIEW.
	DropInput bool `json:"dropInput,omitempty"`
}

// generatorFns are the generators and whether each is the outer form.
var generatorFns = map[string]bool{
	"explode": false, "explode_outer": true,
	"posexplode": false, "posexplode_outer": true,
	"inline": false, "inline_outer": true,
}

// UnmarshalJSON refuses a list of generators by name. Spark's SELECT list takes
// several and crosses them; this contract takes one, and a document that
// declares more should be told that rather than that it was malformed.
func (g *Generator) UnmarshalJSON(raw []byte) error {
	if t := strings.TrimSpace(string(raw)); strings.HasPrefix(t, "[") {
		return errAt("MULTIPLE_GENERATORS", "/generator",
			"a block takes exactly one generator; Spark crosses several in one SELECT and this engine does not")
	}
	type plain Generator
	var p plain
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return errAt("MALFORMED_DOCUMENT", "/generator", "%v", err)
	}
	*g = Generator(p)
	return nil
}

// Outer reports whether this is an _outer form.
func (g Generator) Outer() bool { return generatorFns[g.Fn] }

// Source names a connection and how to read it. Credentials never appear here —
// the block names a connection, and the connections file holds the URL.
type Source struct {
	Kind       string `json:"kind"`
	Connection string `json:"connection"`
	Mode       string `json:"mode"`
	Table      string `json:"table"`
	// SQL is the pushed-down query for mode "sql". The contract spells this
	// field `sql`, not `query`.
	SQL     string `json:"sql"`
	Format  string `json:"format"`
	Path    string `json:"path"`
	Catalog string `json:"catalog"`
	// Options are a file source's reader options (the schema's `options`:
	// scalars only). For an ebcdic file they are Cobrix's own names, the
	// audited set the PySpark engine allows: ebcdic_code_page, record_format,
	// record_length, is_rdw_big_endian, rdw_adjustment, string_trimming_policy.
	Options map[string]any `json:"options,omitempty"`
	// Origin is the directory of the document file this source was read from,
	// set by LoadDocument and never part of the document. A file source's
	// layout ref is a repo path: it is looked for here and in each parent, so
	// a document under <repo>/docs finds <repo>/layouts/x.cpy.
	Origin string `json:"-"`
	// SnapshotID pins an Iceberg read to one snapshot rather than the
	// current one, so a run can be repeated against exactly the rows an
	// earlier run saw, or a history build can read the table as it stood
	// before a later merge. Written as a string so it can be a `${param}`.
	SnapshotID string `json:"snapshotId,omitempty"`

	// The fields below belong to a `cdc` source (contract 1.9): a table read
	// as a log of changes rather than as a set of rows. See CDC.
	Driver string `json:"driver,omitempty"`
	// Publication and Slot belong to the postgres cdc driver.
	Publication string `json:"publication,omitempty"`
	Slot        string `json:"slot,omitempty"`
	// FullDocument is a mongodb source's policy for an update's full document:
	// "updateLookup" (the default), "whenAvailable" or "required".
	FullDocument string `json:"fullDocument,omitempty"`
	// Snapshot is when the table's existing rows are read before the stream
	// starts: "initial" (the default) reads them when the target holds no
	// committed offset, "never" starts at the log's current end or at StartAt,
	// and "when-needed" is initial, and also reads them again when the log no
	// longer holds the position the target committed.
	Snapshot string `json:"snapshot,omitempty"`
	// StartAt is where a snapshot "never" stream begins: an offset or a time.
	StartAt *StartAt `json:"startAt,omitempty"`
	// OnNewColumn says what a column added to the source mid-stream does:
	// "add" (the default) carries it into the target as a nullable column,
	// "ignore" leaves the projection as declared.
	OnNewColumn string `json:"onNewColumn,omitempty"`

	// Topic and OnBadRecord belong to the kafka cdc driver, and so does the
	// source's Format above when the kind is cdc: "debezium" (the Debezium
	// JSON envelope) or "json" (a plain object per record). The topic is the
	// table of a log with no tables; OnBadRecord is "fail" (the default) or
	// "skip".
	Topic       string `json:"topic,omitempty"`
	OnBadRecord string `json:"onBadRecord,omitempty"`
	// ConsumerGroup is an optional kafka consumer group the engine reports its
	// committed offsets to, for observability. The offset of record is the
	// target table's.
	ConsumerGroup string `json:"consumerGroup,omitempty"`

	// CaptureInstance and PollInterval belong to the sqlserver cdc driver.
	// The capture instance is the SQL Server CDC change table the stream
	// reads (default: the table's only one, or its newest); PollInterval is
	// how often the change tables are polled, a Go duration (default 1s).
	CaptureInstance string `json:"captureInstance,omitempty"`
	PollInterval    string `json:"pollInterval,omitempty"`

	// The changetable cdc driver (a generic polled change table: DB2 SQL
	// Replication CD tables, Teradata journals, trigger-maintained audit
	// tables) takes PollInterval above and these. ChangeTable is the table
	// the changes are read from; Layout is "db2-sqlrep" (the ASN CD table
	// convention is preset) or "generic" (OpColumn, Ops and SeqColumn say what
	// the columns are); TxColumn groups the rows of one transaction;
	// OrderColumn orders rows that share a SeqColumn value; TsColumn is the
	// commit time; BeforePrefix names the columns that hold an update's old
	// image, or BeforeRow says the old image is a row of its own (Ops.UpdateBefore
	// are its codes); BaseTable is read for the snapshot (default: Table).
	ChangeTable string `json:"changeTable,omitempty"`
	Layout      string `json:"layout,omitempty"`
	// FileLayout is a file source's layout object (the same JSON key as Layout,
	// which the changetable driver spells as a string); see file_layout.go.
	FileLayout   *FileLayout `json:"-"`
	OpColumn     string      `json:"opColumn,omitempty"`
	Ops          *ChangeOps  `json:"ops,omitempty"`
	SeqColumn    string      `json:"seqColumn,omitempty"`
	TxColumn     string      `json:"txColumn,omitempty"`
	OrderColumn  string      `json:"orderColumn,omitempty"`
	TsColumn     string      `json:"tsColumn,omitempty"`
	BeforePrefix string      `json:"beforePrefix,omitempty"`
	BeforeRow    bool        `json:"beforeRow,omitempty"`
	BaseTable    string      `json:"baseTable,omitempty"`

	// PDB belongs to the oracle cdc driver (which also takes PollInterval
	// above): the pluggable database holding the table, for a connection to
	// CDB$ROOT of a container database.
	PDB string `json:"pdb,omitempty"`
	// HeartbeatInterval belongs to the oracle cdc driver: how often a stream
	// with nothing to read commits the SCN it has mined to, so archived-log
	// retention cannot strand it. A duration of at least 1s (default 1m), or
	// "0" for never.
	HeartbeatInterval string `json:"heartbeatInterval,omitempty"`

	// ServerID belongs to the mysql cdc driver: the replica id it registers
	// with.
	ServerID uint32 `json:"serverId,omitempty"`
}

// StartAt positions a cdc stream that takes no snapshot.
type StartAt struct {
	LSN       string `json:"lsn,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
	// Position is "earliest" or "latest", for a log whose positions are not
	// text a person writes down (kafka).
	Position string `json:"position,omitempty"`
	// GTID and Binlog belong to mysql: a GTID set, or a file:position for a
	// server without GTIDs.
	GTID   string `json:"gtid,omitempty"`
	Binlog string `json:"binlog,omitempty"`
}

// Column is a projected column, optionally transformed and renamed.
type Column struct {
	Name      string     `json:"name"`
	Type      string     `json:"type"`
	Keep      bool       `json:"keep"`
	Alias     string     `json:"alias,omitempty"`
	Transform *Transform `json:"transform,omitempty"`
	// Reveal (contract 1.12) reads this column's protected value back to clear
	// where it is read, under a grant the vault holds. See Reveal.
	Reveal *Reveal `json:"reveal,omitempty"`
}

// Output is the name this column has downstream.
func (c Column) Output() string {
	if c.Alias != "" {
		return c.Alias
	}
	return c.Name
}

// Transform is a curated function call on the owning column.
type Transform struct {
	Fn   string `json:"fn"`
	Args []Arg  `json:"args,omitempty"`
	// Window is the OVER clause a window function runs under. Present only on
	// the window functions — row_number, rank, dense_rank, percent_rank,
	// cume_dist, ntile, lag, lead, nth_value, first_value, last_value, and the
	// aggregates sum, avg, count, min, max — and refused on anything else,
	// because a window on a scalar function does not mean anything.
	Window *Window `json:"window,omitempty"`
}

// Window declares how a window function partitions and orders the rows it
// sees. Partitioning is optional — absent, every row is one partition;
// ordering is required, because every window function this engine implements
// answers a question about position among peers — except sum, avg, count, min
// and max, which with no ordering answer over the whole partition and with one
// over Spark's default frame (range between unbounded preceding and current row).
type Window struct {
	PartitionBy []string      `json:"partitionBy,omitempty"`
	OrderBy     []WindowOrder `json:"orderBy,omitempty"`
}

// WindowOrder orders one column inside a partition. Ties keep their input
// order, so two runs of one input produce identical output.
type WindowOrder struct {
	Column string `json:"column"`
	Desc   bool   `json:"desc,omitempty"`
}

// Arg is a tagged argument: a literal value or a reference to another column.
type Arg struct {
	Kind  string `json:"kind"`
	Value any    `json:"value"`
}

// Join combines two blocks, or filters one in the passthrough case.
//
// GroupBy and Aggregates live here rather than on a node of their own, which is
// what ADR 0008 decided: grouping is a property of the join that produced the
// rows. Declaring either requires contract version 1.4.
type Join struct {
	Name       string      `json:"name"`
	Left       string      `json:"left"`
	Right      string      `json:"right,omitempty"`
	Type       string      `json:"type"`
	Using      []string    `json:"using,omitempty"`
	Filters    []string    `json:"filters,omitempty"`
	Aliases    []Alias     `json:"aliases,omitempty"`
	GroupBy    []string    `json:"groupBy,omitempty"`
	Aggregates []Aggregate `json:"aggregates,omitempty"`
	// Having filters the grouped rows, so it reads the aggregates' output
	// names rather than the input columns. `filters` is the WHERE that runs
	// before grouping; this is the HAVING that runs after.
	Having []string      `json:"having,omitempty"`
	When   *guards.Guard `json:"when,omitempty"`
}

// Aggregate is one aggregation over the rows of a group. The owning column is
// the implicit and only argument.
type Aggregate struct {
	Column string `json:"column"`
	Fn     string `json:"fn"`
	Alias  string `json:"alias,omitempty"`
	// Args are the arguments beyond the owned column, tagged the same way a
	// transform's are. percentile_approx takes a percentage and optionally an
	// accuracy; the aggregates that take none refuse any.
	Args []Arg `json:"args,omitempty"`
	// Distinct is Spark's `fn(DISTINCT col)`: each distinct non-null input is
	// aggregated once. Declaring it needs version 1.7, because an engine that
	// predates the field would ignore it and answer a different number.
	Distinct bool `json:"distinct,omitempty"`
	// WithinGroup is Spark's `WITHIN GROUP (ORDER BY ...)` for listagg. The
	// engine cannot order a group's input yet, so declaring it is a typed
	// refusal (WITHIN_GROUP_UNSUPPORTED) rather than an unknown-field error
	// that hides why.
	WithinGroup []string `json:"withinGroup,omitempty"`
}

// Grouping reports whether this join aggregates. The contract keeps groupBy and
// aggregates together, so either one means the node groups.
func (j Join) Grouping() bool { return len(j.GroupBy) > 0 || len(j.Aggregates) > 0 }

// OutputName is `alias ?? fn_column`, matching the PySpark engine. Spark's own
// default of `sum(amount)` is legal but awkward as a downstream identifier.
func (a Aggregate) OutputName() string {
	if a.Alias != "" {
		return a.Alias
	}
	return fmt.Sprintf("%s_%s", a.Fn, a.Column)
}

// Alias renames a column after a join, which is how a cross join resolves a
// name both sides carry.
type Alias struct {
	Column string `json:"column"`
	As     string `json:"as"`
}

// Target writes one block out.
type Target struct {
	Block   string        `json:"block"`
	Format  string        `json:"format"`
	Catalog string        `json:"catalog,omitempty"`
	Table   string        `json:"table,omitempty"`
	Path    string        `json:"path,omitempty"`
	Load    Load          `json:"load"`
	When    *guards.Guard `json:"when,omitempty"`
	Quality *quality.Spec `json:"quality,omitempty"`

	// Guarantees are properties this target must have, stated by the author
	// and answered by the planner before anything runs. They say what the
	// table needs rather than how to achieve it, which is the difference
	// between a pipeline that documents an intention and one that cannot be
	// run without it: a guarantee the planner cannot deliver is a refusal at
	// plan time, naming the guarantee and what contradicted it.
	//
	// See guarantee.go for the ones that exist and what each is worth.
	Guarantees []string `json:"guarantees,omitempty"`

	// Maintenance asks `serve` to compact and expire this target's table
	// between batches (contract 1.10). Only a cdc target has one.
	Maintenance *Maintenance `json:"maintenance,omitempty"`

	// Deliver sends the block's rows to a database table, a file or a Kafka
	// topic outside the lake instead of writing a table (contract 1.13). A
	// delivery target carries deliver, block and when, and nothing else. See
	// deliver.go and docs/DELIVER.md.
	Deliver *Deliver `json:"deliver,omitempty"`
}

// Load is the write mode.
//
// overwrite and append land files or replace a table. scd2 is a historized
// merge into an Iceberg table: each key's open row is closed when a tracked
// column changes and a new version opened; a deletion closes the row and
// marks it rather than removing it. Its fields are the shared schema's
// loadScd2, and the merge refuses to run without the ones it needs.
type Load struct {
	Mode     string `json:"mode"`
	Strategy string `json:"strategy,omitempty"`
	// OverwriteFilter narrows an overwrite to the rows it names, in the same
	// predicate language as a block filter, with ${name} expanded from the
	// run's parameters: "business_date = '${business_date}'" makes a gold
	// table own one day's rows per run and keep every other day's.
	OverwriteFilter string `json:"overwriteFilter,omitempty"`

	// scd2 (and upsert-style merges): the key columns.
	Keys []string `json:"keys,omitempty"`
	// TrackedColumns are the columns whose change opens a new version.
	TrackedColumns []string `json:"trackedColumns,omitempty"`
	// EffectiveFrom is the input column carrying when a version starts.
	EffectiveFrom string `json:"effectiveFrom,omitempty"`
	// EffectiveTo, CurrentFlag and DeletedFlag are the target's metadata
	// columns. They default to effective_to, is_current and is_deleted.
	EffectiveTo string `json:"effectiveTo,omitempty"`
	CurrentFlag string `json:"currentFlag,omitempty"`
	DeletedFlag string `json:"deletedFlag,omitempty"`
	// Deletes says how a deletion reaches this load.
	Deletes *Deletes `json:"deletes,omitempty"`

	// mode cdc: a keyed merge of a change feed, the shared schema's loadCdc.
	// OperationColumn carries each row's operation code, Operations says which
	// codes are inserts, updates and deletes, and DeleteMode is "hard" (the
	// row is removed) or "soft" (the row stays, DeletedFlag set).
	OperationColumn string      `json:"operationColumn,omitempty"`
	SequenceColumn  string      `json:"sequenceColumn,omitempty"`
	Operations      *Operations `json:"operations,omitempty"`
	DeleteMode      string      `json:"deleteMode,omitempty"`
}

// Operations maps a change feed's codes to what they mean.
type Operations struct {
	Insert []string `json:"insert"`
	Update []string `json:"update"`
	Delete []string `json:"delete"`
}

// Deletes mirrors loadScd2.deletes: operation, absence or none.
type Deletes struct {
	DetectedBy          string   `json:"detectedBy"`
	OperationColumn     string   `json:"operationColumn,omitempty"`
	Codes               []string `json:"codes,omitempty"`
	SnapshotAtParameter string   `json:"snapshotAtParameter,omitempty"`
}

// LoadDocument reads and validates a pipeline document from disk.
func LoadDocument(path string) (*Document, error) {
	raw, err := os.ReadFile(path) // #nosec G304 -- the pipeline document the operator runs (--file or the positional argument); only read
	if err != nil {
		return nil, err
	}
	doc, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	if abs, aerr := filepath.Abs(filepath.Dir(path)); aerr == nil {
		for i := range doc.Pipeline.Blocks {
			doc.Pipeline.Blocks[i].Source.Origin = abs
		}
	}
	return doc, nil
}

// Parse validates a pipeline document held in memory.
func Parse(raw []byte) (*Document, error) {
	var doc Document
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	if err := dec.Decode(&doc); err != nil {
		var typed *Error
		if errors.As(err, &typed) {
			return nil, typed
		}
		return nil, errAt("MALFORMED_DOCUMENT", "", "%v", err)
	}
	if err := doc.Validate(); err != nil {
		return nil, err
	}
	return &doc, nil
}

// supportedVersions are the contract versions this engine reads. It deliberately
// mirrors the PySpark engine's range: a document valid for one must be valid for
// the other, or the two engines have silently forked.
// The ladder, which the shared schema states: 1.1 quality, 1.2 when, 1.3 a
// passthrough join, 1.4 groupBy/aggregates on a join, 1.5 Iceberg or Delta
// sources, 1.6 an scd2 load declaring how deletes arrive, 1.7 aggregate
// arguments, DISTINCT, a block limit and a block generator, 1.8 target guarantees, 1.9 a `cdc` source, 1.10 target `maintenance`,
// 1.11 a block's `preserveOrder`, 1.12 a column's `reveal`, 1.13 a delivery
// target (`deliver`).
//
// Every one of them is READ. A version this engine could not read at all would
// refuse an Iceberg pipeline outright — Iceberg sources need 1.5, and this
// engine has read them since before it accepted the version, which made every
// such document unrunnable here. What the engine cannot honour is refused by
// name instead, by the capability check: an scd2 load is not in
// supportedLoadModes and stops the run naming the feature. Incomplete, never
// quietly wrong.
var supportedVersions = map[string]bool{
	"1.0": true, "1.1": true, "1.2": true, "1.3": true, "1.4": true,
	"1.5": true, "1.6": true, "1.7": true, "1.8": true, "1.9": true, "1.10": true,
	"1.11": true, "1.12": true, "1.13": true,
}

// Validate checks the document's structure, returning the first typed error.
func (d *Document) Validate() error {
	if !supportedVersions[d.Version] {
		return errAt("UNSUPPORTED_VERSION", "/version",
			"%q is not a version this engine reads", d.Version)
	}
	p := &d.Pipeline
	if strings.TrimSpace(p.Name) == "" {
		return errAt("MISSING_NAME", "/pipeline/name", "a pipeline needs a name")
	}
	if len(p.Blocks) == 0 {
		return errAt("NO_BLOCKS", "/pipeline/blocks", "a pipeline needs at least one block")
	}

	names := map[string]string{} // node name -> what defined it
	for i, b := range p.Blocks {
		ptr := fmt.Sprintf("/pipeline/blocks/%d", i)
		// An engine that predates the field would read the whole table rather
		// than the cap, which is the failure a version gate exists to prevent.
		if b.Limit != nil && versionBefore(d.Version, "1.7") {
			return errAt("UNDECLARED_FEATURE", ptr+"/limit",
				"a block limit needs version 1.7; this document declares %s", d.Version)
		}
		// An engine that predates the field would not know the order was
		// asked for.
		if b.PreserveOrder && versionBefore(d.Version, "1.11") {
			return errAt("UNDECLARED_FEATURE", ptr+"/preserveOrder",
				"a block's preserveOrder needs version 1.11; this document declares %s", d.Version)
		}
		if b.Limit != nil && *b.Limit <= 0 {
			return errAt("INVALID_LIMIT", ptr+"/limit",
				"a limit reads a positive number of rows; %d reads nothing", *b.Limit)
		}
		if b.Name == "" {
			return errAt("MISSING_NAME", ptr+"/name", "a block needs a name")
		}
		if prev, dup := names[b.Name]; dup {
			return errAt("DUPLICATE_NODE", ptr+"/name",
				"%q is already defined by a %s", b.Name, prev)
		}
		names[b.Name] = "block"

		if b.Source.Kind == "" {
			return errAt("MISSING_SOURCE", ptr+"/source", "a block needs a source")
		}
		switch b.Source.Kind {
		case "jdbc", "odbc":
			if b.Source.Connection == "" {
				return errAt("MISSING_CONNECTION", ptr+"/source/connection",
					"a %s source names a connection", b.Source.Kind)
			}
			switch b.Source.Mode {
			case "table":
				if b.Source.Table == "" {
					return errAt("MISSING_TABLE", ptr+"/source/table",
						"mode \"table\" needs a table")
				}
			case "sql":
				if b.Source.SQL == "" {
					return errAt("MISSING_QUERY", ptr+"/source/sql",
						"mode \"sql\" needs a query")
				}
			default:
				return errAt("UNSUPPORTED_MODE", ptr+"/source/mode",
					"%q is not a source mode", b.Source.Mode)
			}
		case "file":
			if b.Source.Format == "" {
				return errAt("MISSING_FORMAT", ptr+"/source/format", "a file source needs a format")
			}
			if err := b.Source.validateFileLayout(ptr + "/source"); err != nil {
				return err
			}
		case "iceberg", "delta":
			if b.Source.Table == "" {
				return errAt("MISSING_TABLE", ptr+"/source/table",
					"a governed table source needs a table")
			}
		case "cdc":
			if err := b.validateCDC(ptr, d.Version); err != nil {
				return err
			}
		default:
			return errAt("UNSUPPORTED_SOURCE", ptr+"/source/kind",
				"%q is not a source kind", b.Source.Kind)
		}
		if b.Source.FileLayout != nil && b.Source.Kind != "file" {
			return errAt("INVALID_LAYOUT", ptr+"/source/layout",
				"a layout object belongs to a file source, not a %s source", b.Source.Kind)
		}
		if b.Source.SnapshotID != "" && b.Source.Kind != "iceberg" {
			return errAt("UNSUPPORTED_SNAPSHOT", ptr+"/source/snapshotId",
				"snapshotId pins an Iceberg read; a %s source has no snapshot", b.Source.Kind)
		}

		if len(b.Columns) == 0 {
			return errAt("NO_COLUMNS", ptr+"/columns", "a block projects at least one column")
		}
		for j, filterText := range b.Filters {
			if strings.TrimSpace(filterText) == "" {
				return errAt("EMPTY_FILTER", fmt.Sprintf("%s/filters/%d", ptr, j),
					"a filter cannot be blank")
			}
		}
		seen := map[string]bool{}
		for j, c := range b.Columns {
			cptr := fmt.Sprintf("%s/columns/%d", ptr, j)
			if c.Name == "" {
				return errAt("MISSING_NAME", cptr+"/name", "a column needs a name")
			}
			if seen[c.Output()] {
				return errAt("DUPLICATE_COLUMN", cptr,
					"%q is projected twice; alias one of them", c.Output())
			}
			seen[c.Output()] = true
			if c.Transform != nil && c.Transform.Fn == "" {
				return errAt("MISSING_FUNCTION", cptr+"/transform/fn",
					"a transform needs a function")
			}
			for k, a := range c.Transform.args() {
				if a.Kind != "literal" && a.Kind != "column" {
					return errAt("UNSUPPORTED_ARGUMENT",
						fmt.Sprintf("%s/transform/args/%d/kind", cptr, k),
						"an argument is a literal or a column, not %q", a.Kind)
				}
			}
		}

		if err := b.validateReveal(ptr, d.Version); err != nil {
			return err
		}

		if err := b.validateGenerator(ptr, d.Version); err != nil {
			return err
		}

		if err := b.Quality.Validate(); err != nil {
			return errAt("QUALITY_INVALID", ptr+"/quality", "%v", err)
		}
	}

	for i, j := range p.Joins {
		ptr := fmt.Sprintf("/pipeline/joins/%d", i)
		if j.Name == "" {
			return errAt("MISSING_NAME", ptr+"/name", "a join needs a name")
		}
		if prev, dup := names[j.Name]; dup {
			return errAt("DUPLICATE_NODE", ptr+"/name", "%q is already defined by a %s", j.Name, prev)
		}
		if _, ok := names[j.Left]; !ok {
			return errAt("UNKNOWN_INPUT", ptr+"/left", "%q is not a defined node", j.Left)
		}
		if j.Type == "passthrough" {
			if j.Right != "" {
				return errAt("UNEXPECTED_INPUT", ptr+"/right",
					"a passthrough join takes one input")
			}
			// The contract requires filters here. A passthrough with none is a
			// node that does nothing, and the PySpark engine rejects it — so
			// this engine must too, or a document valid for one is invalid for
			// the other.
			if len(j.Filters) == 0 {
				return errAt("SCHEMA_VIOLATION", ptr+"/filters",
					"a passthrough join requires filters")
			}
		} else {
			if _, ok := names[j.Right]; !ok {
				return errAt("UNKNOWN_INPUT", ptr+"/right", "%q is not a defined node", j.Right)
			}
			if j.Type != "cross" && len(j.Using) == 0 {
				return errAt("MISSING_JOIN_KEYS", ptr+"/using",
					"a %s join needs join keys", j.Type)
			}
		}
		// A document that uses a feature without declaring the version that
		// unlocks it is rejected, rather than quietly accepted by an engine
		// that happens to understand it.
		if j.Grouping() && versionBefore(d.Version, "1.4") {
			return errAt("UNDECLARED_FEATURE", ptr+"/groupBy",
				"grouping needs version 1.4; this document declares %s", d.Version)
		}
		for k, a := range j.Aggregates {
			aptr := fmt.Sprintf("%s/aggregates/%d", ptr, k)
			if a.Column == "" {
				return errAt("MISSING_COLUMN", aptr+"/column", "an aggregate needs a column")
			}
			if a.Fn == "" {
				return errAt("MISSING_FUNCTION", aptr+"/fn", "an aggregate needs a function")
			}
			// Arguments are validated by the aggregate package, which owns what
			// each function takes and what each one means. The version gate is
			// what belongs here: an engine that predates the field would ignore
			// a percentage and answer a different number, so a document that
			// carries one has to say which contract it was written against.
			if len(a.Args) > 0 && versionBefore(d.Version, "1.7") {
				return errAt("UNDECLARED_FEATURE", aptr+"/args",
					"aggregate arguments need version 1.7; this document declares %s", d.Version)
			}
			if (a.Distinct || len(a.WithinGroup) > 0) && versionBefore(d.Version, "1.7") {
				return errAt("UNDECLARED_FEATURE", aptr+"/distinct",
					"DISTINCT and WITHIN GROUP on an aggregate need version 1.7; this document declares %s", d.Version)
			}
		}
		names[j.Name] = "join"
	}

	if len(p.Targets) == 0 {
		return errAt("NO_TARGETS", "/pipeline/targets", "a pipeline needs at least one target")
	}
	cdcBlock := map[string]bool{}
	for _, b := range p.Blocks {
		cdcBlock[b.Name] = b.IsCDC()
	}
	for i, t := range p.Targets {
		ptr := fmt.Sprintf("/pipeline/targets/%d", i)
		if _, ok := names[t.Block]; !ok {
			return errAt("UNKNOWN_INPUT", ptr+"/block", "%q is not a defined node", t.Block)
		}
		if t.Deliver != nil {
			if err := t.validateDeliver(ptr, d.Version); err != nil {
				return err
			}
			continue
		}
		if t.Load.Mode == "" {
			return errAt("MISSING_LOAD_MODE", ptr+"/load/mode", "a target needs a load mode")
		}
		if err := t.Quality.Validate(); err != nil {
			return errAt("QUALITY_INVALID", ptr+"/quality", "%v", err)
		}
		// The names, here. Whether they hold is the planner's answer, and it
		// needs the computed schemas to give it.
		if err := validateGuarantees(ptr+"/guarantees", t.Guarantees); err != nil {
			return err
		}
		if err := t.Maintenance.validate(ptr+"/maintenance", d.Version, cdcBlock[t.Block]); err != nil {
			return err
		}
	}
	if err := validateDeliveryDestinations(p.Targets); err != nil {
		return err
	}
	return d.validateCDCGraph()
}

// validateGenerator checks what the document alone can say about a block's
// generator. What needs types — that the column is an array, how many columns
// a function generates, whether an alias collides — is the planner's, which
// has the schema.
func (b Block) validateGenerator(ptr, version string) error {
	g := b.Generator
	if g == nil {
		return nil
	}
	gptr := ptr + "/generator"
	// An engine that predates the field would ignore it and return the
	// unexpanded rows, which is the failure a version gate exists to prevent.
	if versionBefore(version, "1.7") {
		return errAt("UNDECLARED_FEATURE", gptr,
			"a generator needs version 1.7; this document declares %s", version)
	}
	if _, ok := generatorFns[g.Fn]; !ok {
		return errAt("UNKNOWN_GENERATOR", gptr+"/fn",
			"%q is not a generator; explode, explode_outer, posexplode, posexplode_outer, inline and inline_outer are", g.Fn)
	}
	if g.Column == "" {
		return errAt("MISSING_COLUMN", gptr+"/column", "a generator needs the column it expands")
	}
	found := false
	kept := false
	for _, c := range b.Columns {
		kept = kept || c.Keep
	}
	for _, c := range b.Columns {
		if (c.Keep || !kept) && c.Output() == g.Column {
			found = true
		}
		// Spark evaluates a window in the same SELECT over the expanded rows.
		// Computing it there needs the window to run after the expansion, which
		// this engine does not do; running it before would be a different
		// answer, so the pair is refused.
		if c.Transform != nil && c.Transform.Window != nil {
			return errAt("GENERATOR_WITH_WINDOW", gptr,
				"%q is a window function in the same block as a generator; Spark computes it over the expanded rows and this engine cannot yet", c.Output())
		}
	}
	if !found {
		return errAt("COLUMN_NOT_FOUND", gptr+"/column",
			"%q is not a projected column of this block", g.Column)
	}
	seen := map[string]bool{}
	for i, name := range g.As {
		if strings.TrimSpace(name) == "" {
			return errAt("MISSING_NAME", fmt.Sprintf("%s/as/%d", gptr, i), "a generated column needs a name")
		}
		if seen[name] {
			return errAt("DUPLICATE_COLUMN", fmt.Sprintf("%s/as/%d", gptr, i),
				"%q names two generated columns", name)
		}
		seen[name] = true
	}
	return nil
}

func (t *Transform) args() []Arg {
	if t == nil {
		return nil
	}
	return t.Args
}

// Connections is the credentials file a source's connection name resolves
// against. It is separate from the pipeline so lineage can name a dataset
// without the pipeline knowing the host.
type Connections struct {
	Connections map[string]Connection `json:"connections"`
}

// Connection is one entry from that file.
//
// A URL usually carries the credential, so a committed connections file
// should hold urlRef — a reference the engine resolves at run time (env:,
// file:, vault:, awssm:, azkv:) — rather than url. propertiesRef does the
// same for individual driver properties such as a password. The literal
// forms remain for a file that is generated on the machine that runs it.
type Connection struct {
	URL           string            `json:"url"`
	URLRef        string            `json:"urlRef,omitempty"`
	Driver        string            `json:"driver"`
	Properties    map[string]string `json:"properties"`
	PropertiesRef map[string]string `json:"propertiesRef,omitempty"`
	BasePath      string            `json:"basePath"`
	// Egress is the environment's statement about where this connection
	// leads: "permitted" says the destination is on-premises, inside the
	// boundary clear values may reach; "protected" says only protected
	// values may go there. A delivery that would receive a revealed column
	// is refused unless its connection is permitted, here and in Artio Run,
	// which reads the same file (internal/egress, docs/DELIVER.md).
	Egress string `json:"egress,omitempty"`

	// urlFromRef and urlLiteral keep the url as the file wrote it once
	// Resolve has replaced it with a reference's value: whether a
	// destination is on premises is read from what the file states, never
	// from what a reference resolves to (LiteralURL).
	urlFromRef bool
	urlLiteral string

	// URLPrevious and PropertiesPrevious hold the version before the last
	// rotation of each resolved reference, when the backend still has one.
	// A source that is refused with the current credential retries with
	// these. Never read from a file and never written to one.
	URLPrevious        string            `json:"-"`
	PropertiesPrevious map[string]string `json:"-"`
}

// LiteralURL is the url the connections file states, before any urlRef was
// resolved into it.
func (c Connection) LiteralURL() string {
	if c.urlFromRef {
		return c.urlLiteral
	}
	return c.URL
}

// Previous returns the connection as it was before the last rotation of
// its references, and whether there is one.
func (c Connection) Previous() (Connection, bool) {
	if c.URLPrevious == "" && len(c.PropertiesPrevious) == 0 {
		return c, false
	}
	p := c
	if c.URLPrevious != "" {
		p.URL = c.URLPrevious
	}
	if len(c.PropertiesPrevious) > 0 {
		p.Properties = make(map[string]string, len(c.Properties))
		for k, v := range c.Properties {
			p.Properties[k] = v
		}
		for k, v := range c.PropertiesPrevious {
			p.Properties[k] = v
		}
	}
	return p, true
}

// Resolve fills every reference in the connections with its value. A
// connection that has both a literal and a reference keeps the reference's
// value, because the reference is the one that follows a rotation.
func (c *Connections) Resolve(ctx context.Context, r *secrets.Resolver) error {
	for name, conn := range c.Connections {
		if conn.URLRef != "" {
			s, err := r.Resolve(ctx, conn.URLRef)
			if err != nil {
				return errAt("CONNECTION_SECRET", name, "%v", err)
			}
			if !conn.urlFromRef {
				conn.urlFromRef, conn.urlLiteral = true, conn.URL
			}
			conn.URL = s.Value
			conn.URLPrevious = s.Previous
		}
		for k, ref := range conn.PropertiesRef {
			s, err := r.Resolve(ctx, ref)
			if err != nil {
				return errAt("CONNECTION_SECRET", name+"."+k, "%v", err)
			}
			if conn.Properties == nil {
				conn.Properties = map[string]string{}
			}
			conn.Properties[k] = s.Value
			if s.Previous != "" {
				if conn.PropertiesPrevious == nil {
					conn.PropertiesPrevious = map[string]string{}
				}
				conn.PropertiesPrevious[k] = s.Previous
			}
		}
		c.Connections[name] = conn
	}
	return nil
}

// LoadConnections reads the connections file.
func LoadConnections(path string) (*Connections, error) {
	raw, err := os.ReadFile(path) // #nosec G304 -- the connections file the operator names (--connections); only read
	if err != nil {
		return nil, err
	}
	return ParseConnections(raw)
}

// CatalogNames lists every catalog the document names, sources, targets and
// dead letters, in the order they appear, once each.
func (d *Document) CatalogNames() []string {
	var out []string
	seen := map[string]bool{}
	add := func(n string) {
		if n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	for _, b := range d.Pipeline.Blocks {
		add(b.Source.Catalog)
		if b.Quality != nil {
			add(b.Quality.DeadLetter.Catalog)
		}
	}
	for _, t := range d.Pipeline.Targets {
		add(t.Catalog)
		if t.Quality != nil {
			add(t.Quality.DeadLetter.Catalog)
		}
	}
	return out
}
