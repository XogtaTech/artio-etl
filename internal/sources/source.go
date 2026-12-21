package sources

import (
	"context"
	"fmt"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// Dataset is the lineage name for what was read, alongside the rows.
type Dataset struct {
	Namespace string
	Name      string
}

// Streamed is a source opened for reading: its schema and lineage name, known
// before a row is fetched, and the batches themselves.
//
// The schema comes first because a caller has to plan against it — which
// columns a join keys on, what an output file's header is — and because a
// stream that had to be started to answer that would have to be restarted.
type Streamed struct {
	Fields  []frame.Field
	Dataset Dataset
	// Batches must be consumed, once. It holds a database cursor or an open
	// file until it is drained or the consumer stops early, both of which
	// release it; abandoning it without ranging over it does not.
	Batches frame.Stream
	// Residual holds the conjuncts of the declared filters that the source
	// could not evaluate exactly as the engine does. Open has already applied
	// them to Batches; they are listed so a caller can see what was not pushed.
	Residual []*predicate.Expr
	// filtersApplied says the source evaluated every declared filter itself
	// (the pushed ones and the residual), so Open must not apply Residual again.
	filtersApplied bool
	// Replayable says reading the same source again, with the same columns or
	// fewer and the same filters, yields the same rows in the same order: the
	// table is pinned to one snapshot and delivery is ordered. A caller that
	// can use two passes (a narrow one to decide, a wide one to read what was
	// decided on) may rely on it; every other source reports false.
	Replayable bool
	// Snapshot is the snapshot id a Replayable read is of; reopening the
	// source with it as Source.SnapshotId reads the same table state.
	Snapshot string
	// Skips is the log of records an ebcdic file read dropped, nil when the
	// read was not asked to skip. Complete once Batches is drained.
	Skips *SkipLog
	// Warnings are the reader settings that weaken the read's transport, as
	// the embedded mainframeconv reports them (config.Config.Warnings: an
	// s3_endpoint over plain http). The settings are the customer's, so they
	// are allowed; the run records each one in its result and on stderr.
	Warnings []string
}

// A batch is sized in rows by default and in bytes when the run has a budget.
//
// Rows is the wrong unit in principle: 8192 rows of a six-column table is
// 800KB, and 8192 rows of a 333-column table is nearly 40MB — one constant
// producing batches two orders of magnitude apart. But it is the right unit in
// practice for an unbounded run, and that is a measurement rather than a
// preference. On a 333-column pipeline, byte-shaped batches fell to a few
// hundred rows, cost about 9% of the wall clock in per-batch overhead, and
// saved only 4% of the peak — because a pipeline's memory was never in its
// batches. It was in the materialised build sides, which is what `--memory`
// addresses by sharding them.
//
// Where byte-shaping is decisive is the spilling path. With 8192-row batches at
// 333 columns, the same pipeline under a 64MiB budget had not finished after 66
// minutes and was using 9% of a core — thrashing, not computing. Byte-shaped, it
// took 8.7 minutes. So the batch is bounded exactly when the run asked to be
// bounded, and left alone otherwise.
const (
	// DefaultBatchRows is the row count an unbounded run uses.
	DefaultBatchRows = 8192
	// TargetBatchBytes is what a batch should weigh when a budget is set.
	TargetBatchBytes = 1 << 20
	// The bounds on a byte-shaped batch. A batch of a handful of rows spends
	// more time in per-batch overhead than in work; a batch of a hundred
	// thousand is the memory problem again.
	MinBatchRows = 256
	MaxBatchRows = 8192
)

// BatchRowsFor is how many rows of this schema weigh TargetBatchBytes.
func BatchRowsFor(fields []frame.Field) int {
	rowBytes := frame.RowBytes(fields)
	if rowBytes < 1 {
		rowBytes = 1
	}
	n := TargetBatchBytes / rowBytes
	if n < MinBatchRows {
		return MinBatchRows
	}
	if n > MaxBatchRows {
		return MaxBatchRows
	}
	return int(n)
}

// ReadOptions shapes how a source is read. The zero value is the default: one
// connection, a row-counted batch size, no byte ceiling.
type ReadOptions struct {
	// BatchRows fixes the rows per batch. Zero lets the reader choose.
	BatchRows int
	// Bounded sizes batches by bytes rather than rows, which is what a run
	// with a memory budget wants.
	Bounded bool
	// Readers is how many connections read one table at once. Zero or one
	// keeps the single connection, which is the default because splitting
	// gives up the order rows arrive in. Only Postgres tables can be split.
	Readers int
	// Ctx cancels a read the caller has given up on: a database that has
	// stopped answering, a process the scheduler is tearing down. Nil means
	// context.Background.
	Ctx context.Context
	// Filters are declared block predicates, pushed into the source's WHERE
	// clause so unread rows cost nothing. They are compiled by this package
	// and validated against the declared columns before a connection opens.
	Filters []string
	// EngineFilters are further conjuncts the caller proved the read may apply
	// itself because they name only this table's plain columns, and that no
	// source can be sent as text (CASE, arithmetic, IS DISTINCT FROM, RLIKE).
	// The reader that selects rows in its scan (the Iceberg fast reader) runs
	// them there, after the declared and pushed filters; every other reader
	// ignores them, since the caller applies them downstream regardless.
	EngineFilters []*predicate.Expr
	// Limit caps the rows this read yields. Pushed into the query where the
	// dialect can say it, and enforced over the batch stream regardless.
	Limit int
	// Positions asks a Replayable read to carry each row's raw position (its
	// place among every row of the snapshot's files, in read order, before
	// any filter) as a trailing int column named PositionField, so a caller
	// can name rows to a later read of the same snapshot. Readers that cannot
	// replay ignore it.
	Positions bool
	// Keep, sorted ascending, are raw positions (as Positions reports them)
	// of the only rows a Replayable read should yield: a selection decided by
	// an earlier, narrower read of the same snapshot, applied in the scan so
	// the columns of the rows not kept are never decoded. Readers that cannot
	// replay ignore it.
	Keep []int64
	// Skip, when it carries a bound, makes an ebcdic file source drop a record
	// that does not decode instead of failing on it, and counts what it
	// dropped. It is the caller's choice and not the document's: the PySpark
	// engine has no such option, so the document cannot ask. Other sources
	// ignore it.
	Skip *SkipLog
}

// Open prepares a block's source for streaming.
func Open(
	src contract.Source, cols []contract.Column,
	conns *contract.Connections, cats Catalogs, opt ReadOptions,
) (*Streamed, error) {
	if opt.Ctx == nil {
		opt.Ctx = context.Background()
	}
	var (
		s   *Streamed
		err error
	)
	switch src.Kind {
	case "jdbc", "odbc":
		s, err = openJDBC(src, cols, conns, opt)
	case "iceberg":
		s, err = openIceberg(src, cols, cats, opt)
	case "file":
		s, err = openEBCDIC(src, cols, conns, opt)
	default:
		return nil, fmt.Errorf(
			"UNSUPPORTED_SOURCE: %q is not implemented by the Go engine yet", src.Kind)
	}
	if err != nil {
		return nil, err
	}
	// What the source did not take is evaluated here, on its rows, before the
	// cap: a row limit pushed to the database before this filter would count
	// rows the filter then removes.
	if len(s.Residual) > 0 && !s.filtersApplied {
		if s.Batches, err = keepResidual(s.Fields, s.Batches, cols, s.Residual); err != nil {
			return nil, err
		}
	}
	// The cap is applied here as well as pushed, so it holds for a source whose
	// dialect cannot express it and for mode "sql", whose query is the
	// document's own and must not be rewritten. Where it was pushed this
	// truncates nothing, because the rows never arrived.
	if opt.Limit > 0 {
		s.Batches = limitStream(s.Batches, opt.Limit)
	}
	return s, nil
}

// Read materialises a block's source.
//
// It is Open drained into one frame, so the streaming path is the only
// implementation and the two cannot disagree about a type coercion or a null.
func Read(src contract.Source, cols []contract.Column, conns *contract.Connections, cats Catalogs) (*frame.Frame, Dataset, error) {
	s, err := Open(src, cols, conns, cats, ReadOptions{})
	if err != nil {
		return nil, Dataset{}, err
	}
	f, err := frame.Collect(s.Batches)
	if err != nil {
		return nil, s.Dataset, err
	}
	if f == nil {
		// An empty source is still a frame with a schema; a nil one would make
		// every downstream operator special-case it.
		f = frame.New(s.Fields)
	}
	return f, s.Dataset, nil
}

// FiltersApplied reports whether the source evaluated every filter it was
// given exactly as the engine would: the declared ones, the pushed ones and
// the engine-only conjuncts (ReadOptions.EngineFilters). A caller that
// routed a downstream filter's conjuncts into this read need not evaluate
// them again on the rows that come out of it.
func (s *Streamed) FiltersApplied() bool { return s.filtersApplied }
