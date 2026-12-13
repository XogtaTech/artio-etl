package runner

// The resident side of the engine: a document with cdc blocks, run until it is
// stopped.
//
// Each block is one pipeline of three stages joined by a bounded queue:
//
//	connector ──(queue of batches)──> collapse + project + merge ──> Iceberg commit ──> ack
//
// The connector reads the source's log and cuts batches at transaction
// boundaries. The stage after it collapses a batch to the final state of each
// key, runs the block's projection over the rows exactly as a batch run would
// (so a tokenizing transform sees every change), and merges the result into
// the target with the batch's offset in the same commit. Only after that
// commit is the source told it may recycle the log.
//
// Memory is bounded by construction: the queue holds QueueDepth batches, the
// connector blocks when it is full, and a blocked connector stops reading the
// socket, so the pressure reaches the database's walsender instead of
// accumulating here.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdc"
	_ "github.com/xogtatech/artio-etl/internal/cdc/changetable" // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/databricks"  // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/kafka"       // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/mongo"       // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/mysql"       // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/oracle"      // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/postgres"    // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/snowflake"   // registers the driver
	_ "github.com/xogtatech/artio-etl/internal/cdc/sqlserver"   // registers the driver
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/progress"
	"github.com/xogtatech/artio-etl/internal/targets"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// The columns a cdc block's source offers beside the table's own, for the
// projection and the target to use: what the change was, where it sits in the
// log, and when it committed.
const (
	CDCOp = "_cdc_op" // "I", "U" or "D"
	// CDCSeq is the change's log position as one number. It never decreases
	// along the changes of one key, which is all a target's sequence column
	// needs. Whether it is also ordered across keys depends on the driver:
	// postgres (the LSN), mysql (transactions executed, or file number and
	// position), mongodb (cluster time and increment) and sqlserver (the
	// commit LSN packed into 63 bits) are one total order of the table; kafka
	// is the record's offset inside its partition, ordered only within one
	// partition, which is where one key lives.
	CDCSeq = "_cdc_seq"
	CDCTs  = "_cdc_ts" // the transaction's commit time
)

// CDCOptions configures a resident run.
type CDCOptions struct {
	Options
	// Batch bounds a batch by rows and time; the defaults are 10k and 1s.
	Batch cdc.BatchOptions
	// QueueDepth is how many batches wait between the connector and the sink.
	QueueDepth int
	// Listen serves /healthz, /metrics and /progress. An address with no host
	// binds 127.0.0.1.
	Listen string
	// AllowOrigin is the browser origin allowed to read those endpoints; empty
	// sends no CORS header.
	AllowOrigin string
	Log         *slog.Logger
	// From re-streams from a position: an offset or an RFC3339 time.
	From string
	// ExitWhenCaughtUp stops once the committed position reaches the source's
	// end of log, for replays and tests.
	ExitWhenCaughtUp bool
	// SnapshotCommitRows is how many snapshot rows one commit carries.
	SnapshotCommitRows int
	// Ready is closed once every block has finished its snapshot and is
	// streaming.
	Ready chan<- struct{}
}

// CheckCDC is what `validate` adds for a cdc document: the contract has
// checked its shape; this checks what only the engine knows.
func CheckCDC(doc *contract.Document) error {
	for _, b := range doc.Pipeline.Blocks {
		if !b.IsCDC() {
			continue
		}
		if _, err := cdc.Lookup(b.Source.Driver); err != nil {
			return err
		}
		if err := checkCDCColumns(b); err != nil {
			return err
		}
	}
	return nil
}

// Serve runs every cdc block of the document until ctx ends or one of them
// fails. A stop request lets the batch being committed finish.
func Serve(ctx context.Context, doc *contract.Document, o CDCOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !doc.HasCDC() {
		return cdc.Errorf(cdc.ErrNoCDCBlock, "the document has no cdc block; use `artio-etl run`")
	}
	if err := Check(doc); err != nil {
		return err
	}
	if err := CheckCDC(doc); err != nil {
		return err
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.QueueDepth <= 0 {
		o.QueueDepth = 4
	}
	if o.SnapshotCommitRows <= 0 {
		o.SnapshotCommitRows = 100_000
	}
	o.Batch = o.Batch.Defaults()
	transforms.SetRunStart(time.Now().UTC())

	m := &CDCMetrics{pipeline: doc.Pipeline.Name, started: time.Now(), blocks: map[string]*blockMetrics{}}
	collector := progress.New("", doc.Pipeline.Name, time.Now())
	if o.Listen != "" {
		addr, err := progress.Serve(ctx, o.Listen, collector, progress.Options{Every: time.Second, AllowOrigin: o.AllowOrigin, Extra: m.routes})
		if err != nil {
			return err
		}
		o.Log.Info("serving health and metrics", "addr", addr)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		ready    = make(chan struct{}, len(doc.Pipeline.Blocks))
	)
	for _, b := range doc.Pipeline.Blocks {
		var t contract.Target
		for _, tt := range doc.Pipeline.Targets {
			if tt.Block == b.Name {
				t = tt
			}
		}
		bm := m.add(b.Name, t.Table, b.Source.Driver)
		cb := &cdcBlock{b: b, t: t, o: o, m: bm, log: o.Log.With("block", b.Name), ready: ready, cancelAll: cancel}
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := cb.run(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				bm.fail(err)
				cb.log.Error("stopped", "error", err.Error(), "code", cdc.CodeOf(err))
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				cancel()
				return
			}
			bm.setState("stopped")
		}()
	}
	if o.Ready != nil {
		go func() {
			for range doc.Pipeline.Blocks {
				select {
				case <-ready:
				case <-ctx.Done():
					return
				}
			}
			close(o.Ready)
		}()
	}
	if o.ExitWhenCaughtUp {
		go m.exitWhenCaughtUp(ctx, cancel)
	}
	wg.Wait()
	collector.Finish("stopped")
	return firstErr
}

// cdcBlock is one block's resident pipeline.
type cdcBlock struct {
	b         contract.Block
	t         contract.Target
	o         CDCOptions
	m         *blockMetrics
	log       *slog.Logger
	ready     chan<- struct{}
	cancelAll func()

	conn cdc.Connector
	sink *targets.CDCSink
	load contract.Load // the target's load as the sink sees it

	baseline map[string]bool // source columns at start
	schema   *cdc.Schema
	cols     []contract.Column
	proj     *projection
	version  int
	srcNames []string
	required []string

	committed cdc.Offset

	// maint is the target's maintenance schedule, nil when it has none.
	maint *maintenance
}

// table is what the source reads: schema.table, or a kafka topic.
func (cb *cdcBlock) table() string { return cb.b.Source.CDCTable() }

func (cb *cdcBlock) onNew() bool { return cb.b.Source.OnNewColumn != "ignore" }

// keysOf maps the target's merge keys, which are output names, to the source
// columns they are projected from.
func (cb *cdcBlock) keysOf() ([]string, error) {
	var out []string
	for _, k := range cb.load.Keys {
		found := false
		for _, c := range keptColumns(cb.b.Columns) {
			if c.Output() == k {
				out = append(out, c.Name)
				found = true
				break
			}
		}
		if !found {
			return nil, cdc.Errorf(cdc.ErrKeyNotProjected, "the target merges on %q, which the block does not project", k)
		}
	}
	return out, nil
}

func (cb *cdcBlock) run(ctx context.Context) error {
	cb.m.setState("starting")
	cb.load = cb.t.Load
	if cb.load.Mode == "scd2" && cb.load.EffectiveFrom == "" {
		cb.load.EffectiveFrom = CDCTs
	}
	cb.t.Load = cb.load
	keys, err := cb.keysOf()
	if err != nil {
		return err
	}
	declared := map[string]string{}
	for _, c := range cb.b.Columns {
		if c.Type != "" && !strings.HasPrefix(c.Name, "_cdc_") {
			declared[c.Name] = c.Type
		}
	}
	drv, err := cdc.Lookup(cb.b.Source.Driver)
	if err != nil {
		return err
	}
	conns := cb.o.Connections
	if conns == nil {
		return fmt.Errorf("CONNECTION_UNAVAILABLE: no connections file")
	}
	connection, ok := conns.Connections[cb.b.Source.Connection]
	if !ok {
		return fmt.Errorf("CONNECTION_UNAVAILABLE: no connection named %q", cb.b.Source.Connection)
	}
	cfg := CDCConfig(cb.b.Name, cb.b.Source, connection)
	cfg.Keys, cfg.Batch, cfg.Log, cfg.Declared, cfg.OnReconnect = keys, cb.o.Batch, cb.log, declared, cb.m.reconnected
	var replayOffset cdc.Offset
	if cb.o.From != "" {
		if cb.load.Mode == "scd2" {
			return cdc.Errorf(cdc.ErrReplayHistorized,
				"replaying into a historized table would open versions out of order: older changes applied over a newer state are not undone by what follows. Replay into a replace (cdc) target")
		}
		if t, terr := time.Parse(time.RFC3339, cb.o.From); terr == nil {
			cfg.StartAfter = t
		} else if replayOffset, err = parseReplayOffset(cb.o.From, cb.b.Source.Driver); err != nil {
			return err
		}
	}
	if cb.b.Source.StartAt != nil && cb.b.Source.StartAt.Timestamp != "" {
		t, terr := time.Parse(time.RFC3339, cb.b.Source.StartAt.Timestamp)
		if terr != nil {
			return cdc.Errorf("INVALID_START_AT", "startAt.timestamp %q is not RFC 3339", cb.b.Source.StartAt.Timestamp)
		}
		cfg.StartAfter = t
	}
	if cb.conn, err = drv.Open(cfg); err != nil {
		return err
	}
	defer cb.conn.Close()

	if cb.schema, err = cb.conn.Schema(ctx, cb.table()); err != nil {
		return err
	}
	cb.baseline = map[string]bool{}
	for _, f := range cb.schema.Fields {
		cb.baseline[f.Name] = true
	}
	cb.required = nil
	for _, n := range []string{cb.load.OperationColumn, cb.load.SequenceColumn, cb.load.EffectiveFrom} {
		if n != "" && strings.HasPrefix(n, "_cdc_") {
			cb.required = append(cb.required, n)
		}
	}
	if cb.load.Mode == "scd2" && cb.load.Deletes != nil && cb.load.Deletes.OperationColumn != "" {
		cb.required = append(cb.required, cb.load.Deletes.OperationColumn)
	}
	if err := cb.rebuild(cb.schema); err != nil {
		return err
	}

	if cb.o.Catalogs == nil {
		return fmt.Errorf("UNKNOWN_CATALOG: no catalogs file")
	}
	cat, _, err := cb.o.Catalogs.OpenForWrite(ctx, cb.t.Catalog)
	if err != nil {
		return err
	}
	if cb.sink, err = targets.OpenCDCSink(ctx, cat, cb.t, cb.b.Name, cb.proj.fields); err != nil {
		return err
	}
	if cb.maint, err = newMaintenance(cb.t.Maintenance); err != nil {
		return err
	}
	cb.m.mu.Lock()
	cb.m.maintOn = cb.maint.active()
	cb.m.mu.Unlock()
	cb.m.filesFrom(cb.sink)

	from, err := cb.start(ctx, replayOffset)
	if err != nil {
		return err
	}
	return cb.stream(ctx, from)
}

func parseReplayOffset(s, driver string) (cdc.Offset, error) {
	if !strings.Contains(s, ":") || strings.Count(s, ":") == 0 || !strings.HasPrefix(s, driver+":") {
		s = driver + ":" + s
	}
	return cdc.ParseOffset(s)
}

// start decides where the stream begins: the table's committed offset, or a
// snapshot when it has none.
func (cb *cdcBlock) start(ctx context.Context, replay cdc.Offset) (cdc.Offset, error) {
	if err := cb.sink.Reload(ctx); err != nil {
		return nil, err
	}
	committed, have, err := cb.sink.Offset()
	if err != nil {
		return nil, err
	}
	mode := cb.b.Source.Snapshot
	if mode == "" {
		mode = "initial"
	}
	if replay != nil {
		if err := cb.conn.Resumable(ctx, replay); err != nil {
			return nil, err
		}
		cb.log.Info("replaying", "from", cdc.Format(replay))
		return replay, nil // cb.committed stays nil: nothing is skipped
	}
	if have {
		resumable := cb.conn.Resumable(ctx, committed)
		switch {
		case resumable == nil:
			cb.committed = committed
			cb.log.Info("resuming from the table's committed offset", "offset", cdc.Format(committed))
			return committed, nil
		case mode == "when-needed" && cdc.CodeOf(resumable) == cdc.ErrPositionUnavailable:
			cb.log.Warn("the log no longer holds the committed position; reading the table again", "offset", cdc.Format(committed), "reason", resumable.Error())
		default:
			return nil, resumable
		}
	}

	// No usable position: a snapshot, or a start without one.
	if mode == "never" {
		return cb.startAtOffset()
	}
	state := cb.sink.SnapshotState()
	if !cb.sink.Empty() && state != "in-progress" && !have {
		return nil, cdc.Errorf(cdc.ErrTargetNotEmpty,
			"%s already holds rows and has no committed offset: they are not this stream's to overwrite. "+
				"Empty the table, point the target elsewhere, or declare snapshot \"never\"", cb.t.Table)
	}
	return cb.snapshot(ctx)
}

// startAtOffset is the offset the document's startAt names, or nil for the
// source's own position (its current end, or for kafka the declared
// earliest/latest, which the connector reads from the options itself).
func (cb *cdcBlock) startAtOffset() (cdc.Offset, error) {
	opts := CDCSourceOptions(cb.b.Source)
	drv, err := cdc.Lookup(cb.b.Source.Driver)
	if err != nil {
		return nil, err
	}
	if sp, ok := drv.(cdc.StartParser); ok {
		return sp.StartOffset(opts)
	}
	if lsn := opts.Get(cdc.OptStartLSN); lsn != "" {
		return parseReplayOffset(lsn, cb.b.Source.Driver)
	}
	return nil, nil
}

// snapshot copies the table's rows and returns where the stream starts.
func (cb *cdcBlock) snapshot(ctx context.Context) (cdc.Offset, error) {
	cb.m.setState("snapshot")
	t0 := time.Now()
	driver := cb.b.Source.Driver
	if err := cb.sink.BeginSnapshot(ctx, driver); err != nil {
		return nil, err
	}
	rows, off, err := cb.conn.Snapshot(ctx, cb.table())
	if err != nil {
		return nil, err
	}
	if rows == nil {
		cb.log.Info("the source has no snapshot phase", "start", cdc.Format(off))
		if off != nil {
			if err := cb.sink.CompleteSnapshot(ctx, off); err != nil {
				return nil, err
			}
		}
		return off, nil
	}
	seq := int64(0)
	if s, ok := off.(cdc.Sequenced); ok {
		seq = s.Sequence()
	}
	// Schema is read again: the snapshot's own view of the table.
	if cb.schema, err = cb.conn.Schema(ctx, cb.table()); err != nil {
		return nil, err
	}
	var pending []*frame.Frame
	pendingRows := 0
	total := int64(0)
	flush := func() error {
		if pendingRows == 0 {
			return nil
		}
		all, err := frame.Collect(func(yield func(*frame.Frame, error) bool) {
			for _, f := range pending {
				if !yield(f, nil) {
					return
				}
			}
		})
		pending, pendingRows = nil, 0
		if err != nil {
			return err
		}
		if err := cb.sink.AppendSnapshot(ctx, driver, all); err != nil {
			return err
		}
		total += int64(all.NumRows())
		cb.m.snapshotRows(total)
		return nil
	}
	for f, ferr := range rows {
		if ferr != nil {
			return nil, ferr
		}
		src := withMeta(f, cb.schema.Fields, nil, "I", seq, t0)
		out, err := cb.proj.applyWith(src, projectWorkers())
		if err != nil {
			return nil, fmt.Errorf("PROJECTION_FAILED: %w", err)
		}
		pending = append(pending, out)
		pendingRows += out.NumRows()
		if pendingRows >= cb.o.SnapshotCommitRows {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if err := cb.sink.CompleteSnapshot(ctx, off); err != nil {
		return nil, err
	}
	cb.committed = off
	cb.log.Info("snapshot complete", "rows", total, "offset", cdc.Format(off), "took", time.Since(t0).Round(time.Millisecond).String())
	return off, nil
}

// stream is the resident loop.
func (cb *cdcBlock) stream(ctx context.Context, from cdc.Offset) error {
	cb.m.setState("streaming")
	cb.m.setOffset(cb.committed)
	select {
	case cb.ready <- struct{}{}:
	default:
	}

	queue := make(chan cdc.ChangeBatch, cb.o.QueueDepth)
	var readErr error
	done := make(chan struct{})
	go func() {
		defer close(queue)
		defer close(done)
		for b, err := range cb.conn.Stream(ctx, from) {
			if err != nil {
				readErr = err
				return
			}
			select {
			case queue <- b: // blocks when the sink is behind: the backpressure
			case <-ctx.Done():
				return
			}
		}
	}()
	go cb.sampleLag(ctx, queue)

	// The sink runs on a context of its own so that a stop request does not
	// abort the commit it is in the middle of: the batch is finished, then the
	// loop sees the stop.
	sinkCtx := context.Background()
	var sinkErr error
	// Maintenance that is due by the clock is checked on a tick, so a stream
	// with nothing to apply still gets its table compacted.
	var maintTick <-chan time.Time
	if cb.maint.active() {
		t := time.NewTicker(cb.maint.tick())
		defer t.Stop()
		maintTick = t.C
	}
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-maintTick:
			cb.maybeMaintain(ctx, queue)
		case b, ok := <-queue:
			if !ok {
				break loop
			}
			cb.m.queued(len(queue))
			if cb.committed != nil && cb.committed.Covers(b.End) {
				// Already in the table: a batch the server sent again.
				_ = cb.conn.Ack(sinkCtx, b.End)
				continue
			}
			if err := cb.apply(sinkCtx, b); err != nil {
				sinkErr = err
				break loop
			}
			if cb.maint.active() {
				cb.maint.sinceCompact++
				cb.maint.sinceExpire++
				cb.maybeMaintain(ctx, queue)
			}
		}
	}
	if sinkErr != nil {
		cb.cancelAll()
		<-done
		return sinkErr
	}
	<-done
	if readErr != nil && !errors.Is(readErr, context.Canceled) {
		return readErr
	}
	return nil
}

// apply commits one batch: collapse, project, merge with the offset, ack.
func (cb *cdcBlock) apply(ctx context.Context, b cdc.ChangeBatch) error {
	t0 := time.Now()
	if b.Txs == 0 && len(b.Changes) == 0 {
		// A position-only batch (a driver's idle heartbeat): no transaction, so
		// no data and no snapshot, just the offset in a commit of its own.
		if err := cb.sink.CommitOffset(ctx, b.End); err != nil {
			return err
		}
		cb.committed = b.End
		if err := cb.conn.Ack(ctx, b.End); err != nil {
			return err
		}
		cb.m.setOffset(b.End)
		return nil
	}
	col, err := cdc.Collapse(b.Changes)
	if err != nil {
		return err
	}
	if b.Schema.Version != cb.version {
		if err := cb.rebuild(b.Schema); err != nil {
			return err
		}
	}
	src := changesFrame(b.Schema, col.Finals)
	out, err := cb.proj.applyWith(src, projectWorkers())
	if err != nil {
		return fmt.Errorf("PROJECTION_FAILED: %w", err)
	}
	res, err := cb.sink.Apply(ctx, out, col.Truncated, b.End)
	if err != nil {
		return err
	}
	cb.committed = b.End
	if err := cb.conn.Ack(ctx, b.End); err != nil {
		return err
	}
	cb.m.applied(b, col, res, time.Since(t0))
	cb.m.filesFrom(cb.sink)
	return nil
}

// rebuild resolves the projection against a schema: the first one, and every
// one a mid-stream change produces.
func (cb *cdcBlock) rebuild(s *cdc.Schema) error {
	have := map[string]frame.Field{}
	for _, f := range s.Fields {
		have[f.Name] = f
	}
	for _, c := range cb.b.Columns {
		if _, ok := have[c.Name]; !ok && !strings.HasPrefix(c.Name, "_cdc_") {
			return cdc.Errorf(cdc.ErrColumnDropped,
				"column %q, which the block projects, is no longer in %s; the stream stops rather than write nulls into a column the document says it carries", c.Name, s.Table)
		}
	}
	cols := append([]contract.Column(nil), cb.b.Columns...)
	if cb.onNew() && cb.version > 0 {
		// Columns present now and not at start were added to the source. The
		// ones that were there at start and not declared were left out on
		// purpose and stay out.
		kept := false
		for _, c := range cols {
			kept = kept || c.Keep
		}
		if !kept {
			for i := range cols {
				cols[i].Keep = true
			}
		}
		declared := map[string]bool{}
		for _, c := range cols {
			declared[c.Name] = true
		}
		for _, f := range s.Fields {
			if !cb.baseline[f.Name] && !declared[f.Name] {
				cols = append(cols, contract.Column{Name: f.Name, Type: contractType(f), Keep: true})
			}
		}
	}
	outputs := map[string]bool{}
	for _, c := range keptColumns(cols) {
		outputs[c.Output()] = true
	}
	for _, n := range cb.required {
		if outputs[n] {
			continue
		}
		typ := "string"
		switch n {
		case CDCSeq:
			typ = "bigint"
		case CDCTs:
			typ = "timestamp"
		}
		// A column added to make the target work is added to the kept set,
		// which must not turn "keep everything" into "keep only this".
		kept := false
		for _, c := range cols {
			kept = kept || c.Keep
		}
		if !kept {
			for i := range cols {
				cols[i].Keep = true
			}
		}
		cols = append(cols, contract.Column{Name: n, Type: typ, Keep: true})
	}
	fields := append(append([]frame.Field(nil), s.Fields...), metaFields()...)
	p, err := newProjection(fields, cols)
	if err != nil {
		return cdc.Errorf("PROJECTION_FAILED", "%v", err)
	}
	cb.proj, cb.cols, cb.version, cb.schema = p, cols, s.Version, s
	return nil
}

func metaFields() []frame.Field {
	return []frame.Field{
		{Name: CDCOp, Kind: frame.KindString},
		{Name: CDCSeq, Kind: frame.KindInt},
		{Name: CDCTs, Kind: frame.KindTimestamp},
	}
}

func contractType(f frame.Field) string {
	if f.Kind == frame.KindDecimal {
		return fmt.Sprintf("decimal(%d,%d)", f.Precision(), f.Scale())
	}
	return f.Kind.String()
}

// withMeta appends the change columns to a frame of rows, every row the same.
func withMeta(f *frame.Frame, fields []frame.Field, _ []int, op string, seq int64, ts time.Time) *frame.Frame {
	all := append(append([]frame.Field(nil), fields...), metaFields()...)
	out := frame.NewSized(all, f.NumRows())
	row := make([]frame.Value, len(all))
	n := len(fields)
	for r := 0; r < f.NumRows(); r++ {
		for c := 0; c < n; c++ {
			row[c] = f.Col(c).At(r)
		}
		row[n], row[n+1], row[n+2] = frame.Str(op), frame.Int(seq), frame.Time(ts)
		_ = out.Append(row)
	}
	return out
}

// changesFrame lays a batch's final rows out in the batch's schema with the
// change columns appended. A row written under an older shape of the table is
// read by column name, so a batch that straddles an ALTER is still one frame.
func changesFrame(s *cdc.Schema, finals []cdc.Final) *frame.Frame {
	all := append(append([]frame.Field(nil), s.Fields...), metaFields()...)
	out := frame.NewSized(all, len(finals))
	n := len(s.Fields)
	row := make([]frame.Value, len(all))
	for _, f := range finals {
		src := f.Row
		if f.Schema != nil && f.Schema != s && f.Schema.Version != s.Version {
			src = make([]frame.Value, n)
			for i, fl := range s.Fields {
				if j := f.Schema.FieldIndex(fl.Name); j >= 0 {
					src[i] = f.Row[j]
				} else {
					src[i] = frame.NullOf(fl.Kind)
				}
			}
		}
		copy(row, src)
		op := "I"
		switch f.Op {
		case cdc.Update:
			op = "U"
		case cdc.Delete:
			op = "D"
		}
		seq := int64(0)
		if q, ok := f.Source.Position.(cdc.Sequenced); ok {
			seq = q.Sequence()
		}
		row[n], row[n+1], row[n+2] = frame.Str(op), frame.Int(seq), frame.Time(f.Source.CommitTime.UTC())
		_ = out.Append(row)
	}
	return out
}

// --- status -----------------------------------------------------------------

// BlockStatus is what a target table says about its stream.
type BlockStatus struct {
	Block  string `json:"block"`
	Driver string `json:"driver"`
	Table  string `json:"table"`
	// Offset is the committed offset, "<driver>:<position>".
	Offset string `json:"offset,omitempty"`
	// LagUnit is what a distance between two such offsets counts (see
	// BlockReport.Lag); `cdc status` reads only the table, so it names the
	// unit and leaves the lag to /metrics.
	LagUnit  string `json:"lagUnit,omitempty"`
	Snapshot string `json:"snapshot,omitempty"`
	// LastCommit is when the table last committed anything.
	LastCommit string `json:"lastCommit,omitempty"`
	Rows       string `json:"rows,omitempty"`
	Note       string `json:"note,omitempty"`
}

// CDCStatus reads each cdc block's committed offset from its target table.
func CDCStatus(ctx context.Context, doc *contract.Document, o Options) ([]BlockStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var out []BlockStatus
	for _, b := range doc.Pipeline.Blocks {
		if !b.IsCDC() {
			continue
		}
		for _, t := range doc.Pipeline.Targets {
			if t.Block != b.Name {
				continue
			}
			cat, _, err := o.Catalogs.OpenForWrite(ctx, t.Catalog)
			if err != nil {
				return nil, err
			}
			st, err := targets.ReadCDCStatus(ctx, cat, t, b.Name)
			if err != nil {
				return nil, err
			}
			bs := BlockStatus{Block: b.Name, Driver: b.Source.Driver, Table: t.Table, Offset: st.Offset, Snapshot: st.Snapshot,
				LastCommit: st.LastCommit, Rows: st.Rows, Note: st.Note}
			if o, perr := cdc.ParseOffset(st.Offset); perr == nil {
				bs.LagUnit = cdc.UnitOf(o)
			}
			out = append(out, bs)
		}
	}
	return out, nil
}

// --- metrics ----------------------------------------------------------------

// CDCMetrics is the resident service's counters, served as JSON.
type CDCMetrics struct {
	pipeline string
	started  time.Time
	mu       sync.Mutex
	blocks   map[string]*blockMetrics
}

type blockMetrics struct {
	mu    sync.Mutex
	block string
	table string
	state string
	err   string

	offset    string
	head      string
	lag       int64
	lagUnit   string
	driver    string
	eventLag  time.Duration
	caughtUp  bool
	batches   int64
	rows      int64
	changes   int64
	txs       int64
	reconnect int64
	snapRows  int64
	queueLen  int
	lastApply time.Time
	lastEvent time.Time
	recent    []sample
	lat       []float64

	// dataFiles and deleteFiles are the table's file counts as of its last
	// commit; deleteFiles is the number a reader pays to apply.
	dataFiles, deleteFiles int
	maint                  maintMetrics
	maintOn                bool
}

type sample struct {
	at      time.Time
	rows    int
	batches int
}

func (m *CDCMetrics) add(block, table, driver string) *blockMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	bm := &blockMetrics{block: block, table: table, driver: driver, state: "starting"}
	m.blocks[block] = bm
	return bm
}

func (b *blockMetrics) setState(s string) {
	b.mu.Lock()
	b.state = s
	b.mu.Unlock()
}
func (b *blockMetrics) fail(err error) {
	b.mu.Lock()
	b.state, b.err = "failed", err.Error()
	b.mu.Unlock()
}
func (b *blockMetrics) reconnected() {
	b.mu.Lock()
	b.reconnect++
	b.mu.Unlock()
}
func (b *blockMetrics) snapshotRows(n int64) {
	b.mu.Lock()
	b.snapRows = n
	b.mu.Unlock()
}
func (b *blockMetrics) queued(n int) {
	b.mu.Lock()
	b.queueLen = n
	b.mu.Unlock()
}
func (b *blockMetrics) setOffset(o cdc.Offset) {
	b.mu.Lock()
	b.offset = cdc.Format(o)
	b.mu.Unlock()
}

func (b *blockMetrics) applied(batch cdc.ChangeBatch, col *cdc.Collapsed, res *targets.MergeResult, took time.Duration) {
	now := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.offset = cdc.Format(batch.End)
	b.batches++
	b.rows += int64(len(col.Finals))
	b.changes += int64(col.In)
	b.txs += int64(batch.Txs)
	b.lastApply = now
	b.lastEvent = batch.LastCommit
	b.recent = append(b.recent, sample{now, col.In, 1})
	cut := now.Add(-10 * time.Second)
	for len(b.recent) > 1 && b.recent[0].at.Before(cut) {
		b.recent = b.recent[1:]
	}
	// End to end: the commit in the source to the commit in the table. The
	// batch's first transaction waited longest, so it is the one measured.
	b.lat = append(b.lat, now.Sub(batch.FirstCommit).Seconds())
	if len(b.lat) > 100_000 {
		b.lat = b.lat[len(b.lat)-50_000:]
	}
}

// Latencies are the end-to-end latencies recorded, in seconds.
func (m *CDCMetrics) Latencies(block string) []float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.blocks[block]
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]float64(nil), b.lat...)
}

// BlockReport is one block's section of /metrics.
type BlockReport struct {
	Block  string `json:"block"`
	Driver string `json:"driver"`
	Table  string `json:"table"`
	State  string `json:"state"`
	Error  string `json:"error,omitempty"`
	Offset string `json:"offset,omitempty"`
	Head   string `json:"head,omitempty"`
	// Lag is the log between the table's committed offset and the source's
	// head, counted in LagUnit: bytes (postgres, mysql without GTIDs),
	// transactions (mysql with GTIDs), records (kafka), seconds (mongodb) or
	// lsn (sqlserver: an order, not a size). 0 means caught up.
	Lag           int64   `json:"lag"`
	LagUnit       string  `json:"lagUnit"`
	EventLagMs    int64   `json:"eventLagMs"`
	CaughtUp      bool    `json:"caughtUp"`
	Batches       int64   `json:"batches"`
	Rows          int64   `json:"rows"`
	Changes       int64   `json:"changes"`
	Transactions  int64   `json:"transactions"`
	BatchesPerSec float64 `json:"batchesPerSec"`
	RowsPerSec    float64 `json:"rowsPerSec"`
	// Commit-in-the-source to commit-in-the-table latency of a batch\'s oldest transaction.
	LatencyP50Ms int64  `json:"latencyP50Ms"`
	LatencyP99Ms int64  `json:"latencyP99Ms"`
	LastCommit   string `json:"lastCommit,omitempty"`
	Reconnects   int64  `json:"reconnects"`
	QueueDepth   int    `json:"queueDepth"`
	SnapshotRows int64  `json:"snapshotRows,omitempty"`
	// DataFiles and DeleteFiles are the table's file counts as of its last
	// commit. DeleteFiles are the files every reader has to apply, and what
	// maintenance exists to keep low.
	DataFiles   int                `json:"dataFiles"`
	DeleteFiles int                `json:"deleteFiles"`
	Maintenance *MaintenanceReport `json:"maintenance,omitempty"`
}

// Report is the /metrics body.
type Report struct {
	Pipeline string        `json:"pipeline"`
	Uptime   string        `json:"uptime"`
	Blocks   []BlockReport `json:"blocks"`
}

// Report snapshots every block.
func (m *CDCMetrics) Report() Report {
	m.mu.Lock()
	names := make([]string, 0, len(m.blocks))
	for n := range m.blocks {
		names = append(names, n)
	}
	m.mu.Unlock()
	sort.Strings(names)
	r := Report{Pipeline: m.pipeline, Uptime: time.Since(m.started).Round(time.Second).String()}
	for _, n := range names {
		m.mu.Lock()
		b := m.blocks[n]
		m.mu.Unlock()
		b.mu.Lock()
		br := BlockReport{
			Block: b.block, Driver: b.driver, Table: b.table, State: b.state, Error: b.err, Offset: b.offset, Head: b.head,
			Lag: b.lag, LagUnit: b.lagUnit, CaughtUp: b.caughtUp, Batches: b.batches, Rows: b.rows, Changes: b.changes,
			Transactions: b.txs, Reconnects: b.reconnect, QueueDepth: b.queueLen, SnapshotRows: b.snapRows,
			DataFiles: b.dataFiles, DeleteFiles: b.deleteFiles,
		}
		if b.maintOn {
			br.Maintenance = b.maint.report(b.maint.running)
		}
		if b.caughtUp {
			br.EventLagMs = 0
		} else if !b.lastEvent.IsZero() {
			br.EventLagMs = time.Since(b.lastEvent).Milliseconds()
		}
		if !b.lastApply.IsZero() {
			br.LastCommit = b.lastApply.UTC().Format(time.RFC3339Nano)
		}
		if len(b.recent) > 0 {
			span := time.Since(b.recent[0].at).Seconds()
			if span < 1 {
				span = 1
			}
			var rows, batches int
			for _, s := range b.recent {
				rows += s.rows
				batches += s.batches
			}
			br.RowsPerSec, br.BatchesPerSec = float64(rows)/span, float64(batches)/span
		}
		if n := len(b.lat); n > 0 {
			l := append([]float64(nil), b.lat...)
			sort.Float64s(l)
			br.LatencyP50Ms = int64(l[n/2] * 1000)
			br.LatencyP99Ms = int64(l[min(n-1, n*99/100)] * 1000)
		}
		b.mu.Unlock()
		r.Blocks = append(r.Blocks, br)
	}
	return r
}

func (m *CDCMetrics) routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONBody(w, http.StatusOK, m.Report())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		rep := m.Report()
		status := http.StatusOK
		for _, b := range rep.Blocks {
			if b.State == "failed" || b.State == "stopped" {
				status = http.StatusServiceUnavailable
			}
		}
		writeJSONBody(w, status, rep)
	})
}

// sampleLag keeps a block's lag current: the log between what the table has
// committed and what the source has, and whether the stream is idle.
func (cb *cdcBlock) sampleLag(ctx context.Context, queue chan cdc.ChangeBatch) {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		// The queue's depth is sampled here as well as when a batch is taken
		// from it: while a maintenance pass runs nothing is taken, and the
		// depth is exactly what shows the pass holding the stream back.
		cb.m.queued(len(queue))
		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		head, err := cb.conn.Head(sctx)
		cancel()
		if err != nil || head == nil {
			continue
		}
		cb.m.mu.Lock()
		cur, _ := cdc.ParseOffset(cb.m.offset)
		idle := len(queue) == 0
		cb.m.mu.Unlock()
		pos := cur
		// Everything the source sent up to its keepalive has been received:
		// unrelated writes after our last commit are not lag.
		if cg, ok := cb.conn.(cdc.Caughter); ok && idle {
			if c := cg.CaughtUp(); c != nil && (pos == nil || c.Covers(pos)) {
				pos = c
			}
		}
		var lag int64
		if pos != nil {
			lag = cb.conn.Distance(pos, head)
		}
		cb.m.mu.Lock()
		cb.m.head = cdc.Format(head)
		cb.m.lag, cb.m.lagUnit = lag, cdc.UnitOf(head)
		cb.m.caughtUp = idle && lag == 0
		cb.m.mu.Unlock()
	}
}

func (m *CDCMetrics) exitWhenCaughtUp(ctx context.Context, cancel func()) {
	quiet := 0
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		rep := m.Report()
		all := len(rep.Blocks) > 0
		for _, b := range rep.Blocks {
			all = all && b.State == "streaming" && b.CaughtUp
		}
		if all {
			if quiet++; quiet >= 2 {
				cancel()
				return
			}
		} else {
			quiet = 0
		}
	}
}
