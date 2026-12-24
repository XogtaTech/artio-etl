package cdcserve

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
// accumulating here. With a budget (--memory) a batch is bounded in bytes too,
// and a transaction larger than a batch is spilled to disk and applied from
// there, a part of its keys at a time, in one commit (cdc.Share, cdc.Spool).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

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
	runner.Options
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
	// The names the merge reads, against what each block projects: a key or
	// an operation column the block reads but does not keep is refused
	// here, as a batch node's filter naming one is by its plan.
	return plan.CheckCDCNames(doc)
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
	if err := plan.Check(doc); err != nil {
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
	mem := cdc.Share(o.Budget, len(doc.Pipeline.Blocks), o.QueueDepth)
	o.Batch.MaxBytes = mem.Batch
	transforms.SetRunStart(time.Now().UTC())

	m := &CDCMetrics{pipeline: doc.Pipeline.Name, started: time.Now(), blocks: map[string]*blockMetrics{}}
	// A catalog reached without verifying its server is the customer's
	// choice: recorded in the report and warned. A malformed setting is
	// refused.
	unverified, err := o.Catalogs.Unverified(doc.CatalogNames())
	if err != nil {
		return err
	}
	m.catalogs = unverified
	for _, u := range unverified {
		o.Log.Warn("catalog TLS is not verified", "catalog", u.Catalog, "note", u.Note)
	}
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
		cb := &cdcBlock{b: b, t: t, o: o, mem: mem, m: bm, log: o.Log.With("block", b.Name), ready: ready, cancelAll: cancel}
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
	mem       cdc.Memory // the block's part of o.Budget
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
	proj     *execute.Projection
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
		for _, c := range execute.KeptColumns(cb.b.Columns) {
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
	cfg.Memory = cb.mem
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
	if tr, ok := cb.conn.(cdc.TransportReporter); ok {
		t := tr.Transport()
		cb.m.setTransport(t)
		if t.TLS == cdc.TLSUnverified {
			// The source is the customer's, so its TLS choice stands; it is
			// made visible here and in the block's report.
			cb.log.Warn("source TLS is not verified", "tls", t.TLS, "note", t.Note)
		}
	}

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
	if cb.sink, err = targets.OpenCDCSink(ctx, cat, cb.t, cb.b.Name, cb.proj.Fields); err != nil {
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
	if replay, err = cb.rebase(ctx, replay); err != nil {
		return nil, err
	}
	if replay != nil {
		if err := cb.conn.Resumable(ctx, replay); err != nil {
			return nil, err
		}
		cb.log.Info("replaying", "from", cdc.Format(replay))
		return replay, nil // cb.committed stays nil: nothing is skipped
	}
	if cb.o.From != "" {
		// A replay from a time: the source finds the position itself (its
		// Config has StartAfter), and as above nothing is skipped. Resuming
		// from the committed offset instead would replay nothing.
		cb.log.Info("replaying", "from", cb.o.From)
		return nil, nil
	}
	if have {
		was := committed
		if committed, err = cb.rebase(ctx, was); err != nil {
			return nil, err
		}
		if committed.Compare(was) != 0 {
			// Committed before anything is read, so that no batch is ever
			// compared with the old form.
			cb.log.Warn("the committed offset was written by an earlier version without its time zone; it is restated",
				"was", cdc.Format(was), "now", cdc.Format(committed))
			if err := cb.sink.CommitOffset(ctx, committed); err != nil {
				return nil, err
			}
		}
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

// rebase restates an offset an earlier version of the driver wrote in a form
// that has since changed meaning (cdc.Rebaser).
func (cb *cdcBlock) rebase(ctx context.Context, o cdc.Offset) (cdc.Offset, error) {
	if r, ok := cb.conn.(cdc.Rebaser); ok && o != nil {
		return r.Rebase(ctx, o)
	}
	return o, nil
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
	pendingRows, pendingBytes := 0, int64(0)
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
		pending, pendingRows, pendingBytes = nil, 0, 0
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
		out, err := cb.proj.ApplyWith(src, execute.ProjectWorkers())
		if err != nil {
			return nil, fmt.Errorf("PROJECTION_FAILED: %w", err)
		}
		pending = append(pending, out)
		pendingRows += out.NumRows()
		if cb.mem.Batch > 0 {
			pendingBytes += out.Bytes()
		}
		if pendingRows >= cb.o.SnapshotCommitRows || (cb.mem.Batch > 0 && pendingBytes >= cb.mem.Batch) {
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
	if b.Schema.Version != cb.version {
		if err := cb.rebuild(b.Schema); err != nil {
			return err
		}
	}
	if b.Spool != nil {
		return cb.applySpooled(ctx, b, t0)
	}
	col, err := cdc.Collapse(b.Changes)
	if err != nil {
		return err
	}
	src := changesFrame(b.Schema, col.Finals)
	out, err := cb.proj.ApplyWith(src, execute.ProjectWorkers())
	if err != nil {
		return fmt.Errorf("PROJECTION_FAILED: %w", err)
	}
	if _, err := cb.sink.Apply(ctx, out, col.Truncated, b.End); err != nil {
		return err
	}
	cb.committed = b.End
	if err := cb.conn.Ack(ctx, b.End); err != nil {
		return err
	}
	cb.m.applied(b, len(col.Finals), col.In)
	cb.m.filesFrom(cb.sink)
	return nil
}

// applySpooled is apply for one transaction that is on disk. Its changes are
// split by key, and each part is collapsed, projected and written on its own;
// nothing of them is in the table until the one commit that carries the offset.
func (cb *cdcBlock) applySpooled(ctx context.Context, b cdc.ChangeBatch, t0 time.Time) error {
	defer b.Spool.Close()
	parts, truncated, err := b.Spool.Split()
	if err != nil {
		return err
	}
	defer parts.Close()
	cb.log.Info("a transaction larger than its memory share is applied from disk", "changes", b.Rows(), "parts", parts.Parts())
	rows := 0
	res, err := cb.sink.ApplyStream(ctx, cb.proj.Fields, func(yield func(*frame.Frame, error) bool) {
		rows = 0
		for p := range parts.Parts() {
			col, err := parts.Collapse(p)
			if err != nil {
				yield(nil, err)
				return
			}
			if len(col.Finals) == 0 {
				continue
			}
			rows += len(col.Finals)
			out, err := cb.proj.ApplyWith(changesFrame(b.Schema, col.Finals), execute.ProjectWorkers())
			if err != nil {
				yield(nil, fmt.Errorf("PROJECTION_FAILED: %w", err))
				return
			}
			if !yield(out, nil) {
				return
			}
		}
	}, truncated, b.End, cb.mem.Budget)
	if err != nil {
		return err
	}
	if res.OverBudget {
		cb.log.Warn("the history merge held more than the memory budget: the rows it closed are not spilled", "held", res.Held)
	}
	cb.committed = b.End
	if err := cb.conn.Ack(ctx, b.End); err != nil {
		return err
	}
	cb.m.applied(b, rows, b.Rows())
	cb.m.filesFrom(cb.sink)
	cb.log.Info("applied", "changes", b.Rows(), "rows", rows, "took", time.Since(t0).Round(time.Millisecond).String())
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
	for _, c := range execute.KeptColumns(cols) {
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
	p, err := execute.NewProjection(fields, cols)
	if err != nil {
		return cdc.Errorf("PROJECTION_FAILED", "%v", err)
	}
	cb.proj, cb.cols, cb.version, cb.schema = p, cols, s.Version, s
	return nil
}
