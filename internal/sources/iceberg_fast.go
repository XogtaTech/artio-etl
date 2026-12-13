package sources

// The Iceberg scan, read the way the engine wants it read.
//
// iceberg-go plans the files (manifests, partitions and file statistics are
// pruned there) and can read them, but its reader is shaped for a general
// Arrow consumer: one goroutine per data file, the row filter run through a
// compute kernel that gathers every projected column, and a schema-conversion
// pass over every batch. A table that is one big file, which is what a single
// writer makes, is then read, filtered and converted on one core.
//
// This reader takes the planned tasks and does the rest itself, for the files
// whose Parquet schema matches the table's (same field ids, same Arrow types,
// no delete files):
//
//   - the unit of work is a row group, and row groups of all files are decoded
//     concurrently, a bounded number at a time, delivered in file order;
//   - only the projected columns are decoded;
//   - row groups whose column statistics prove no row can satisfy a declared
//     filter are skipped before any byte of them is read;
//   - the filters are evaluated by the engine's own predicates, on the worker
//     that decoded the batch, so what survives is exactly what the engine
//     means (the same predicates that already ran on whatever Iceberg could
//     not state), and only survivors reach the consumer;
//   - an Arrow batch becomes frame columns on the same worker.
//
// A file that does not qualify (schema evolution, delete files, a Parquet file
// without field ids, a non-Parquet format) is read by iceberg-go for that task
// alone, in its place in the order, and filtered by the same predicates.

import (
	"context"
	"fmt"
	"io"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	iceio "github.com/xogtatech/artio-ingest/third_party/iceberg-go/io"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// rowGroupsSkipped counts the row groups pruned by their statistics, for the
// tests that prove pruning happens.
var rowGroupsSkipped atomic.Int64

// pagePrune switches page-level pruning (pqpages.go); the row-group pruning
// and the whole-group read remain when it is off. ARTIO_PQ_PAGE_PRUNE=0 for
// A/B measurement against the same files.
var pagePrune = os.Getenv("ARTIO_PQ_PAGE_PRUNE") != "0"

// scanStats, with ARTIO_PQ_STATS=1, prints what the scan skipped and the bytes
// it asked of the files when it finishes.
var scanStats = os.Getenv("ARTIO_PQ_STATS") == "1"

// bytesRead counts the bytes read from data files while scanStats is on.
var bytesRead atomic.Int64

// countingFile counts the bytes read from a data file.
type countingFile struct{ iceio.File }

func (c countingFile) Read(p []byte) (int, error) {
	n, err := c.File.Read(p)
	bytesRead.Add(int64(n))
	return n, err
}

func (c countingFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.File.ReadAt(p, off)
	bytesRead.Add(int64(n))
	return n, err
}

// fastBatchRows is the rows per decoded batch. Larger batches measured
// faster (fewer hand-offs, less per-batch overhead) and cost memory in
// proportion; 131072 is iceberg-go's own default. A variable only so a test
// can make batches smaller than a row group.
var fastBatchRows = envInt("ARTIO_FAST_BATCH_ROWS", 1<<17)

// fastKeepBatchRows is the batch for a read told which rows to keep
// (ReadOptions.Keep): such a read decodes little per batch, so a smaller
// batch bounds the rows in flight at half for little cost. Measured on
// everything at 50M (fourteenth round): 131,072 rows 20.2 GB at 1,622 ms,
// 65,536 11.0 GB at 1,825 ms, 32,768 10.1 GB at 2,476 ms.
var fastKeepBatchRows = envInt("ARTIO_FAST_KEEP_BATCH_ROWS", 1<<16)

const (
	// fastAhead is how many decoded batches of one row group may be waiting
	// for conversion and delivery; fastChan how many converted ones a unit
	// buffers for the consumer. Together they are the scan's read-ahead.
	// fastInitialUnits is how many row groups decode at first, and
	// fastStarveEvery how many times the consumer must find its batch not
	// ready before one more is admitted; see stream.
	//
	// Two units at first and one more every second starvation: a consumer
	// that keeps up still admits nothing beyond the second, and a scan-bound
	// shape reaches its row groups sooner. Measured on filter_heavy (5M rows,
	// one file of five 1M-row groups, 12 cores): from one unit growing every
	// fourth starvation the fifth row group started at 54 ms of a 94 ms run;
	// from two growing every second the run is about 90 ms. Growing every
	// starvation was no faster and held about 150 MB more; the write-bound
	// shapes (quality_gate, aggregate_wide, window_wide) are unchanged
	// within noise either way.
	fastInitialUnitsDefault = 2
	fastStarveEveryDefault  = 2
)

var (
	// fastInflightPer is the in-flight batches a scan allows per thread, over
	// every unit together; see fastScan.inflight. One per thread, with the
	// head of the delivery order and the two units behind it exempt. Two
	// was the default while the second read of a window block decoded
	// every row; with that read cut to the kept rows, one measured level on
	// time across eight shapes at 50M on 48 threads and held explode_agg at
	// 5.2 GB against 8.4, scalar_wide at 49 against 55 (fourteenth round).
	fastInflightPer = envInt("ARTIO_FAST_INFLIGHT", 1)
	fastAhead       = envInt("ARTIO_FAST_AHEAD", 4)
	// fastDecodeAhead is how many batches a direct column decoder may run
	// ahead of its unit's main loop. The main loop takes an in-flight place
	// per batch; the decoders do not, so this is what bounds them, and at
	// one each a unit holds at most two batches of its direct columns that
	// the gate has not counted (fourteenth round; it was fastAhead, four).
	fastDecodeAhead = envInt("ARTIO_FAST_DECODE_AHEAD", 1)
	// fastUnitsAlive is the units a scan keeps alive at once, as a fraction
	// of the threads: the order channel's capacity, so this many wait their
	// turn with their readers open and their first batches decoded. Half the
	// threads; the thirteenth round found a quarter enough to fill them.
	fastUnitsAlive   = envInt("ARTIO_FAST_UNITS", 0)
	fastChan         = envInt("ARTIO_FAST_CHAN", 3)
	fastInitialUnits = envInt("ARTIO_FAST_INIT", initialUnitsFor(runtime.GOMAXPROCS(0)))
	fastStarveEvery  = envInt("ARTIO_FAST_STARVE", fastStarveEveryDefault)
)

// initialUnitsFor is the row groups admitted before any starvation: two on a
// machine of up to 23 threads, a quarter of the threads above that. Growing by
// one per two starvations from two reaches 48 units only after ~90 waits, and
// at 50M rows on 48 threads filter_heavy went from 65 ms (two) to 48 ms (12 or
// more); join_window_agg did not move.
func initialUnitsFor(procs int) int {
	if procs < 24 {
		return fastInitialUnitsDefault
	}
	return procs / 4
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// directStrings switches the direct string decode (pqstrings.go); the Arrow
// path remains for comparison.
var lateScan = os.Getenv("ARTIO_PQ_LATE") != "0"

var directStrings = os.Getenv("ARTIO_PQ_DIRECT_STRINGS") != "0"

// fastScan is the state shared by every unit of one read.
type fastScan struct {
	scan    *icetable.Scan
	tasks   []icetable.FileScanTask
	proj    *iceberg.Schema
	want    *arrow.Schema // the projected schema, as Arrow types
	fields  []frame.Field
	exprs   []*predicate.Expr // every declared conjunct, evaluated by the engine
	index   map[string]int
	prune   []predicate.FilterNode // conjuncts whose int comparisons can rule out a row group
	ids     map[string]int         // lower-cased declared name or alias -> table field id
	intIDs  map[int]bool           // field ids of int and long columns
	fs      iceio.IO
	workers int
	sem     chan struct{} // bounds the batches being converted at once, across all units
	// Raw row positions (ReadOptions.Positions and Keep): fileOffset is each
	// task file's first raw position, from the files' record counts in the
	// scan's fixed order; a row group's first position is the file's plus
	// the rows of the groups before it, pruned or not.
	positions  bool
	keepRows   []int64
	fileOffset map[string]int64
	// inflight bounds the batches decoded and not yet handed to the consumer,
	// across all units; set by stream for the scan it runs.
	inflight *inflightGate
}

// An inflightGate bounds the batches decoded and not yet taken by the
// consumer, over every unit of a scan together. A unit takes a place before it
// decodes a batch and the place is given back when the consumer has the batch
// (or the batch is dropped). Without it the bound was per unit, and at 48
// threads a scan held 49 units' worth of read-ahead: at 50M rows most of the
// table decoded at once (docs/RIVALS.md, fourteenth round).
//
// The unit whose batches the consumer is taking (the head of the delivery
// order) is never held back, nor are the next two: units further ahead could
// otherwise hold every place while the consumer waits on the one unit that
// cannot get one, which is a deadlock, seen first with seven-row batches in
// the decode tests. Those units' own read-ahead is bounded by their channels
// and slots as before.
type inflightGate struct {
	mu    sync.Mutex
	cond  *sync.Cond
	count int
	cap   int
	head  int
}

func newInflightGate(cap int) *inflightGate {
	g := &inflightGate{cap: cap}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// inflightLookahead is how many units past the head are exempt from the
// gate as the head is: when the head's last batch is taken the consumer moves
// to the next unit, and a unit that had been held back by the gate has
// nothing ready for it. Two units of read-ahead at the front costs at most
// two units' own buffers and measured the difference between a scan that
// stalls at every unit boundary and one that does not (fourteenth round).
const inflightLookahead = 2

// acquire takes a place for unit seq, waiting while the gate is full unless
// seq is the head or within the lookahead past it. False once ctx is done
// (the caller's AfterFunc wakes it).
func (g *inflightGate) acquire(ctx context.Context, seq int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.count >= g.cap && seq > g.head+inflightLookahead && ctx.Err() == nil {
		g.cond.Wait()
	}
	if ctx.Err() != nil {
		return false
	}
	g.count++
	return true
}

func (g *inflightGate) release() {
	g.mu.Lock()
	g.count--
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *inflightGate) setHead(seq int) {
	g.mu.Lock()
	g.head = seq
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *inflightGate) wake() {
	g.mu.Lock()
	g.cond.Broadcast()
	g.mu.Unlock()
}

// openFile is one data file shared by the units that read its row groups.
type openFile struct {
	fr   *pqarrow.FileReader
	rdr  *file.Reader
	f    io.ReaderAt
	refs int
	mu   sync.Mutex
	// buf is the file's second reader, opened when a unit skips pages (see
	// pqpages.go). It shares the file and the footer, owns nothing to close.
	buf *file.Reader
}

// buffered returns the reader whose column streams are section readers over
// the file, so that a seek to a page is a read at its offset.
func (o *openFile) buffered() (*file.Reader, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.buf == nil {
		r, err := file.NewParquetReader(o.f.(parquet.ReaderAtSeeker), file.WithReadProps(bufferedReadProps()), file.WithMetadata(o.rdr.MetaData()))
		if err != nil {
			return nil, err
		}
		o.buf = r
	}
	return o.buf, nil
}

func (o *openFile) release() {
	o.mu.Lock()
	o.refs--
	closing := o.refs == 0
	o.mu.Unlock()
	if closing {
		o.rdr.Close()
	}
}

type unitMsg struct {
	f   *frame.Frame
	err error
}

// unitChan is one unit's place in the delivery order.
type unitChan struct {
	seq int
	ch  chan unitMsg
}

// fastStream returns the batches of the planned tasks.
func (s *fastScan) stream(ctx context.Context) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		if scanStats {
			rg0, pg0, b0 := rowGroupsSkipped.Load(), pagesSkipped.Load(), bytesRead.Load()
			defer func() {
				fmt.Fprintf(os.Stderr, "artio pq stats: rowGroupsSkipped=%d pagesSkipped=%d bytesRead=%d\n",
					rowGroupsSkipped.Load()-rg0, pagesSkipped.Load()-pg0, bytesRead.Load()-b0)
			}()
		}
		alive := fastUnitsAlive
		if alive <= 0 {
			alive = max(2, s.workers/2)
		}
		order := make(chan unitChan, alive)
		var wg sync.WaitGroup
		inflight := newInflightGate(fastInflightPer*s.workers + 2)
		s.inflight = inflight
		stopInflight := context.AfterFunc(ctx, inflight.wake)
		defer stopInflight()

		// Admission: how many units may decode at once starts small and grows
		// each time the consumer finds the batch it wants not yet ready. A
		// consumer that keeps up (a writer, say, which is the slow stage of a
		// copy) is never kept waiting, so the scan stays out of its way; a
		// consumer that is starved by the scan gets more units until it is not.
		var (
			gate    sync.Mutex
			wake    = sync.NewCond(&gate)
			limit   = min(fastInitialUnits, s.workers)
			running int
		)
		stopWake := context.AfterFunc(ctx, func() { gate.Lock(); wake.Broadcast(); gate.Unlock() })
		defer stopWake()
		admit := func() bool {
			gate.Lock()
			defer gate.Unlock()
			for running >= limit && ctx.Err() == nil {
				wake.Wait()
			}
			if ctx.Err() != nil {
				return false
			}
			running++
			return true
		}
		finished := func() { gate.Lock(); running--; wake.Broadcast(); gate.Unlock() }
		starvations := 0
		starved := func() {
			gate.Lock()
			starvations++
			if limit < s.workers && starvations%fastStarveEvery == 0 {
				limit++
				wake.Broadcast()
			}
			gate.Unlock()
		}

		// spawn registers a unit in delivery order, then runs it. The order
		// channel is the bound: at most workers+1 units are alive, and a unit
		// that is ahead of the one being delivered stalls on its own small
		// buffer instead of holding its rows.
		seqs := 0
		spawn := func(run func(seq int, emit func(*frame.Frame) bool) error, done func()) bool {
			ch := make(chan unitMsg, fastChan)
			seqs++
			seq := seqs
			select {
			case order <- unitChan{seq, ch}:
			case <-ctx.Done():
				if done != nil {
					done()
				}
				return false
			}
			if !admit() {
				close(ch)
				if done != nil {
					done()
				}
				return false
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer close(ch)
				defer finished()
				if done != nil {
					defer done()
				}
				err := run(seq, func(f *frame.Frame) bool {
					select {
					case ch <- unitMsg{f: f}:
						return true
					case <-ctx.Done():
						return false
					}
				})
				if err != nil {
					select {
					case ch <- unitMsg{err: err}:
					case <-ctx.Done():
					}
				}
			}()
			return true
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(order)
			for _, t := range s.tasks {
				if ctx.Err() != nil {
					return
				}
				units, ok, err := s.plan(ctx, t)
				if err != nil {
					spawn(func(int, func(*frame.Frame) bool) error { return err }, nil)
					return
				}
				if !ok {
					if !spawn(func(seq int, emit func(*frame.Frame) bool) error { return s.fallback(ctx, seq, t, emit) }, nil) {
						return
					}
					continue
				}
				for i, u := range units.runs {
					if !spawn(u, units.file.release) {
						for j := i + 1; j < len(units.runs); j++ {
							units.file.release()
						}
						units.file.release()
						return
					}
				}
				units.file.release() // the planner's own reference
			}
		}()

		stopped := false
		for u := range order {
			ch := u.ch
			inflight.setHead(u.seq)
			for {
				var m unitMsg
				var ok bool
				select {
				case m, ok = <-ch:
				default:
					starved()
					m, ok = <-ch
				}
				if !ok {
					break
				}
				if stopped {
					if m.f != nil {
						s.inflight.release()
					}
					continue
				}
				if m.err != nil {
					stopped = true
					cancel()
					yield(nil, m.err)
					continue
				}
				ok = yield(m.f, nil)
				s.inflight.release()
				if !ok {
					stopped = true
					cancel()
				}
			}
		}
		cancel()
		wg.Wait()
	}
}

type taskUnits struct {
	file *openFile
	runs []func(seq int, emit func(*frame.Frame) bool) error
}

// plan opens a task's file and cuts it into row-group units, or says the file
// must be read by iceberg-go.
func (s *fastScan) plan(ctx context.Context, t icetable.FileScanTask) (*taskUnits, bool, error) {
	if t.File.FileFormat() != iceberg.ParquetFile || len(t.DeleteFiles) > 0 || len(t.EqualityDeleteFiles) > 0 ||
		len(t.DeletionVectorFiles) > 0 || t.Start != 0 {
		return nil, false, nil
	}
	f, err := s.fs.Open(ctx, t.File.FilePath())
	if err != nil {
		return nil, false, nil
	}
	if scanStats {
		f = countingFile{f}
	}
	rdr, err := file.NewParquetReader(f)
	if err != nil {
		f.Close()
		return nil, false, nil
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{Parallel: true, BatchSize: int64(s.batchRows())}, memory.DefaultAllocator)
	if err != nil {
		rdr.Close()
		return nil, false, nil
	}
	cols, ok := s.leafColumns(fr, rdr)
	if !ok {
		rdr.Close()
		return nil, false, nil
	}
	meta := rdr.MetaData()
	of := &openFile{fr: fr, rdr: rdr, f: f, refs: 1}
	u := &taskUnits{file: of}
	prune := s.pruner(fr, cols)
	base := s.fileOffset[t.File.FilePath()]
	for rg := 0; rg < rdr.NumRowGroups(); rg++ {
		rgBase := base
		base += meta.RowGroup(rg).NumRows()
		if prune != nil && !prune(meta.RowGroup(rg)) {
			rowGroupsSkipped.Add(1)
			continue
		}
		if meta.RowGroup(rg).NumRows() == 0 {
			continue
		}
		if s.keepRows != nil && !s.keepsAny(rgBase, meta.RowGroup(rg).NumRows()) {
			continue
		}
		// Page-level pruning. The Arrow record reader cannot seek, so a unit
		// with columns that still go through it (types the direct decoders do
		// not take) reads its whole row group, as before; every other column
		// path seeks, so the batches of all columns line up on the same ranges.
		ranges, skipped := []rowRange(nil), int64(0)
		reader := rdr
		if len(cols.leaves) == 0 && prune != nil {
			ranges, skipped = s.pageRanges(rdr, rg, cols)
			if len(ranges) == 0 {
				pagesSkipped.Add(skipped)
				continue
			}
			if rangeRows(ranges) < meta.RowGroup(rg).NumRows() {
				if b, err := of.buffered(); err == nil {
					reader = b
					pagesSkipped.Add(skipped)
				} else {
					ranges = nil // cannot seek by byte range: read the whole group
				}
			} else {
				ranges = nil
			}
		}
		rg := rg
		of.mu.Lock()
		of.refs++
		of.mu.Unlock()
		u.runs = append(u.runs, func(seq int, emit func(*frame.Frame) bool) error {
			return s.readRowGroup(ctx, seq, fr, reader, cols, rg, rgBase, ranges, emit)
		})
	}
	return u, true, nil
}

// fileColumns is how a data file's columns line up with the projection.
type fileColumns struct {
	leaves []int // parquet leaf indices the Arrow record reader decodes
	byID   map[int]int
	// direct maps a projected field's position to the leaf of a flat string
	// column that readStringBatch decodes in the Arrow reader's place.
	direct map[int]int
	// lists marks, among the direct positions, the list<string> columns that
	// streamLists decodes (pqlists.go).
	lists map[int]listShape
	// fixed marks, among the direct positions, the int64, double and timestamp
	// columns that streamFixed decodes (pqfixed.go).
	fixed map[int]bool
	// late are the columns no filter reads, decoded for surviving rows only
	// (pqlate.go), in field order.
	late []lateColumn
}

// leafColumns matches the projected fields to the file's own columns by field
// id and checks the Arrow types agree with the table's, so what is decoded is
// what iceberg-go would have produced.
func (s *fastScan) leafColumns(fr *pqarrow.FileReader, rdr *file.Reader) (fileColumns, bool) {
	out := fileColumns{byID: map[int]int{}, direct: map[int]int{}, lists: map[int]listShape{}, fixed: map[int]bool{}}
	byID := map[int]*pqarrow.SchemaField{}
	for i := range fr.Manifest.Fields {
		sf := &fr.Manifest.Fields[i]
		if id, ok := parquetFieldID(sf.Field); ok {
			byID[id] = sf
		}
	}
	filterPos := map[int]bool{}
	for _, e := range s.exprs {
		for _, name := range e.Columns() {
			if pos, ok := s.index[name]; ok {
				filterPos[pos] = true
			}
		}
	}
	for i, pf := range s.proj.Fields() {
		sf, ok := byID[pf.ID]
		if !ok {
			return out, false
		}
		leaf := sf
		want := s.want.Field(i).Type
		if lt, isList := want.(*arrow.ListType); isList {
			got, ok := sf.Field.Type.(*arrow.ListType)
			if !ok || len(sf.Children) != 1 || sf.Children[0].ColIndex < 0 || !arrow.TypeEqual(got.Elem(), lt.Elem()) {
				return out, false
			}
			leaf = &sf.Children[0]
		} else if !arrow.TypeEqual(sf.Field.Type, want) || sf.ColIndex < 0 {
			return out, false
		}
		out.byID[pf.ID] = leaf.ColIndex
		// A column no filter reads is read late, for the surviving rows
		// only. When the caller has named the rows to keep (ReadOptions.Keep)
		// the filter columns go late too: the kept rows are known before any
		// column is decoded, so every column is read for them alone and the
		// filters run over that small frame afterwards (lateFrame).
		if lateScan && (len(s.exprs) > 0 && !filterPos[i] || s.keepRows != nil) {
			if k := lateKindOf(rdr, leaf.ColIndex, want, s.fields[i]); k != 0 {
				out.late = append(out.late, lateColumn{pos: i, leaf: leaf.ColIndex, kind: k})
				continue
			}
		}
		if _, isList := want.(*arrow.ListType); isList && directLists && s.fields[i].Kind == frame.KindList &&
			s.fields[i].Elem != nil && s.fields[i].Elem.Kind == frame.KindString {
			if sh, ok := listStringChunk(rdr, leaf.ColIndex); ok && arrow.TypeEqual(want.(*arrow.ListType).Elem(), arrow.BinaryTypes.String) {
				out.direct[i] = leaf.ColIndex
				out.lists[i] = sh
				continue
			}
		}
		if directFixed && (s.fields[i].Kind == frame.KindInt || s.fields[i].Kind == frame.KindFloat || s.fields[i].Kind == frame.KindTimestamp) {
			if k := lateKindOf(rdr, leaf.ColIndex, want, s.fields[i]); k == lateInt || k == lateFloat {
				out.direct[i] = leaf.ColIndex
				out.fixed[i] = true
				continue
			}
		}
		if directStrings && s.fields[i].Kind == frame.KindString && arrow.TypeEqual(want, arrow.BinaryTypes.String) &&
			flatStringChunk(rdr, leaf.ColIndex) {
			out.direct[i] = leaf.ColIndex
			continue
		}
		out.leaves = append(out.leaves, leaf.ColIndex)
	}
	return out, true
}

func parquetFieldID(f *arrow.Field) (int, bool) {
	if f == nil || !f.HasMetadata() {
		return 0, false
	}
	v, ok := f.Metadata.GetValue("PARQUET:field_id")
	if !ok {
		return 0, false
	}
	var id int
	if _, err := fmt.Sscanf(v, "%d", &id); err != nil {
		return 0, false
	}
	return id, true
}

// readRowGroup decodes one row group and hands on its filtered batches.
//
// Decoding is one goroutine's loop; turning a decoded batch into frame
// columns and filtering it is handed to the scan's shared pool, a few batches
// ahead, so a file with few row groups still keeps every core busy. An emitter
// goroutine hands each batch on, in decode order, as soon as it is ready, so
// the consumer starts on the first batch while the rest are still decoding.
func (s *fastScan) readRowGroup(ctx context.Context, seq int, fr *pqarrow.FileReader, rdr *file.Reader, cols fileColumns, rg int, rgBase int64, ranges []rowRange, emit func(*frame.Frame) bool) error {
	ctx, cancelStrings := context.WithCancel(ctx)
	defer cancelStrings()
	// The Arrow record reader drives the batch boundaries for the columns that
	// still go through it. When every projected column is decoded directly
	// (fixed-width, string, list, late), there is nothing for it to read and
	// the batches are counted off the row group instead.
	if ranges == nil {
		ranges = []rowRange{{0, rdr.MetaData().RowGroup(rg).NumRows()}}
	}
	// The batches, each inside one range: every column decodes exactly these,
	// seeking where one begins past the end of the last.
	segs := segmentRanges(ranges, s.batchRows())
	// One row-group reader for all the columns, so the page index is read once
	// for the unit and not once per column that seeks.
	rgr := rdr.RowGroup(rg)
	pages := func(int) []int64 { return nil }
	if len(ranges) > 1 || ranges[0].n < rgr.NumRows() {
		pir := pageIndexReaderOf(rdr, rg)
		pages = func(leaf int) []int64 { return pageStarts(pir, leaf) }
	}
	// Page-range parallel decode of a big chunk (pqpagepar.go); the page index
	// is read the first time a chunk is big enough to ask for it.
	pageIdx := sync.OnceValue(func() func(leaf int) []int64 {
		pir := pageIndexReaderOf(rdr, rg)
		return func(leaf int) []int64 { return pageStarts(pir, leaf) }
	})
	split := splitterFor(rgr, pageIdx, len(cols.direct)+len(cols.late))
	var nextBatch func() (arrow.RecordBatch, int, bool)
	readErr := func() error { return nil }
	if len(cols.leaves) > 0 {
		rr, err := fr.GetRecordReader(ctx, cols.leaves, []int{rg})
		if err != nil {
			return fmt.Errorf("READ_FAILED: %v", err)
		}
		defer rr.Release()
		nextBatch = func() (arrow.RecordBatch, int, bool) {
			if !rr.Next() {
				return nil, 0, false
			}
			rec := rr.RecordBatch()
			return rec, int(rec.NumRows()), true
		}
		readErr = rr.Err
	} else {
		at := 0
		nextBatch = func() (arrow.RecordBatch, int, bool) {
			if at >= len(segs) {
				return nil, 0, false
			}
			at++
			return nil, int(segs[at-1].n), true
		}
	}

	type result struct {
		f   *frame.Frame
		err error
	}
	slots := make(chan chan result, fastAhead)
	stopped := make(chan struct{}) // closed once the emitter will deliver no more
	emitted := make(chan error, 1)
	go func() {
		var failed error
		live := true
		for slot := range slots {
			r := <-slot
			if !live {
				s.inflight.release()
				continue // the batch is consumed so its conversion can finish
			}
			switch {
			case r.err != nil:
				s.inflight.release()
				failed, live = r.err, false
				close(stopped)
			case r.f == nil || r.f.NumRows() == 0:
				s.inflight.release()
			case !emit(r.f):
				s.inflight.release()
				live = false
				close(stopped)
			}
		}
		emitted <- failed
	}()

	// The direct string columns each decode on their own goroutine, in step
	// with the record reader's batches.
	strChans := map[int]chan strBatch{}
	var strWG sync.WaitGroup
	for pos, leaf := range cols.direct {
		ch := make(chan strBatch, fastDecodeAhead)
		strChans[pos] = ch
		strWG.Add(1)
		go func(pos, leaf int) {
			defer strWG.Done()
			if _, ok := cols.fixed[pos]; ok {
				streamFixed(ctx, rgr, leaf, segs, split, ch)
				return
			}
			if sh, ok := cols.lists[pos]; ok {
				streamLists(ctx, rgr, leaf, sh, segs, ch)
				return
			}
			streamStrings(ctx, rgr, leaf, segs, split, ch)
		}(pos, leaf)
	}
	defer strWG.Wait()
	defer cancelStrings()

	// The late columns, each on its own goroutine, served in batch order.
	lateAt := map[int]int{}
	var lateWG sync.WaitGroup
	var lateState *lateScanState
	late := append([]lateColumn(nil), cols.late...) // per row group: the queues are its own
	if len(late) > 0 {
		lateState = s.newLateState(late)
		queueCap := 2*s.workers + fastAhead + 2
		for j := range late {
			lateAt[late[j].pos] = j
			late[j].queue = make(chan *lateBatch, queueCap)
			lateWG.Add(1)
			go func(j int) {
				defer lateWG.Done()
				serveLate(ctx, rgr, pages, j, late[j], s.fields[late[j].pos])
			}(j)
		}
	}
	closeLate := func() {
		for j := range late {
			close(late[j].queue)
		}
		lateWG.Wait()
	}

	var wg sync.WaitGroup
	var order []int
	var decodeErr error
	batchNo, rowPos := 0, int64(0)
decoding:
	for ctx.Err() == nil {
		// The place travels with the batch: the emitter gives it back for a
		// batch that is dropped, the consumer for one it took.
		if !s.inflight.acquire(ctx, seq) {
			break decoding
		}
		rec, nrows, more := nextBatch()
		if !more {
			s.inflight.release()
			break
		}
		batchNo++
		// The batch's first row in the row group: the segment's own, or, when
		// the record reader sets the boundaries, the rows before it.
		startRow := rowPos
		if len(cols.leaves) == 0 {
			startRow = segs[batchNo-1].start
		}
		rowPos += int64(nrows)
		select {
		case <-stopped:
			s.inflight.release()
			break decoding
		default:
		}
		if order == nil {
			if order, decodeErr = s.recordOrder(rec, cols.direct, lateAt); decodeErr != nil {
				s.inflight.release()
				break
			}
		}
		var strs map[int]strBatch
		if len(strChans) > 0 {
			strs = make(map[int]strBatch, len(strChans))
			for pos, ch := range strChans {
				b, ok := <-ch
				switch {
				case !ok:
					decodeErr = fmt.Errorf("READ_FAILED: string column %q ended early", s.fields[pos].Name)
				case b.err != nil:
					decodeErr = fmt.Errorf("READ_FAILED: %v", b.err)
				case b.rows() != nrows:
					decodeErr = fmt.Errorf("READ_FAILED: column %q batch has %d cells, the batch %d", s.fields[pos].Name, b.rows(), nrows)
				}
				if decodeErr != nil {
					break
				}
				strs[pos] = b
			}
			if decodeErr != nil {
				s.inflight.release()
				break
			}
		}
		s.sem <- struct{}{}
		if rec != nil {
			rec.Retain()
		}
		slot := make(chan result, 1)
		slots <- slot
		var lb *lateBatch
		if lateState != nil {
			lb = &lateBatch{n: nrows, start: startRow, ready: make(chan struct{}), out: make([]chan lateRes, len(late))}
			for j := range lb.out {
				lb.out[j] = make(chan lateRes, 1)
				late[j].queue <- lb
			}
		}
		batchBase := rgBase + startRow
		keepLocal := s.keepLocal(batchBase, nrows)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-s.sem }()
			if rec != nil {
				defer rec.Release()
			}
			if lb != nil {
				b, err := s.lateFrame(ctx, lateState, rec, nrows, order, strs, lb, batchBase, keepLocal)
				slot <- result{b, err}
				return
			}
			b, err := frameFromRecordOrdered(rec, nrows, order, s.fields, strs)
			if err == nil {
				b = s.withPositions(b, batchBase, keepLocal)
				b, err = s.keep(b)
			}
			slot <- result{b, err}
		}()
	}
	close(slots)
	failed := <-emitted
	wg.Wait()
	if lateState != nil {
		closeLate()
	}
	if decodeErr != nil {
		return decodeErr
	}
	if failed != nil {
		return failed
	}
	if err := readErr(); err != nil && ctx.Err() == nil {
		return fmt.Errorf("READ_FAILED: %v", err)
	}
	return nil
}

// recordOrder maps projected position to record column, by field id.
func (s *fastScan) recordOrder(rec arrow.RecordBatch, direct map[int]int, late map[int]int) ([]int, error) {
	pos := map[int]int{}
	if rec == nil {
		// no record reader: every column is direct or late
		order := make([]int, len(s.fields))
		for i := range order {
			order[i] = -1
		}
		return order, nil
	}
	for i, f := range rec.Schema().Fields() {
		if id, ok := parquetFieldID(&f); ok {
			pos[id] = i
		}
	}
	order := make([]int, len(s.fields))
	for i, pf := range s.proj.Fields() {
		if _, ok := direct[i]; ok {
			order[i] = -1
			continue
		}
		if _, ok := late[i]; ok {
			order[i] = -1
			continue
		}
		p, ok := pos[pf.ID]
		if !ok {
			return nil, fmt.Errorf("READ_FAILED: column %q is missing from a decoded batch", pf.Name)
		}
		order[i] = p
	}
	return order, nil
}

func (s *fastScan) keep(b *frame.Frame) (*frame.Frame, error) {
	if len(s.exprs) == 0 {
		return b, nil
	}
	return predicate.KeepRows(b, s.exprs, s.index)
}

// batchRows is the rows per batch of this scan: the record reader's and the
// direct decoders' alike, so every column's batches line up.
func (s *fastScan) batchRows() int {
	if s.keepRows != nil {
		return fastKeepBatchRows
	}
	return fastBatchRows
}

// keepsAny says whether any kept position falls in [base, base+n).
func (s *fastScan) keepsAny(base, n int64) bool {
	i := sort.Search(len(s.keepRows), func(i int) bool { return s.keepRows[i] >= base })
	return i < len(s.keepRows) && s.keepRows[i] < base+n
}

// keepLocal is the kept rows of the batch of n rows whose first raw position
// is base, as indices into the batch; nil when every row is kept.
func (s *fastScan) keepLocal(base int64, n int) []int32 {
	if s.keepRows == nil {
		return nil
	}
	lo := sort.Search(len(s.keepRows), func(i int) bool { return s.keepRows[i] >= base })
	hi := sort.Search(len(s.keepRows), func(i int) bool { return s.keepRows[i] >= base+int64(n) })
	local := make([]int32, hi-lo)
	for i, p := range s.keepRows[lo:hi] {
		local[i] = int32(p - base)
	}
	return local
}

// withPositions cuts a converted batch to its kept rows and, when positions
// are asked for, appends the position column: the batch's base plus the
// row's index. Done before the filters so a position follows its row.
func (s *fastScan) withPositions(b *frame.Frame, base int64, keepLocal []int32) *frame.Frame {
	if keepLocal == nil && !s.positions {
		return b
	}
	n := b.NumRows()
	if keepLocal != nil {
		n = len(keepLocal)
	}
	fields := b.Fields
	cols := make([]*frame.Column, 0, b.NumCols()+1)
	if keepLocal != nil {
		parts := make([][]frame.GatherPart, b.NumCols())
		for c := range parts {
			parts[c] = []frame.GatherPart{{Src: b.Col(c), Idx: keepLocal}}
		}
		g := frame.Gather(b.Fields, parts, 1)
		for c := 0; c < g.NumCols(); c++ {
			cols = append(cols, g.Col(c))
		}
	} else {
		for c := 0; c < b.NumCols(); c++ {
			cols = append(cols, b.Col(c))
		}
	}
	if s.positions {
		ps := make([]int64, n)
		for i := range ps {
			if keepLocal != nil {
				ps[i] = base + int64(keepLocal[i])
			} else {
				ps[i] = base + int64(i)
			}
		}
		pc := frame.NewColumn(frame.KindInt, n)
		pc.AppendFixed(ps, nil)
		cols = append(cols, pc)
		fields = append(append([]frame.Field{}, fields...), frame.Field{Name: PositionField, Kind: frame.KindInt})
	}
	return frame.NewFromColumns(fields, cols)
}

// PositionField is the name of the raw position column a read carries when
// ReadOptions.Positions is set; a name no document can declare.
const PositionField = "\x00rawpos"

// fallback reads one task through iceberg-go.
func (s *fastScan) fallback(ctx context.Context, seq int, t icetable.FileScanTask, emit func(*frame.Frame) bool) error {
	_, recs, err := s.scan.ReadTasks(ctx, []icetable.FileScanTask{t})
	if err != nil {
		return fmt.Errorf("READ_FAILED: %v", err)
	}
	identity := make([]int, len(s.fields))
	for i := range identity {
		identity[i] = i
	}
	var ferr error
	at := s.fileOffset[t.File.FilePath()]
	recs(func(rec arrow.RecordBatch, err error) bool {
		if err != nil {
			ferr = fmt.Errorf("READ_FAILED: %v", err)
			return false
		}
		b, err := frameFromRecord(rec, s.fields)
		if err == nil {
			base := at
			at += int64(rec.NumRows())
			b = s.withPositions(b, base, s.keepLocal(base, int(rec.NumRows())))
			b, err = s.keep(b)
		}
		if err != nil {
			ferr = err
			return false
		}
		if b.NumRows() == 0 {
			return true
		}
		if !s.inflight.acquire(ctx, seq) {
			return false
		}
		if !emit(b) {
			s.inflight.release()
			return false
		}
		return true
	})
	return ferr
}

// frameFromRecordOrdered is frameFromRecord for a record whose columns are in
// the file's order: order[i] is the record column of field i.
func frameFromRecordOrdered(rec arrow.RecordBatch, n int, order []int, fields []frame.Field, strs map[int]strBatch) (*frame.Frame, error) {
	cols, err := columnsFromRecord(rec, n, order, fields, strs)
	if err != nil {
		return nil, err
	}
	return frame.NewFromColumns(fields, cols), nil
}

// columnsFromRecord converts the columns of a decoded batch. A position whose
// order is -1 is a direct string column (taken from strs) or, when strs has
// nothing for it, a late column, which is left nil.
func columnsFromRecord(rec arrow.RecordBatch, n int, order []int, fields []frame.Field, strs map[int]strBatch) ([]*frame.Column, error) {
	cols := make([]*frame.Column, len(fields))
	for c := range fields {
		if order[c] < 0 {
			if sb, ok := strs[c]; ok {
				if sb.isFixed {
					cols[c] = frame.AdoptFixed(fields[c], sb.fixed, sb.nulls)
				} else if sb.isList {
					cols[c] = frame.AdoptList(fields[c], sb.offsets, frame.AdoptText(*fields[c].Elem, sb.elems, sb.elemNulls), sb.nulls)
				} else {
					cols[c] = frame.AdoptText(fields[c], sb.cells, sb.nulls)
				}
			}
			continue
		}
		col := rec.Column(order[c])
		if adopted := adoptFromArrow(col, fields[c]); adopted != nil {
			cols[c] = adopted
			continue
		}
		dst := frame.NewColumnFor(fields[c], n)
		cols[c] = dst
		if isContainerArrow(col.DataType()) {
			if err := fillContainer(dst, col, fields[c]); err != nil {
				return nil, err
			}
			continue
		}
		if bulkFromArrow(dst, col, fields[c]) {
			continue
		}
		for r := 0; r < n; r++ {
			dst.Append(valueFromArrow(col, r, fields[c]))
		}
	}
	return cols, nil
}

// ---- row-group pruning ------------------------------------------------------

// pruner returns a test that is false only for a row group whose column
// statistics prove that no row satisfies the declared filters. Only integer
// columns are tested: their order is the engine's order and Parquet's, and
// their statistics carry no NaN, truncation or legacy sort-order ambiguity.
// Anything else, and any missing statistic, keeps the row group.
func (s *fastScan) pruner(fr *pqarrow.FileReader, cols fileColumns) func(*metadata.RowGroupMetaData) bool {
	if len(s.prune) == 0 {
		return nil
	}
	return func(rg *metadata.RowGroupMetaData) bool {
		for _, n := range s.prune {
			if !s.mayMatch(n, rg, cols) {
				return false
			}
		}
		return true
	}
}

type intStats struct {
	min, max int64
	nulls    int64
	rows     int64
	hasNulls bool
	valid    bool
}

func (s *fastScan) statsFor(column string, rg *metadata.RowGroupMetaData, cols fileColumns) intStats {
	id, ok := s.ids[strings.ToLower(column)]
	if !ok || !s.intIDs[id] {
		return intStats{}
	}
	idx, ok := cols.byID[id]
	if !ok {
		return intStats{}
	}
	cc, err := rg.ColumnChunk(idx)
	if err != nil {
		return intStats{}
	}
	st, err := cc.Statistics()
	if err != nil || st == nil {
		return intStats{}
	}
	out := intStats{rows: rg.NumRows()}
	if st.HasNullCount() {
		out.nulls, out.hasNulls = st.NullCount(), true
	}
	if !st.HasMinMax() {
		return out
	}
	switch t := st.(type) {
	case *metadata.Int64Statistics:
		out.min, out.max, out.valid = t.Min(), t.Max(), true
	case *metadata.Int32Statistics:
		out.min, out.max, out.valid = int64(t.Min()), int64(t.Max()), true
	}
	return out
}

func intLit(text string, k predicate.LitKind) (int64, bool) {
	if k != predicate.LitInt {
		return 0, false
	}
	var v int64
	if _, err := fmt.Sscanf(text, "%d", &v); err != nil {
		return 0, false
	}
	return v, true
}

// mayMatch is false only when the statistics rule the node out for every row.
func (s *fastScan) mayMatch(n predicate.FilterNode, rg *metadata.RowGroupMetaData, cols fileColumns) bool {
	switch t := n.(type) {
	case *predicate.AndNode:
		return s.mayMatch(t.Left, rg, cols) && s.mayMatch(t.Right, rg, cols)
	case *predicate.OrNode:
		return s.mayMatch(t.Left, rg, cols) || s.mayMatch(t.Right, rg, cols)
	case *predicate.NullNode:
		st := s.statsFor(t.Column, rg, cols)
		if !st.hasNulls {
			return true
		}
		if t.Negated {
			return st.nulls < st.rows
		}
		return st.nulls > 0
	case *predicate.CompareNode:
		st := s.statsFor(t.Column, rg, cols)
		lit, ok := intLit(t.Lit, t.LitKind)
		if !st.valid || !ok {
			return true
		}
		switch t.Op {
		case "=":
			return lit >= st.min && lit <= st.max
		case "!=", "<>":
			return !(st.min == st.max && st.min == lit && (!st.hasNulls || st.nulls == 0))
		case ">":
			return st.max > lit
		case ">=":
			return st.max >= lit
		case "<":
			return st.min < lit
		case "<=":
			return st.min <= lit
		}
		return true
	case *predicate.BetweenNode:
		st := s.statsFor(t.Column, rg, cols)
		lo, ok1 := intLit(t.Low, t.LowKind)
		hi, ok2 := intLit(t.High, t.HighKind)
		if !st.valid || !ok1 || !ok2 || t.Negated {
			return true
		}
		return st.max >= lo && st.min <= hi
	case *predicate.InNode:
		st := s.statsFor(t.Column, rg, cols)
		if !st.valid || t.Negated {
			return true
		}
		for i, v := range t.Values {
			lit, ok := intLit(v, t.Kinds[i])
			if !ok || (lit >= st.min && lit <= st.max) {
				return true
			}
		}
		return false
	}
	return true
}

// ---- construction -----------------------------------------------------------

// newFastScan plans the scan and returns the reader for it, or nil when the
// read should go through iceberg-go entirely: the reader is switched off, or
// the projection holds a type this reader does not decode.
func newFastScan(tbl *icetable.Table, scan *icetable.Scan, cols []contract.Column, opt ReadOptions) (*fastScan, error) {
	if os.Getenv("ARTIO_ICEBERG_FASTSCAN") == "0" {
		return nil, nil
	}
	proj, err := scan.Projection()
	if err != nil {
		return nil, nil
	}
	intIDs := map[int]bool{}
	byName := map[string]int{}
	for _, f := range proj.Fields() {
		switch t := f.Type.(type) {
		case iceberg.Int32Type, iceberg.Int64Type:
			intIDs[f.ID] = true
		case *iceberg.ListType:
			if _, ok := t.Element.(iceberg.PrimitiveType); !ok {
				return nil, nil
			}
		case iceberg.PrimitiveType:
		default:
			return nil, nil
		}
		byName[strings.ToLower(f.Name)] = f.ID
	}
	ids := map[string]int{}
	for _, c := range cols {
		if id, ok := byName[strings.ToLower(c.Name)]; ok {
			ids[strings.ToLower(c.Name)] = id
			if c.Alias != "" {
				ids[strings.ToLower(c.Alias)] = id
			}
		}
	}
	want, err := icetable.SchemaToArrowSchema(proj, nil, false, false)
	if err != nil {
		return nil, nil
	}
	ctx := opt.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, nil
	}
	tasks, err := PlanWholeFiles(ctx, scan)
	if err != nil {
		return nil, fmt.Errorf("READ_FAILED: %v", err)
	}
	// The plan lists files in the order its manifests happened to be read,
	// which is not the same twice. A fixed order is what makes a second read
	// of a snapshot the same rows in the same order.
	sort.SliceStable(tasks, func(i, j int) bool { return tasks[i].File.FilePath() < tasks[j].File.FilePath() })
	s := &fastScan{
		scan: scan, tasks: tasks, proj: proj, want: want, fs: fs,
		ids: ids, intIDs: intIDs, workers: max(runtime.GOMAXPROCS(0), 1),
		fileOffset: map[string]int64{},
	}
	var at int64
	for _, t := range tasks {
		s.fileOffset[t.File.FilePath()] = at
		at += t.File.Count()
	}
	s.sem = make(chan struct{}, s.workers)
	for i, text := range opt.Filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: filter %d (%q): %v", i+1, text, err)
		}
		for _, part := range e.ConjunctExprs() {
			s.exprs = append(s.exprs, part)
			if root, err := part.Root(); err == nil {
				if simplified, tri := predicate.Simplify(root); tri == predicate.Unknown {
					s.prune = append(s.prune, simplified)
				}
			}
		}
	}
	// The caller's engine-only conjuncts join the selection after the declared
	// ones: never sent to Iceberg, never used to prune row groups.
	s.exprs = append(s.exprs, opt.EngineFilters...)
	return s, nil
}
