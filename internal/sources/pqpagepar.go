package sources

// Page-range parallel decoding of one large column chunk.
//
// A unit of the fast reader is a row group, and inside it every projected
// column decodes on its own goroutine, so the parallelism one file offers is
// (row groups) x (columns) and the slowest column of a group is that group's
// critical path. On the benchmark lake (five 1M-row groups) the email column
// is the long pole of every group; on a Spark-written lake, with one or two
// 128 MB groups per file, a twenty-column table reads on at most forty
// goroutines however many cores there are.
//
// A chunk that carries an offset index can be cut instead. Its batches (the
// segments, which every column of the unit must cut identically, because the
// frame is assembled from them positionally) are dealt in contiguous runs to K
// readers, each a fresh ColumnChunkReader seeked to its run's first row. Each
// reader decodes its run on its own goroutine into a small channel of its own
// and the chunk's goroutine forwards the runs in order, so the consumer sees
// exactly the batches, in exactly the order, the serial loop would send.
//
// SeekToRow lands on the page that holds the row and discards the rows of that
// page before it (decoding them, for a dictionary or delta page), so a run
// that starts mid-page costs up to one page of wasted decode; the cut is moved
// to the nearest batch that starts on a page boundary when one is close. The
// serial loop stays the fallback: no offset index, a chunk too small to
// matter, one segment, or any error opening a second reader. K is bounded by
// GOMAXPROCS divided by the unit's column count (at least 2), so a wide table's
// columns do not each claim every core and a single column may.
//
// SNOOK_PQ_PAGE_PARALLEL=0 turns it off.

import (
	"context"
	"io"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/parquet/file"
)

var pagePar = os.Getenv("SNOOK_PQ_PAGE_PARALLEL") != "0"

// Thresholds, variables so a test can force the path on a small file.
var (
	pageParMinPages = 4       // a chunk needs more pages than this ...
	pageParMinBytes = 8 << 20 // ... or more uncompressed bytes than this
	pageParRunBytes = 2 << 20 // uncompressed bytes a reader should have at least
	pageParProbe    = 1 << 20 // below this the index is not even read
)

// pageParRuns counts the chunk decodes that ran in page ranges, for the test
// that proves the path is taken.
var pageParRuns atomic.Int64

// pageSplit says how to cut one column chunk's segments into runs; nil means
// decode serially.
type pageSplit func(leaf int, segs []rowRange) [][]rowRange

// splitterFor builds the pageSplit of a row group. The page index is read on
// first use, once, and only for a chunk big enough to be worth it.
func splitterFor(rgr *file.RowGroupReader, pir func() func(leaf int) []int64, columns int) pageSplit {
	if !pagePar {
		return nil
	}
	return func(leaf int, segs []rowRange) [][]rowRange {
		if len(segs) < 2 {
			return nil
		}
		cm, err := rgr.MetaData().ColumnChunk(leaf)
		if err != nil {
			return nil
		}
		size := cm.TotalUncompressedSize()
		if size < int64(pageParProbe) {
			return nil
		}
		first := pir()(leaf)
		if len(first) <= 1 || (len(first) <= pageParMinPages && size <= int64(pageParMinBytes)) {
			return nil
		}
		k := min(int(size/int64(pageParRunBytes)), len(segs), max(2, runtime.GOMAXPROCS(0)/max(columns, 1)), len(first))
		if k < 2 {
			return nil
		}
		return cutSegments(segs, first, k)
	}
}

// cutSegments deals segs into k contiguous runs of about equal rows, moving
// each cut to a batch that starts on a page boundary when one lies within a
// quarter of a run of the even cut.
func cutSegments(segs []rowRange, pageFirst []int64, k int) [][]rowRange {
	before := make([]int64, len(segs)+1) // rows before segment i
	for i, s := range segs {
		before[i+1] = before[i] + s.n
	}
	total := before[len(segs)]
	atPage := func(i int) bool {
		j := sort.Search(len(pageFirst), func(p int) bool { return pageFirst[p] >= segs[i].start })
		return j < len(pageFirst) && pageFirst[j] == segs[i].start
	}
	slack := max(1, len(segs)/(4*k))
	var runs [][]rowRange
	from := 0
	for r := 1; r < k; r++ {
		want := total * int64(r) / int64(k)
		cut := sort.Search(len(segs), func(i int) bool { return before[i] >= want })
		for d := 0; d <= slack; d++ {
			if c := cut + d; c < len(segs) && atPage(c) {
				cut = c
				break
			}
			if c := cut - d; c > from && c < len(segs) && atPage(c) {
				cut = c
				break
			}
		}
		if cut <= from || cut >= len(segs) {
			continue
		}
		runs = append(runs, segs[from:cut])
		from = cut
	}
	runs = append(runs, segs[from:])
	if len(runs) < 2 {
		return nil
	}
	return runs
}

// runDecoder decodes the segments segs from a chunk reader positioned at row 0
// (it seeks where a segment does not follow the last), sending each batch,
// and reports false when it stopped early (error sent, or ctx done).
type runDecoder func(cc file.ColumnChunkReader, segs []rowRange, send func(strBatch) bool) bool

// decodeRuns opens one reader per run, decodes the runs concurrently and
// forwards their batches to out in order. It reports false, having sent
// nothing, when a reader could not be opened, so the caller falls back to the
// serial loop. Otherwise it returns when every run is forwarded or ctx is done.
func decodeRuns(ctx context.Context, rgr *file.RowGroupReader, leaf int, runs [][]rowRange, out chan<- strBatch, dec runDecoder) bool {
	ccs := make([]file.ColumnChunkReader, 0, len(runs))
	closeAll := func() {
		for _, cc := range ccs {
			if c, ok := cc.(io.Closer); ok {
				c.Close()
			}
		}
	}
	for range runs {
		cc, err := rgr.Column(leaf)
		if err != nil {
			closeAll()
			return false
		}
		ccs = append(ccs, cc)
	}
	pageParRuns.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	chans := make([]chan strBatch, len(runs))
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait(); closeAll() }()
	for i := range runs {
		// Two batches ahead per run: enough that a run is never idle waiting
		// for the forwarder while an earlier run is being drained, small
		// enough that K runs hold a bounded number of batches.
		chans[i] = make(chan strBatch, 2)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer close(chans[i])
			dec(ccs[i], runs[i], func(b strBatch) bool {
				select {
				case chans[i] <- b:
					return true
				case <-ctx.Done():
					return false
				}
			})
		}(i)
	}
	for i := range runs {
		for b := range chans[i] {
			select {
			case out <- b:
			case <-ctx.Done():
				return true
			}
			if b.err != nil {
				return true
			}
		}
		if ctx.Err() != nil {
			return true
		}
	}
	return true
}
