package sources

// Fixed-width columns (int64, double, timestamp[us]), decoded straight into
// the frame's storage.
//
// The Arrow record reader decodes these into Arrow buffers that grow with each
// batch, carries a definition-level array and a validity bitmap beside them,
// and starts a goroutine per column per batch to do it; the engine then views
// the buffer as the frame's own []int64. On a five-million-row scan that was
// two thirds of the bytes allocated and, through the collector's sweeping and
// the wake-ups of those goroutines, a large part of the scan's CPU.
//
// This reads the chunk with the typed chunk reader into the []int64 the frame
// column will own, one goroutine per column per row group (as pqstrings.go does
// for strings): the decoder writes its dense values into the output slice
// itself, and a column with nulls is spread in place, from the back, by the
// definition levels. Nothing is copied and nothing is allocated but the
// output.
//
// Only flat columns qualify (see lateKindOf). The Arrow path remains for the
// rest and is what the equality tests compare against.

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/parquet/file"
)

// directFixed switches the direct fixed-width decode.
var directFixed = os.Getenv("ARTIO_PQ_DIRECT_FIXED") != "0"

// directFixedBatches counts the batches decoded this way, for the test that
// proves the path is taken.
var directFixedBatches atomic.Int64

// streamFixed decodes one flat int64 / double / timestamp column chunk, one
// batch per segment (see segmentRanges), and sends them in order, like
// streamStrings. A segment that does not begin where the last ended is reached
// with a seek.
func streamFixed(ctx context.Context, rgr *file.RowGroupReader, leaf int, segs []rowRange, split pageSplit, out chan<- strBatch) {
	defer close(out)
	send := func(b strBatch) bool {
		select {
		case out <- b:
			return true
		case <-ctx.Done():
			return false
		}
	}
	dec := func(cc file.ColumnChunkReader, segs []rowRange, send func(strBatch) bool) bool {
		return decodeFixed(cc, leaf, segs, send)
	}
	if split != nil {
		if runs := split(leaf, segs); runs != nil && decodeRuns(ctx, rgr, leaf, runs, out, dec) {
			return
		}
	}
	cc, err := rgr.Column(leaf)
	if err != nil {
		send(strBatch{err: err})
		return
	}
	if c, ok := cc.(io.Closer); ok {
		defer c.Close()
	}
	dec(cc, segs, send)
}

// decodeFixed reads segs from a chunk reader positioned at row 0, seeking
// where a segment does not begin where the last ended, and sends a batch per
// segment. It reports false when it stopped early.
func decodeFixed(cc file.ColumnChunkReader, leaf int, segs []rowRange, send func(strBatch) bool) bool {
	maxDef := cc.Descriptor().MaxDefinitionLevel()
	var defs []int16
	if maxDef > 0 {
		defs = make([]int16, maxSegment(segs))
	}
	pos := int64(0)
	for _, sg := range segs {
		if sg.start != pos {
			if err := cc.SeekToRow(sg.start); err != nil {
				send(strBatch{err: err})
				return false
			}
		}
		pos = sg.end()
		n := int(sg.n)
		vals := make([]int64, n)
		var nulls []uint64
		for filled := 0; filled < n; {
			want := int64(n - filled)
			var d []int16
			if maxDef > 0 {
				d = defs[filled:n]
			}
			var total int64
			var nv int
			var err error
			switch c := cc.(type) {
			case *file.Int64ColumnChunkReader:
				total, nv, err = c.ReadBatchInPage(want, vals[filled:n], d, nil)
			case *file.Float64ColumnChunkReader:
				fv := unsafe.Slice((*float64)(unsafe.Pointer(&vals[filled])), n-filled)
				total, nv, err = c.ReadBatchInPage(want, fv, d, nil)
			default:
				err = fmt.Errorf("column %d is not an int64 or double chunk (%T)", leaf, cc)
			}
			if err != nil {
				send(strBatch{err: err})
				return false
			}
			if total == 0 {
				if err := cc.Err(); err != nil {
					send(strBatch{err: err})
					return false
				}
				send(strBatch{err: fmt.Errorf("column chunk ended after %d of %d cells", filled, n)})
				return false
			}
			if maxDef > 0 && nv < int(total) {
				// Spread the dense values to their cells, from the back so no
				// value is overwritten before it is moved.
				seg := vals[filled : filled+int(total)]
				dl := defs[filled : filled+int(total)]
				vi := nv - 1
				for r := len(seg) - 1; r >= 0; r-- {
					if dl[r] < maxDef {
						if nulls == nil {
							nulls = make([]uint64, (n+63)/64)
						}
						c := filled + r
						nulls[c>>6] |= 1 << (uint(c) & 63)
						seg[r] = 0
					} else {
						seg[r] = seg[vi]
						vi--
					}
				}
			}
			filled += int(total)
		}
		directFixedBatches.Add(1)
		if !send(strBatch{isFixed: true, fixed: vals, nulls: nulls}) {
			return false
		}
	}
	return true
}
