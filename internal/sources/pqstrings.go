package sources

// String columns, decoded straight into the frame's storage.
//
// arrow-go reads a Parquet byte-array column through an Arrow BinaryBuilder:
// each value is appended to a buffer that grows by doubling, offsets are
// appended one at a time, and the result is an Arrow array the engine then
// views as []string. On this engine's lakes that was most of the scan's
// allocation (the builders' buffers were 60% of the bytes allocated reading a
// 5M-row table) and a good part of its CPU.
//
// This reads the column chunk with the typed chunk reader instead: values come
// back as slices of the page buffer, are copied once into a buffer sized from
// the previous batch, and the strings handed to the frame are views of that
// buffer. Dictionary pages need no separate handling: the chunk reader
// resolves them, and the copy is the same.
//
// Only flat columns qualify (no repetition levels, at most one definition
// level). Everything else keeps the Arrow path, which is what the equality
// tests compare against.

import (
	"context"
	"fmt"
	"io"
	"sync"
	"unsafe"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// strBatch is one decoded batch of a string column: n cells, views of a buffer
// it owns, and a null bitmap (bit set = null) that is nil when nothing is null.
type strBatch struct {
	cells []string
	nulls []uint64
	err   error
	// A list<string> batch (pqlists.go): isList is set, cells is empty, nulls
	// is the list column's own bitmap, offsets its n+1 boundaries into elems,
	// and elemNulls the elements' bitmap.
	isList    bool
	offsets   []int32
	elems     []string
	elemNulls []uint64
	isFixed   bool
	fixed     []int64
}

// A fixed-width batch (pqfixed.go): isFixed is set, fixed holds the packed
// cells and nulls the bitmap.
//
// rows is the number of cells (or lists) in the batch.
func (b strBatch) rows() int {
	switch {
	case b.isList:
		return len(b.offsets) - 1
	case b.isFixed:
		return len(b.fixed)
	}
	return len(b.cells)
}

var strScratch = sync.Pool{New: func() any { return &strScratchBufs{} }}

// strScratchBufs is a string decode's scratch. Nothing of it reaches a batch:
// the cells are cut from a buffer allocated per batch (readStringBatch).
type strScratchBufs struct {
	vals []parquet.ByteArray
	defs []int16
	offs []int
}

// release gives the scratch back, or in an ownership-check build poisons it
// (frame.ReleaseScratch) and lets it go.
func (sc *strScratchBufs) release() {
	keep := frame.ReleaseScratchRefs(sc.vals[:cap(sc.vals)])
	keep = frame.ReleaseScratch(sc.defs[:cap(sc.defs)]) && keep
	keep = frame.ReleaseScratch(sc.offs[:cap(sc.offs)]) && keep
	if keep {
		strScratch.Put(sc)
	}
}

// flatStringChunk reports whether a leaf can be read by streamStrings.
func flatStringChunk(rdr *file.Reader, leaf int) bool {
	col := rdr.MetaData().Schema.Column(leaf)
	return col.PhysicalType() == parquet.Types.ByteArray && col.MaxRepetitionLevel() == 0 && col.MaxDefinitionLevel() <= 1
}

// streamStrings decodes one string column chunk, one batch per segment (see
// segmentRanges), and sends them, in order, until the chunk is read or ctx is
// cancelled. A segment that does not begin where the last ended is reached
// with a seek. The channel is closed at the end.
func streamStrings(ctx context.Context, rgr *file.RowGroupReader, leaf int, segs []rowRange, split pageSplit, out chan<- strBatch) {
	defer close(out)
	send := func(b strBatch) bool {
		select {
		case out <- b:
			return true
		case <-ctx.Done():
			return false
		}
	}
	// bytes per value, from the chunk's own metadata, to size the first buffer.
	hint := 16
	if cm, err := rgr.MetaData().ColumnChunk(leaf); err == nil && cm.NumValues() > 0 {
		hint = int(cm.TotalUncompressedSize()/cm.NumValues()) + 1
	}
	dec := func(cc file.ColumnChunkReader, segs []rowRange, send func(strBatch) bool) bool {
		return decodeStrings(cc, leaf, hint, segs, send)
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

// decodeStrings reads segs from a chunk reader positioned at row 0, seeking
// where a segment does not begin where the last ended, and sends a batch per
// segment. It reports false when it stopped early.
func decodeStrings(cc file.ColumnChunkReader, leaf, hint int, segs []rowRange, send func(strBatch) bool) bool {
	cr, ok := cc.(*file.ByteArrayColumnChunkReader)
	if !ok {
		send(strBatch{err: fmt.Errorf("column %d is not a byte-array chunk", leaf)})
		return false
	}
	maxDef := cc.Descriptor().MaxDefinitionLevel()
	sc := strScratch.Get().(*strScratchBufs)
	defer sc.release()
	pos := int64(0)
	for _, sg := range segs {
		if sg.start != pos {
			if err := cr.SeekToRow(sg.start); err != nil {
				send(strBatch{err: err})
				return false
			}
		}
		pos = sg.end()
		n := int(sg.n)
		b, used, err := readStringBatch(cr, n, maxDef, sc, hint)
		if err != nil {
			send(strBatch{err: err})
			return false
		}
		hint = max(used, 1)
		if !send(b) {
			return false
		}
	}
	return true
}

// readStringBatch reads n cells. used is the bytes per cell it took, as the
// next batch's size hint.
func readStringBatch(cr *file.ByteArrayColumnChunkReader, n int, maxDef int16, sc *strScratchBufs, hint int) (strBatch, int, error) {
	if cap(sc.vals) < n {
		sc.vals = make([]parquet.ByteArray, n)
		sc.defs = make([]int16, n)
		sc.offs = make([]int, n+1)
	}
	vals, defs, offs := sc.vals[:n], sc.defs[:n], sc.offs[:n+1]
	var defArg []int16
	if maxDef > 0 {
		defArg = defs
	}
	buf := make([]byte, 0, n*hint+n/2)
	var nulls []uint64
	offs[0] = 0
	for done := 0; done < n; {
		var d []int16
		if defArg != nil {
			d = defArg[done:]
		}
		total, nv, err := cr.ReadBatchInPage(int64(n-done), vals, d, nil)
		if err != nil {
			return strBatch{}, 0, err
		}
		if total == 0 {
			if err := cr.Err(); err != nil {
				return strBatch{}, 0, err
			}
			return strBatch{}, 0, fmt.Errorf("column chunk ended after %d of %d cells", done, n)
		}
		vi := 0
		for r := done; r < done+int(total); r++ {
			if maxDef > 0 && defs[r] < maxDef {
				if nulls == nil {
					nulls = make([]uint64, (n+63)/64)
				}
				nulls[r>>6] |= 1 << (uint(r) & 63)
			} else {
				buf = append(buf, vals[vi]...)
				vi++
			}
			offs[r+1] = len(buf)
		}
		if vi != nv {
			return strBatch{}, 0, fmt.Errorf("decoded %d values for %d non-null cells", nv, vi)
		}
		done += int(total)
	}
	cells := make([]string, n)
	if len(buf) > 0 {
		base := unsafe.Pointer(unsafe.SliceData(buf))
		for r := 0; r < n; r++ {
			if l := offs[r+1] - offs[r]; l > 0 {
				cells[r] = unsafe.String((*byte)(unsafe.Add(base, offs[r])), l)
			}
		}
	}
	return strBatch{cells: cells, nulls: nulls}, len(buf)/n + 1, nil
}
