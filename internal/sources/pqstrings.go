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
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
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

// strContigPages and strScatteredPages count the data pages placed each way by
// readStringBatch, so tests can tell the paths were taken.
var strContigPages, strScatteredPages atomic.Int64

var strScratch = sync.Pool{New: func() any { return &strScratchBufs{} }}

type strScratchBufs struct {
	vals []parquet.ByteArray
	defs []int16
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
func streamStrings(ctx context.Context, rgr *file.RowGroupReader, leaf int, segs []rowRange, out chan<- strBatch) {
	defer close(out)
	send := func(b strBatch) bool {
		select {
		case out <- b:
			return true
		case <-ctx.Done():
			return false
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
	cr, ok := cc.(*file.ByteArrayColumnChunkReader)
	if !ok {
		send(strBatch{err: fmt.Errorf("column %d is not a byte-array chunk", leaf)})
		return
	}
	maxDef := cc.Descriptor().MaxDefinitionLevel()
	// bytes per value, from the chunk's own metadata, to size the first buffer.
	hint := 16
	if cm, err := rgr.MetaData().ColumnChunk(leaf); err == nil && cm.NumValues() > 0 {
		hint = int(cm.TotalUncompressedSize()/cm.NumValues()) + 1
	}
	sc := strScratch.Get().(*strScratchBufs)
	defer strScratch.Put(sc)
	pos := int64(0)
	for _, sg := range segs {
		if sg.start != pos {
			if err := cr.SeekToRow(sg.start); err != nil {
				send(strBatch{err: err})
				return
			}
		}
		pos = sg.end()
		n := int(sg.n)
		b, used, err := readStringBatch(cr, n, maxDef, sc, hint)
		if err != nil {
			send(strBatch{err: err})
			return
		}
		hint = max(used, 1)
		if !send(b) {
			return
		}
	}
}

// readStringBatch reads n cells. used is the bytes per cell it took (no longer
// a size hint, since each page's buffer is sized exactly).
//
// A page's values are placed one of two ways, chosen per page from the
// pointers the decoder returned (never from chunk metadata, so a chunk whose
// dictionary falls back to plain mid-way needs no special case):
//
//   - Contiguous: a PLAIN data page lays its values out back to back, each
//     behind a 4-byte length, and the decoder returns sub-slices of that one
//     region. When every value starts exactly 4 bytes after the previous one
//     ends, the whole span is copied with one memmove into a buffer made for
//     it and the cells point into the copy (the prefixes ride along, 4 bytes a
//     value). No memmove call per value.
//   - Scattered (dictionary pages, whose values are slices of the dictionary):
//     the lengths are summed, one buffer of exactly that size is made, and the
//     values are copied into it.
//
// Either way cells point into memory allocated for the batch, never into a
// page buffer (see internal/frame/ownership.go), and nothing is grown and
// recopied as the earlier append-per-value version did.
//
// What this bought is small, and the reason is worth keeping. The earlier
// profile put 100 of 220 ms of the email column in memmove and 70 in
// mallocgc; with the copy and the allocation made as above those lines move,
// but the scan does not get faster, because that time was the first touch of
// freshly mapped heap (page faults and madvise on darwin, then GC marking of
// the cells), which is paid by whichever line writes the bytes first. Measured
// with GOMAXPROCS=1 on the 5M-row lake, medians of reps 4 to 15: region 99 ms
// before and 96 after, email 143 before and after, and with GOGC=off both
// are 93 ms. The lake's string columns are all PLAIN (no dictionary pages),
// so a dictionary-specific path (copy each distinct entry once and share it
// between cells) was tried on dictionary pages and was slower in an
// in-memory benchmark (15.2 vs 11.4 ms per 1M cells): the cells then point at
// a few small shared objects and GC marking got dearer. Not kept.
func readStringBatch(cr *file.ByteArrayColumnChunkReader, n int, maxDef int16, sc *strScratchBufs, _ int) (strBatch, int, error) {
	if cap(sc.vals) < n {
		sc.vals = make([]parquet.ByteArray, n)
		sc.defs = make([]int16, n)
	}
	vals, defs := sc.vals[:n], sc.defs[:n]
	var defArg []int16
	if maxDef > 0 {
		defArg = defs
	}
	cells := make([]string, n)
	var nulls []uint64
	copied := 0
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
		pv := vals[:nv]
		// span is the page's copied bytes when its values are contiguous, and
		// first the address of the first value in the page buffer.
		var cbuf []byte
		var span unsafe.Pointer
		var first uintptr
		if contig, size := contiguousSpan(pv); contig {
			strContigPages.Add(1)
			if size > 0 {
				buf := make([]byte, size)
				copy(buf, unsafe.Slice(unsafe.SliceData(pv[0]), size))
				span = unsafe.Pointer(unsafe.SliceData(buf))
				first = uintptr(unsafe.Pointer(unsafe.SliceData(pv[0])))
				copied += size
			}
		} else {
			strScatteredPages.Add(1)
			sum := 0
			for _, v := range pv {
				sum += len(v)
			}
			cbuf = make([]byte, sum)
			copied += sum
		}
		vi := 0
		for r := done; r < done+int(total); r++ {
			if maxDef > 0 && defs[r] < maxDef {
				if nulls == nil {
					nulls = make([]uint64, (n+63)/64)
				}
				nulls[r>>6] |= 1 << (uint(r) & 63)
				continue
			}
			v := pv[vi]
			vi++
			if len(v) == 0 {
				continue
			}
			if span != nil {
				off := uintptr(unsafe.Pointer(unsafe.SliceData(v))) - first
				cells[r] = unsafe.String((*byte)(unsafe.Add(span, off)), len(v))
			} else {
				n := copy(cbuf, v)
				cells[r] = unsafe.String(&cbuf[0], n)
				cbuf = cbuf[n:]
			}
		}
		if vi != nv {
			return strBatch{}, 0, fmt.Errorf("decoded %d values for %d non-null cells", nv, vi)
		}
		done += int(total)
	}
	return strBatch{cells: cells, nulls: nulls}, (copied)/n + 1, nil
}

// contiguousSpan reports whether the values are consecutive sub-slices of one
// PLAIN page (each starts 4 bytes after the previous ends) and, if so, the
// bytes from the first value's start to the last value's end. It stops at the
// first value that breaks the chain, which for a dictionary page is at once.
func contiguousSpan(vs []parquet.ByteArray) (bool, int) {
	if len(vs) == 0 {
		return true, 0
	}
	p := uintptr(unsafe.Pointer(unsafe.SliceData(vs[0])))
	if p == 0 {
		return false, 0
	}
	start := p
	for i, v := range vs {
		if uintptr(unsafe.Pointer(unsafe.SliceData(v))) != p {
			return false, 0
		}
		p += uintptr(len(v))
		if i+1 < len(vs) {
			p += 4
		}
	}
	return true, int(p - start)
}
