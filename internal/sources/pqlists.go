package sources

// list<string> columns, decoded straight into the frame's storage.
//
// arrow-go reads a repeated Parquet column through a list reader that builds
// an Arrow BinaryBuilder for the elements, an offsets buffer and a validity
// bitmap, and the engine then walked the Arrow array to build a second slice
// of string headers and appended it, cell by cell, into the frame's list
// column. On the explode_agg shape (five tags a row, 25M elements) that was
// the largest single cost of the read and most of its garbage.
//
// This reads the column chunk with the typed chunk reader instead, the way
// pqstrings.go reads a flat string column: the definition and repetition
// levels say where each row's elements start, the element bytes are copied
// once into a buffer sized from the previous batch, and the cells handed to
// the frame are views of that buffer. The list's offsets and its null bitmaps
// are built in the same pass, so the batch is an AdoptList over finished
// storage with nothing converted afterwards.
//
// Only the plain three-level shape qualifies (an optional or required list of
// an optional or required string, a top-level column). Anything else keeps the
// Arrow path, which is what the equality tests compare against.

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	pqschema "github.com/apache/arrow-go/v18/parquet/schema"
)

// directLists switches the direct list<string> decode; the Arrow path remains
// for comparison.
var directLists = os.Getenv("ARTIO_PQ_DIRECT_LISTS") != "0"

// directListBatches counts the batches decoded this way, for the test that
// proves the path is taken.
var directListBatches atomic.Int64

// listShape is how a list<string> leaf's levels read.
type listShape struct {
	optList  bool // a null list is possible (definition level 0)
	optElem  bool // a null element is possible
	maxDef   int16
	emptyDef int16 // the definition level of an empty list: below it the list is null, above it an element exists
}

// listStringChunk reports whether a leaf is the element of a plain
// list<string> that streamLists can read.
func listStringChunk(rdr *file.Reader, leaf int) (listShape, bool) {
	col := rdr.MetaData().Schema.Column(leaf)
	if col.PhysicalType() != parquet.Types.ByteArray || col.MaxRepetitionLevel() != 1 {
		return listShape{}, false
	}
	elem := col.SchemaNode()
	rep := elem.Parent()
	if rep == nil || rep.RepetitionType() != parquet.Repetitions.Repeated {
		return listShape{}, false
	}
	list := rep.Parent()
	if list == nil || list.RepetitionType() == parquet.Repetitions.Repeated {
		return listShape{}, false
	}
	if g, ok := list.(*pqschema.GroupNode); !ok || g.NumFields() != 1 {
		return listShape{}, false
	}
	if p := list.Parent(); p == nil || p.Parent() != nil {
		return listShape{}, false // nested under another group or list
	}
	if elem.RepetitionType() == parquet.Repetitions.Repeated {
		return listShape{}, false
	}
	sh := listShape{
		optList: list.RepetitionType() == parquet.Repetitions.Optional,
		optElem: elem.RepetitionType() == parquet.Repetitions.Optional,
		maxDef:  col.MaxDefinitionLevel(),
	}
	if sh.optList {
		sh.emptyDef = 1
	}
	want := sh.emptyDef + 1
	if sh.optElem {
		want++ // the element's own level, set only when it is not null
	}
	if sh.maxDef != want {
		return listShape{}, false
	}
	return sh, true
}

// listBuilder accumulates one batch of n rows.
type listBuilder struct {
	sh      listShape
	n       int
	rows    int
	offs    []int32  // n+1 boundaries into the elements
	nulls   []uint64 // outer null bitmap, nil until a list is null
	elemEnd []int    // elemEnd[i] is the end in buf of element i; element 0 starts at 0
	elemNul []uint64 // element null bitmap, nil until an element is null
	buf     []byte
}

func (b *listBuilder) setNull(r int) {
	if b.nulls == nil {
		b.nulls = make([]uint64, (b.n+63)/64)
	}
	b.nulls[r>>6] |= 1 << (uint(r) & 63)
}

// consume reads levels until the batch is full and the next level starts a new
// row, returning how many levels it took and how many of the values; stopped
// is true when it left some for the next batch.
func (b *listBuilder) consume(defs, reps []int16, vals []parquet.ByteArray) (took, usedVals int, stopped bool) {
	vi := 0
	for j := range defs {
		d := defs[j]
		if reps[j] == 0 {
			if b.rows == b.n {
				return j, vi, true
			}
			b.offs[b.rows] = int32(len(b.elemEnd)) // #nosec G115 -- len(elemEnd) stays below MaxInt32: streamLists refuses the batch once it reaches MaxInt32-blockLevels, and one consume adds at most blockLevels elements
			b.rows++
			if d < b.sh.emptyDef {
				b.setNull(b.rows - 1)
				continue
			}
		}
		if d <= b.sh.emptyDef {
			continue // an empty list: no element
		}
		if d == b.sh.maxDef {
			b.buf = append(b.buf, vals[vi]...)
			vi++
		} else {
			e := len(b.elemEnd)
			if b.elemNul == nil {
				b.elemNul = make([]uint64, 0, 4)
			}
			for len(b.elemNul) <= e>>6 {
				b.elemNul = append(b.elemNul, 0)
			}
			b.elemNul[e>>6] |= 1 << (uint(e) & 63)
		}
		b.elemEnd = append(b.elemEnd, len(b.buf))
	}
	return len(defs), vi, false
}

// finish finishes the batch: the list column's boundaries and nulls and
// the element cells (views of the batch's buffer).
func (b *listBuilder) finish() strBatch {
	b.offs[b.n] = int32(len(b.elemEnd)) // #nosec G115 -- len(elemEnd) stays below MaxInt32: streamLists refuses the batch once it reaches MaxInt32-blockLevels, and one consume adds at most blockLevels elements
	k := len(b.elemEnd)
	cells := make([]string, k)
	if len(b.buf) > 0 {
		base := unsafe.Pointer(unsafe.SliceData(b.buf))
		start := 0
		for i, end := range b.elemEnd {
			if end > start {
				cells[i] = unsafe.String((*byte)(unsafe.Add(base, start)), end-start)
			}
			start = end
		}
	}
	if b.elemNul != nil {
		for len(b.elemNul) < (k+63)/64 {
			b.elemNul = append(b.elemNul, 0)
		}
	}
	return strBatch{offsets: b.offs, nulls: b.nulls, elems: cells, elemNulls: b.elemNul, isList: true}
}

// streamLists decodes one list<string> column chunk, one batch per segment of
// rows (see segmentRanges), and sends them in order, like streamStrings. The
// channel is closed at the end.
func streamLists(ctx context.Context, rgr *file.RowGroupReader, leaf int, sh listShape, segs []rowRange, out chan<- strBatch) {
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
	// bytes per element and elements per row, from the chunk's metadata, to
	// size the first batch's buffers.
	hint, perRow := 8, 4
	if rows := rgr.NumRows(); rows > 0 {
		if cm, err := rgr.MetaData().ColumnChunk(leaf); err == nil && cm.NumValues() > 0 {
			hint = int(cm.TotalUncompressedSize()/cm.NumValues()) + 1
			perRow = int(cm.NumValues()/rows) + 1
		}
	}

	const blockLevels = 1 << 16
	defs := make([]int16, blockLevels)
	reps := make([]int16, blockLevels)
	vals := make([]parquet.ByteArray, blockLevels)
	// What a batch left over: the levels, and their values copied out of the
	// page they came from, that belong to the next batch's first rows.
	var cDefs, cReps []int16
	var cVals []parquet.ByteArray
	var cBuf []byte
	stash := func(d, r []int16, v []parquet.ByteArray) {
		cDefs = append(cDefs[:0], d...)
		cReps = append(cReps[:0], r...)
		cBuf = cBuf[:0]
		for _, x := range v {
			cBuf = append(cBuf, x...)
		}
		cVals = cVals[:0]
		off := 0
		for _, x := range v {
			cVals = append(cVals, parquet.ByteArray(cBuf[off:off+len(x)]))
			off += len(x)
		}
	}

	pos := int64(0)
	for _, sg := range segs {
		if sg.start != pos {
			// A seek lands on a row boundary: what the last batch left over
			// belongs to rows that are not wanted.
			cDefs, cReps, cVals, cBuf = cDefs[:0], cReps[:0], cVals[:0], cBuf[:0]
			if err := cr.SeekToRow(sg.start); err != nil {
				send(strBatch{err: err})
				return
			}
		}
		pos = sg.end()
		n := int(sg.n)
		b := &listBuilder{sh: sh, n: n, offs: make([]int32, n+1)}
		// Sized from the last batch, but never by an estimate that a column of
		// very long lists could turn into gigabytes: append grows what is short.
		b.buf = make([]byte, 0, min(n*perRow*hint+n, 64<<20))
		b.elemEnd = make([]int, 0, min(n*perRow, 4<<20))
		finished := false
		if len(cDefs) > 0 {
			// consume reads the carry while stash would rewrite it: work on copies
			d := append([]int16(nil), cDefs...)
			r := append([]int16(nil), cReps...)
			bufCopy := append([]byte(nil), cBuf...)
			v := make([]parquet.ByteArray, len(cVals))
			off := 0
			for i := range v {
				ln := len(cVals[i])
				v[i] = parquet.ByteArray(bufCopy[off : off+ln])
				off += ln
			}
			cDefs, cReps, cVals, cBuf = cDefs[:0], cReps[:0], cVals[:0], cBuf[:0]
			took, used, stopped := b.consume(d, r, v)
			if stopped {
				stash(d[took:], r[took:], v[used:])
				finished = true
			}
		}
		for !finished {
			total, nv, err := cr.ReadBatchInPage(blockLevels, vals, defs, reps)
			if err != nil {
				send(strBatch{err: err})
				return
			}
			if total == 0 {
				if err := cr.Err(); err != nil {
					send(strBatch{err: err})
					return
				}
				break // the chunk is over: the last row is complete
			}
			took, used, stopped := b.consume(defs[:total], reps[:total], vals[:nv])
			if stopped {
				stash(defs[took:total], reps[took:total], vals[used:nv])
				finished = true
			}
			if len(b.elemEnd) >= math.MaxInt32-blockLevels {
				send(strBatch{err: fmt.Errorf("a batch of %d rows holds more list elements than a column can address", n)})
				return
			}
		}
		if b.rows != n {
			send(strBatch{err: fmt.Errorf("column chunk ended after %d of %d rows", b.rows, n)})
			return
		}
		sb := b.finish()
		directListBatches.Add(1)
		if ne := len(b.elemEnd); ne > 0 {
			perRow = max(ne/n, 1)
			hint = max(len(b.buf)/ne, 1)
		}
		if !send(sb) {
			return
		}
	}
}
