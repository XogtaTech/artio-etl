package sources

// Late materialisation: the columns no filter reads are decoded only for the
// rows the filters keep.
//
// A scan with pushed filters used to decode every projected column of every
// batch, convert it, and only then find out the filters kept a handful of the
// rows. Here the columns the filters read (and any the late path cannot take)
// are decoded first, the engine's own predicates select the surviving rows of
// the batch, and each remaining column is then read from its chunk for those
// rows alone: a batch that keeps nothing costs those columns a skip, a batch
// that keeps long runs reads the runs and skips the gaps, and a batch that
// keeps scattered rows decodes whole and is compacted, because a skip call
// per few rows costs more than the rows it saves.
//
// Each late column has one goroutine over its chunk, because a chunk reader is
// sequential. It serves the batches in order, waiting for each batch's
// selection, and carries a pending skip across batches so rows nobody wanted
// are skipped in one call. Columns qualify when they are flat (no lists) and
// are int64, float64, timestamp[us] or string; anything else is decoded with
// the filter columns.

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// lateBatches counts the batches read this way, for the test that proves the
// path is taken.
var lateBatches atomic.Int64

type lateKind int

const (
	lateString lateKind = iota + 1
	lateInt
	lateFloat
)

// lateKindOf says how a projected field's leaf can be read late, or 0.
func lateKindOf(rdr *file.Reader, leaf int, want arrow.DataType, f frame.Field) lateKind {
	col := rdr.MetaData().Schema.Column(leaf)
	if col.MaxRepetitionLevel() != 0 || col.MaxDefinitionLevel() > 1 {
		return 0
	}
	switch {
	case f.Kind == frame.KindString && arrow.TypeEqual(want, arrow.BinaryTypes.String) && col.PhysicalType() == parquet.Types.ByteArray:
		return lateString
	case f.Kind == frame.KindInt && arrow.TypeEqual(want, arrow.PrimitiveTypes.Int64) && col.PhysicalType() == parquet.Types.Int64:
		return lateInt
	case f.Kind == frame.KindFloat && arrow.TypeEqual(want, arrow.PrimitiveTypes.Float64) && col.PhysicalType() == parquet.Types.Double:
		return lateFloat
	case f.Kind == frame.KindTimestamp && col.PhysicalType() == parquet.Types.Int64:
		if tt, ok := want.(*arrow.TimestampType); ok && tt.Unit == arrow.Microsecond {
			return lateInt
		}
	}
	return 0
}

// lateBatch is one batch as the late columns see it.
type lateBatch struct {
	n     int
	start int64         // the batch's first row in the row group
	ready chan struct{} // closed once sel is set
	sel   []int32
	out   []chan lateRes // one per late column, capacity 1
}

type lateRes struct {
	col *frame.Column
	err error
}

type lateColumn struct {
	pos   int // projected field position
	leaf  int
	kind  lateKind
	queue chan *lateBatch
}

// serveLate reads one late column for the batches of its queue, in order.
func serveLate(ctx context.Context, rgr *file.RowGroupReader, pages func(leaf int) []int64, j int, lc lateColumn, field frame.Field) {
	var (
		failed error
		reader *lateReader
	)
	fail := func(lb *lateBatch, err error) {
		failed = err
		lb.out[j] <- lateRes{err: err}
	}
	for lb := range lc.queue {
		select {
		case <-lb.ready:
		case <-ctx.Done():
			lb.out[j] <- lateRes{err: ctx.Err()}
			continue
		}
		if failed != nil {
			lb.out[j] <- lateRes{err: failed}
			continue
		}
		if len(lb.sel) == 0 {
			// Nothing to read: the rows are skipped when the next read needs
			// to be somewhere else, by a seek if that crosses a page.
			lb.out[j] <- lateRes{}
			continue
		}
		if reader == nil {
			var err error
			if reader, err = openLate(rgr, pages, lc); err != nil {
				fail(lb, err)
				continue
			}
			defer reader.close()
		}
		col, err := reader.read(lb.sel, lb.start, lb.n, field)
		if err != nil {
			fail(lb, err)
			continue
		}
		lb.out[j] <- lateRes{col: col}
	}
}

type lateReader struct {
	kind   lateKind
	cc     file.ColumnChunkReader
	maxDef int16
	hint   int
	// The decode scratch (defs, the typed value buffers, full) is taken from
	// a pool for the duration of one read and given back after it, so a
	// reader waiting for its next batch holds none: with every unit of a
	// 48-thread scan alive at once, the idle readers' scratch was about a
	// gigabyte at 50M rows (fourteenth round).
	*lateScratch
	// pos is the row of the chunk the next read begins at; pages holds the
	// first row of each of the chunk's pages (nil without an offset index).
	pos   int64
	pages []int64
}

// lateScratch is what a read decodes through. full is the accumulator a
// scattered selection decodes its whole batch into, so what the column keeps
// is the selected rows' bytes alone (compact copies them out); before this
// the cells pointed into the whole batch's buffer, and a batch that kept a
// fifth of its rows held every byte of every late string column until the
// rows were gone.
type lateScratch struct {
	defs  []int16
	bvals []parquet.ByteArray
	full  acc
}

var lateScratchPool = sync.Pool{New: func() any { return &lateScratch{} }}

// release gives the scratch back, or in an ownership-check build poisons it
// (frame.ReleaseScratch) and lets it go: a column that still pointed into
// full.buf (compact copies, so none does) would read 0xA5 bytes.
func (sc *lateScratch) release() {
	keep := frame.ReleaseScratch(sc.defs[:cap(sc.defs)])
	keep = frame.ReleaseScratchRefs(sc.bvals[:cap(sc.bvals)]) && keep
	keep = frame.ReleaseScratch(sc.full.fixed[:cap(sc.full.fixed)]) && keep
	keep = frame.ReleaseScratch(sc.full.buf[:cap(sc.full.buf)]) && keep
	keep = frame.ReleaseScratch(sc.full.offs[:cap(sc.full.offs)]) && keep
	if keep {
		lateScratchPool.Put(sc)
	}
}

func openLate(rgr *file.RowGroupReader, pages func(leaf int) []int64, lc lateColumn) (*lateReader, error) {
	cc, err := rgr.Column(lc.leaf)
	if err != nil {
		return nil, err
	}
	l := &lateReader{kind: lc.kind, cc: cc, maxDef: cc.Descriptor().MaxDefinitionLevel(), hint: 16, pages: pages(lc.leaf)}
	if cm, err := rgr.MetaData().ColumnChunk(lc.leaf); err == nil && cm.NumValues() > 0 {
		l.hint = int(cm.TotalUncompressedSize()/cm.NumValues()) + 1
	}
	return l, nil
}

func (l *lateReader) close() {
	if c, ok := l.cc.(io.Closer); ok {
		c.Close()
	}
}

// skipTo moves the reader to a row of the chunk at or after pos. Within a page
// the rows are decoded and discarded; to a row in another page the reader
// seeks, so the pages in between are neither read nor decompressed.
func (l *lateReader) skipTo(row int64) error {
	if row <= l.pos {
		return nil
	}
	if l.pages != nil && !samePage(l.pages, l.pos, row) {
		if err := l.cc.SeekToRow(row); err != nil {
			return err
		}
		l.pos = row
		return nil
	}
	var err error
	n := row - l.pos
	switch c := l.cc.(type) {
	case *file.Int64ColumnChunkReader:
		_, err = c.Skip(n)
	case *file.Float64ColumnChunkReader:
		_, err = c.Skip(n)
	case *file.ByteArrayColumnChunkReader:
		_, err = c.Skip(n)
	default:
		err = fmt.Errorf("late column of an unexpected chunk type %T", c)
	}
	l.pos = row
	return err
}

// acc accumulates the output rows of one batch.
type acc struct {
	n     int
	fixed []int64
	buf   []byte
	offs  []int // string cells: offs[o+1] is the end of output row o
	nulls []uint64
}

func (a *acc) markNull(o int) {
	if a.nulls == nil {
		a.nulls = make([]uint64, (a.n+63)/64)
	}
	a.nulls[o>>6] |= 1 << (uint(o) & 63)
}

// read returns the column for the selected rows of the batch of n rows that
// begins at row start of the chunk, first moving to the batch's first needed
// row.
func (l *lateReader) read(sel []int32, start int64, n int, field frame.Field) (*frame.Column, error) {
	l.lateScratch = lateScratchPool.Get().(*lateScratch)
	defer func() {
		sc := l.lateScratch
		l.lateScratch = nil
		sc.release()
	}()
	runs := 1
	for i := 1; i < len(sel); i++ {
		if sel[i] != sel[i-1]+1 {
			runs++
		}
	}
	if runs*64 > n {
		// Scattered: decode the whole batch, keep the selected rows.
		if err := l.skipTo(start); err != nil {
			return nil, err
		}
		full := &l.full
		l.prepareScratch(full, n)
		if err := l.rows(full, 0, n); err != nil {
			return nil, err
		}
		l.pos = start + int64(n)
		return l.compact(full, sel, field), nil
	}
	a := &acc{n: len(sel)}
	l.prepare(a, len(sel))
	o := 0
	for i := 0; i < len(sel); {
		first := int(sel[i])
		j := i
		for j+1 < len(sel) && sel[j+1] == sel[j]+1 {
			j++
		}
		k := j - i + 1
		if err := l.skipTo(start + int64(first)); err != nil {
			return nil, err
		}
		if err := l.rows(a, o, k); err != nil {
			return nil, err
		}
		l.pos += int64(k)
		o += k
		i = j + 1
	}
	return l.finish(a, field), nil
}

// prepareScratch is prepare over storage kept between batches: nothing a
// previous batch's column still refers to is here, because compact copies.
func (l *lateReader) prepareScratch(a *acc, rows int) {
	a.n = rows
	a.nulls = nil
	if l.kind == lateString {
		if cap(a.offs) < rows+1 {
			a.offs = make([]int, rows+1)
		}
		a.offs = a.offs[:rows+1]
		a.offs[0] = 0
		want := rows*l.hint + rows/2
		if cap(a.buf) < want {
			a.buf = make([]byte, 0, want)
		}
		a.buf = a.buf[:0]
		return
	}
	if cap(a.fixed) < rows {
		a.fixed = make([]int64, rows)
	}
	a.fixed = a.fixed[:rows]
}

func (l *lateReader) prepare(a *acc, rows int) {
	if l.kind == lateString {
		a.offs = make([]int, rows+1)
		a.buf = make([]byte, 0, rows*l.hint+rows/2)
	} else {
		a.fixed = make([]int64, rows)
	}
}

// rows decodes k consecutive rows of the chunk into output rows o.. of a.
func (l *lateReader) rows(a *acc, o, k int) error {
	if cap(l.defs) < k {
		l.defs = make([]int16, k)
	}
	defs := l.defs[:k]
	var defArg []int16
	for done := 0; done < k; {
		if l.maxDef > 0 {
			defArg = defs[done:]
		}
		var total int64
		var nv int
		var err error
		want := int64(k - done)
		switch c := l.cc.(type) {
		case *file.Int64ColumnChunkReader:
			// Straight into the cells: the values arrive dense, and move
			// only where the read holds a null.
			seg := a.fixed[o+done : o+k]
			total, nv, err = c.ReadBatchInPage(want, seg, defArg, nil)
			if err == nil {
				l.spread(a, seg[:total], defs[done:], nv, o+done)
			}
		case *file.Float64ColumnChunkReader:
			seg := a.fixed[o+done : o+k]
			fv := unsafe.Slice((*float64)(unsafe.Pointer(unsafe.SliceData(seg))), len(seg))
			total, nv, err = c.ReadBatchInPage(want, fv, defArg, nil)
			if err == nil {
				l.spread(a, seg[:total], defs[done:], nv, o+done)
			}
		case *file.ByteArrayColumnChunkReader:
			if cap(l.bvals) < k {
				l.bvals = make([]parquet.ByteArray, k)
			}
			total, nv, err = c.ReadBatchInPage(want, l.bvals[:k], defArg, nil)
			if err == nil {
				vi := 0
				for r := 0; r < int(total); r++ {
					if l.maxDef > 0 && defs[done+r] < l.maxDef {
						a.markNull(o + done + r)
					} else {
						a.buf = append(a.buf, l.bvals[vi]...)
						vi++
					}
					a.offs[o+done+r+1] = len(a.buf)
				}
			}
		default:
			err = fmt.Errorf("late column of an unexpected chunk type %T", c)
		}
		if err != nil {
			return err
		}
		if total == 0 {
			if e := l.cc.Err(); e != nil {
				return e
			}
			return fmt.Errorf("column chunk ended after %d of %d rows", done, k)
		}
		done += int(total)
	}
	return nil
}

// spread moves the nv values a read left dense at the front of seg to the
// cells whose definition level says they hold one, from the back so no value
// is overwritten before it is moved, and marks the others null. seg[0] is
// output row at.
func (l *lateReader) spread(a *acc, seg []int64, defs []int16, nv, at int) {
	if l.maxDef == 0 || nv == len(seg) {
		return
	}
	vi := nv - 1
	for r := len(seg) - 1; r >= 0; r-- {
		if defs[r] < l.maxDef {
			a.markNull(at + r)
			seg[r] = 0
		} else {
			seg[r] = seg[vi]
			vi--
		}
	}
}

// finish turns a compact accumulator into the frame's column.
func (l *lateReader) finish(a *acc, field frame.Field) *frame.Column {
	if l.kind != lateString {
		return frame.AdoptFixed(field, a.fixed, a.nulls)
	}
	cells := make([]string, a.n)
	if len(a.buf) > 0 {
		base := unsafe.Pointer(unsafe.SliceData(a.buf))
		for r := range cells {
			if ln := a.offs[r+1] - a.offs[r]; ln > 0 {
				cells[r] = unsafe.String((*byte)(unsafe.Add(base, a.offs[r])), ln)
			}
		}
	}
	return frame.AdoptText(field, cells, a.nulls)
}

// compact keeps the selected rows of a whole-batch accumulator.
func (l *lateReader) compact(full *acc, sel []int32, field frame.Field) *frame.Column {
	out := &acc{n: len(sel)}
	var nulls []uint64
	isNull := func(r int32) bool { return full.nulls != nil && full.nulls[r>>6]>>(uint(r)&63)&1 == 1 }
	if full.nulls != nil {
		nulls = make([]uint64, (len(sel)+63)/64)
	}
	if l.kind == lateString {
		// The selected rows' bytes, copied into storage of their own size:
		// full is the reader's scratch and is overwritten by the next batch.
		total := 0
		for _, r := range sel {
			total += full.offs[r+1] - full.offs[r]
		}
		buf := make([]byte, 0, total)
		cells := make([]string, len(sel))
		for i, r := range sel {
			if isNull(r) {
				nulls[i>>6] |= 1 << (uint(i) & 63)
				continue
			}
			if ln := full.offs[r+1] - full.offs[r]; ln > 0 {
				at := len(buf)
				buf = append(buf, full.buf[full.offs[r]:full.offs[r+1]]...)
				cells[i] = unsafe.String(&buf[at], ln)
			}
		}
		return frame.AdoptText(field, cells, nulls)
	}
	out.fixed = make([]int64, len(sel))
	for i, r := range sel {
		if isNull(r) {
			nulls[i>>6] |= 1 << (uint(i) & 63)
			continue
		}
		out.fixed[i] = full.fixed[r]
	}
	return frame.AdoptFixed(field, out.fixed, nulls)
}

// lateScanState is what the batches of one row group share: which projected
// fields are decoded with the filter columns, and the index the filters see
// over just those.
type lateScanState struct {
	late     []lateColumn
	eagerPos []int          // projected positions decoded eagerly, in order
	fields   []frame.Field  // their fields
	index    map[string]int // filter column names over the eager frame
}

func (s *fastScan) newLateState(late []lateColumn) *lateScanState {
	isLate := map[int]bool{}
	for _, l := range late {
		isLate[l.pos] = true
	}
	st := &lateScanState{late: late}
	at := map[int]int{}
	for i := range s.fields {
		if !isLate[i] {
			at[i] = len(st.eagerPos)
			st.eagerPos = append(st.eagerPos, i)
			st.fields = append(st.fields, s.fields[i])
		}
	}
	st.index = make(map[string]int, len(s.index))
	for name, pos := range s.index {
		if k, ok := at[pos]; ok {
			st.index[name] = k
		}
	}
	return st
}

// lateFrame converts a batch's eagerly decoded columns, selects the rows the
// filters keep, and joins the late columns' rows for them.
func (s *fastScan) lateFrame(ctx context.Context, st *lateScanState, rec arrow.RecordBatch, nrows int, order []int, strs map[int]strBatch, lb *lateBatch, base int64, keepLocal []int32) (*frame.Frame, error) {
	lateBatches.Add(1)
	cols, err := columnsFromRecord(rec, nrows, order, s.fields, strs)
	if err != nil {
		close(lb.ready)
		return nil, err
	}
	eager := make([]*frame.Column, len(st.eagerPos))
	for k, pos := range st.eagerPos {
		eager[k] = cols[pos]
	}
	var sel []int32
	// With the kept rows named by the caller, the filters' own columns are
	// late (leafColumns), so the selection is the kept rows and the filters
	// run over the assembled frame below. Otherwise the filters select over
	// the eagerly decoded columns here.
	filtersAfter := keepLocal != nil && s.keepRows != nil
	if filtersAfter {
		sel = keepLocal
	} else {
		ef := frame.NewFromColumns(st.fields, eager)
		var err error
		sel, err = predicate.SelectRows(ef, s.exprs, st.index)
		if err != nil {
			close(lb.ready)
			return nil, err
		}
		if keepLocal != nil {
			// Rows an earlier read named: the late columns are read for
			// the rows that pass both.
			sel = intersectSorted(sel, keepLocal)
		}
	}
	lb.sel = sel
	close(lb.ready)
	if len(sel) == 0 {
		return nil, nil
	}
	if len(sel) < lb.n && len(eager) > 0 {
		parts := make([][]frame.GatherPart, len(eager))
		for c := range parts {
			parts[c] = []frame.GatherPart{{Src: eager[c], Idx: sel}}
		}
		g := frame.Gather(st.fields, parts, 1)
		for k := range eager {
			eager[k] = g.Col(k)
		}
	}
	for k, pos := range st.eagerPos {
		cols[pos] = eager[k]
	}
	for j, l := range st.late {
		select {
		case r := <-lb.out[j]:
			if r.err != nil {
				return nil, fmt.Errorf("READ_FAILED: %v", r.err)
			}
			cols[l.pos] = r.col
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	var out *frame.Frame
	if !s.positions {
		out = frame.NewFromColumns(s.fields, cols)
	} else {
		ps := make([]int64, len(sel))
		for i, r := range sel {
			ps[i] = base + int64(r)
		}
		pc := frame.NewColumn(frame.KindInt, len(sel))
		pc.AppendFixed(ps, nil)
		fields := append(append([]frame.Field{}, s.fields...), frame.Field{Name: PositionField, Kind: frame.KindInt})
		out = frame.NewFromColumns(fields, append(cols, pc))
	}
	if filtersAfter && len(s.exprs) > 0 {
		return predicate.KeepRows(out, s.exprs, s.index)
	}
	return out, nil
}

// intersectSorted is the rows in both ascending lists.
func intersectSorted(a, b []int32) []int32 {
	out := make([]int32, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}
