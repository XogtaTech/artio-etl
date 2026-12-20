package frame

import (
	"math"

	"github.com/xogtatech/artio-etl/internal/decimal"
)

// AppendFrame appends every row of src to f, column by column and in bulk
// where the storage allows: a uniform scalar column of the same kind is one
// slice append of its cells and a walk of its null bitmap, which is what
// lets a spilled batch or a streamed one join a buffer without a call per
// cell. Anything else takes the cell-at-a-time path.
func (f *Frame) AppendFrame(src *Frame) {
	for c, col := range f.cols {
		col.AppendColumn(src.cols[c])
	}
	if len(f.cols) == 0 {
		f.n += src.NumRows()
	}
}

// AppendColumn appends every cell of src to c.
func (c *Column) AppendColumn(src *Column) {
	n := src.n
	if n == 0 {
		return
	}
	bulk := c.kinds == nil && src.kinds == nil && src.hi == nil && c.kind == src.kind && c.scale == src.scale &&
		c.children == nil && c.child == nil
	if bulk {
		var null func(i int) bool
		if len(src.nulls) > 0 {
			nulls := src.nulls
			null = func(i int) bool {
				w := i >> 6
				return w < len(nulls) && nulls[w]&(1<<(uint(i)&63)) != 0
			}
		}
		switch {
		case c.kind == KindString && len(src.text) == n:
			c.AppendText(src.text, null)
			return
		case c.kind != KindString && len(src.fixed) == n:
			c.AppendFixed(src.fixed, null)
			return
		}
	}
	for i := 0; i < n; i++ {
		c.AppendFrom(src, i)
	}
}

// Slice returns a frame over rows [lo, hi) of f that shares f's storage.
//
// This is how a materialised frame is streamed: a source that already holds
// its rows hands them on a batch at a time without copying a cell. The
// returned columns are views in the sense View describes — capacities are
// clipped so an append to either side allocates rather than writing into the
// other's storage — and the null bitmap is copied, since a slice that starts
// inside a word cannot share it. A widened or nested column is copied, cell
// by cell, because it has no flat storage to window.
func (f *Frame) Slice(lo, hi int) *Frame {
	if lo < 0 || hi < lo || hi > f.NumRows() {
		panic("frame: Slice bounds out of range")
	}
	out := &Frame{Fields: f.Fields, n: hi - lo}
	out.cols = make([]*Column, len(f.cols))
	for i, c := range f.cols {
		out.cols[i] = c.slice(lo, hi)
	}
	return out
}

func (c *Column) slice(lo, hi int) *Column {
	n := hi - lo
	if c.kind == KindList && c.kinds == nil && c.child != nil && len(c.offsets) >= hi+1 {
		// A window of a list column is its boundaries for those rows over the
		// same element column: cell i is child[offsets[i]:offsets[i+1]] whatever
		// the first boundary is, so no element is copied.
		v := &Column{kind: KindList, n: n, offsets: c.offsets[lo : hi+1 : hi+1], child: c.child, elem: c.elem}
		if len(c.nulls) > lo>>6 {
			v.nulls = make([]uint64, (n+63)/64)
			for i := 0; i < n; i++ {
				if c.IsNull(lo + i) {
					v.nulls[i>>6] |= 1 << (uint(i) & 63)
				}
			}
			v.trimNulls()
		}
		return v
	}
	flat := c.kinds == nil && c.child == nil && c.children == nil
	if flat && c.kind == KindString && len(c.text) < hi {
		flat = false
	}
	if flat && c.kind != KindString && len(c.fixed) < hi {
		flat = false
	}
	if flat && c.hi != nil && len(c.hi) < hi {
		flat = false
	}
	if !flat {
		out := NewColumnFor(c.field(), n)
		for i := lo; i < hi; i++ {
			out.AppendFrom(c, i)
		}
		return out
	}
	v := &Column{kind: c.kind, scale: c.scale, prec: c.prec, n: n}
	if c.kind == KindString {
		v.text = c.text[lo:hi:hi]
	} else {
		v.fixed = c.fixed[lo:hi:hi]
		if c.hi != nil {
			v.hi = c.hi[lo:hi:hi]
		}
	}
	if len(c.nulls) > lo>>6 {
		words := (n + 63) / 64
		v.nulls = make([]uint64, words)
		for i := 0; i < n; i++ {
			if c.IsNull(lo + i) {
				v.nulls[i>>6] |= 1 << (uint(i) & 63)
			}
		}
		v.trimNulls()
	}
	return v
}

// field reconstructs a Field that NewColumnFor accepts for a column of this
// shape, for the paths that must copy rather than window.
func (c *Column) field() Field {
	f := Field{Kind: c.kind, Elem: c.elem, Child: c.sfields, scale: c.scale, precision: c.prec}
	if c.kind == KindDecimal && f.precision == 0 {
		f.precision = decimal.MaxPrecision
	}
	if c.kind == KindMap && c.elem != nil {
		f.Elem = &Field{Kind: KindStruct, Child: c.sfields}
	}
	return f
}

// NewFromColumns assembles a frame from columns that already exist, which is
// how a projection passes an untransformed column through without copying a
// cell: the column is shared, as View shares it, and only the schema is new.
// Every column must hold the same number of cells.
func NewFromColumns(fields []Field, cols []*Column) *Frame {
	if len(fields) != len(cols) {
		panic("frame: NewFromColumns needs one column per field")
	}
	f := &Frame{Fields: fields, cols: cols}
	for _, c := range cols[1:] {
		if c.Len() != cols[0].Len() {
			panic("frame: NewFromColumns columns hold different numbers of cells")
		}
	}
	return f
}

// UnpackFloat is the inverse of PackFloat, for a reader working on a float
// column's array directly.
func UnpackFloat(p int64) float64 { return math.Float64frombits(uint64(p)) } // #nosec G115 -- p is a float packed by PackFloat; the bits are reinterpreted unchanged

// bulkFill fills an empty flat column from the same column of every batch, the
// copies spread over workers: the batches land at known offsets, so they need
// no order, and a 50M-row column is 400 MB of memmove and first-touch page
// faults that one goroutine did serially. It reports false, leaving c
// untouched, for anything but an empty, uniform, flat column whose sources are
// the same.
func (c *Column) bulkFill(srcs []*Column, total, workers int, spread func(n int, fn func(i int))) bool {
	if c.n != 0 || c.kinds != nil || c.children != nil || c.child != nil || len(c.nulls) != 0 {
		return false
	}
	text := c.kind == KindString
	for _, s := range srcs {
		if s.n == 0 {
			continue
		}
		if s.kinds != nil || s.hi != nil || s.kind != c.kind || s.scale != c.scale || s.children != nil || s.child != nil {
			return false
		}
		if text && len(s.text) != s.n || !text && len(s.fixed) != s.n {
			return false
		}
	}
	offs := make([]int, len(srcs))
	at := 0
	for i, s := range srcs {
		offs[i] = at
		at += s.n
	}
	if at != total {
		return false
	}
	// NewSized already reserved the room, zeroed and untouched.
	if text {
		if cap(c.text) >= total && len(c.text) == 0 {
			c.text = c.text[:total]
		} else {
			c.text = make([]string, total)
		}
	} else {
		if cap(c.fixed) >= total && len(c.fixed) == 0 {
			c.fixed = c.fixed[:total]
		} else {
			c.fixed = make([]int64, total)
		}
	}
	spread(len(srcs), func(i int) {
		s := srcs[i]
		if text {
			copy(c.text[offs[i]:], s.text)
		} else {
			copy(c.fixed[offs[i]:], s.fixed)
		}
	})
	c.n = total
	for i, s := range srcs {
		if len(s.nulls) == 0 {
			continue
		}
		for j := 0; j < s.n; j++ {
			w := j >> 6
			if w < len(s.nulls) && s.nulls[w]&(1<<(uint(j)&63)) != 0 {
				c.markNull(offs[i] + j)
				if text {
					c.text[offs[i]+j] = ""
				} else {
					c.fixed[offs[i]+j] = 0
				}
			}
		}
	}
	return true
}
