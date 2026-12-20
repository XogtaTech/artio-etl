package frame

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/decimal"
)

// Column is one column's storage, and it is the answer to the measurement that
// `internal/memory` was reporting: `Value` is a tagged union carrying an int64,
// a float64, a bool, a string header and a `time.Time` all at once, so every
// cell of every column cost 80 bytes whatever it actually held.
//
// A column knows its type once, for all of its cells, so it does not have to
// store one per cell:
//
//   - int, float, bool, date and timestamp go in `fixed`, one int64 each.
//     Floats are their IEEE bits, bools are 0 or 1, and dates and timestamps
//     are microseconds since the Unix epoch.
//   - strings go in `text`, one string header each. Go strings are immutable
//     and shared by reference, so a header is 16 bytes and the bytes behind it
//     are not copied when a row is projected through a join.
//   - nulls go in a bitmap, one bit each, so an all-null column of ten million
//     rows is a megabyte rather than 800.
//
// That is 8 bytes for a fixed-width cell and 16 for a string, against 80 for
// both before. `TestAFixedWidthCellCostsEightBytes` pins the first number so a
// field added to `Value` cannot quietly undo this.
//
// Microseconds, not nanoseconds, is deliberate. Nanoseconds in an int64 only
// reach from 1678 to 2262, which excludes dates that turn up in real data (a
// zero date, a year-9999 sentinel), while microseconds cover the whole range
// `time.Time` can render. It is also the unit Parquet, Iceberg and Spark use
// for a timestamp, so it is the precision this engine could actually write out
// even when it held more.
//
// # Mixed kinds
//
// A `Value` carries its own Kind and every operator dispatches on it, so a
// column declared `bigint` that is handed a float must keep behaving as it did
// when each cell carried its own type — otherwise moving to columnar storage
// would silently change a join key or a rendered value. Rather than forbid it
// or pay a type tag per cell, a column that meets a value disagreeing with it
// widens: it allocates a per-cell kind array from that point on. Uniform
// columns, which is all of them in practice, never allocate it.
type Column struct {
	kind Kind
	// scale reads a KindDecimal column's fixed values; zero otherwise.
	scale int32
	// prec is a KindDecimal column's declared precision; zero otherwise.
	prec  int32
	n     int
	nulls []uint64
	fixed []int64
	text  []string
	// kinds is nil until a value arrives whose Kind differs from the column's.
	kinds []uint8
	// hi is nil until a decimal arrives whose unscaled value does not fit an
	// int64 — one wider than 18 digits. From then on it holds, per cell, the
	// high word a frame.Value carries in Hi (zero for every cell that fits),
	// so a decimal(38,s) column of ordinary amounts costs 8 bytes a cell like
	// any other and only a column that actually holds wide values pays 16.
	// A column with hi is not Uniform: every fast path that reads fixed alone
	// checks Uniform first, and so stays off a column it would misread.
	hi []int64
	// KindList only: offsets holds n+1 boundaries into child, so cell i is
	// child[offsets[i]:offsets[i+1]] — Arrow's layout, chosen so element nulls
	// live in the child's own bitmap and a list costs one int32 more per row
	// than the elements cost themselves. elem is the declared element type;
	// nil means the child has not been created yet.
	offsets []int32
	child   *Column
	elem    *Field
	// KindStruct: one child column per field, each exactly n cells.
	// KindMap: two children — keys then values — aligned entry for entry,
	// with offsets counting entries per cell like a list.
	children []*Column
	// The declared child fields of a struct or map column, so field lookup
	// by name survives without consulting the frame's schema.
	sfields []Field
}

// NewColumn builds an empty column of the given kind, with room for capacity
// cells.
//
// Cannot build a decimal column: a Kind is not a decimal's whole type, and a
// field with no precision is refused below. Use NewColumnFor with a field from
// DecimalField.
func NewColumn(kind Kind, capacity int) *Column {
	return NewColumnFor(Field{Kind: kind}, capacity)
}

// NewColumnFor builds an empty column for a field, which for a KindList also
// builds the child column its elements share.
func NewColumnFor(f Field, capacity int) *Column {
	c := &Column{kind: f.Kind, elem: f.Elem, scale: f.scale, prec: f.precision}
	if f.Kind == KindDecimal && f.precision == 0 {
		// The last net. A decimal field with no precision was not built by
		// DecimalField, which means it was rebuilt from a Kind somewhere and
		// lost its scale — and a decimal column at scale zero renders the
		// unscaled integer, silently, as a number a hundred times too large.
		// Failing here names the column and the moment; the alternative is a
		// wrong figure in a ledger.
		panic("frame: a decimal column needs a precision and scale — use DecimalField")
	}
	switch f.Kind {
	case KindList:
		if f.Elem == nil {
			panic("frame: a list column needs Field.Elem")
		}
		c.offsets = make([]int32, 1, capacity+1)
		c.child = NewColumnFor(*f.Elem, capacity*2)
		return c
	case KindStruct:
		if len(f.Child) == 0 {
			panic("frame: a struct column needs Field.Child")
		}
		c.sfields = append([]Field{}, f.Child...)
		for _, cf := range f.Child {
			c.children = append(c.children, NewColumnFor(cf, capacity))
		}
		return c
	case KindMap:
		if f.Elem == nil || len(f.Elem.Child) != 2 {
			panic("frame: a map column needs Field.Elem with key and value children")
		}
		c.elem = &Field{Kind: KindStruct, Child: f.Elem.Child}
		c.sfields = append([]Field{}, f.Elem.Child...)
		c.offsets = make([]int32, 1, capacity+1)
		for _, part := range f.Elem.Child {
			c.children = append(c.children, NewColumnFor(part, capacity*2))
		}
		return c
	}
	if capacity > 0 {
		if f.Kind == KindString {
			c.text = make([]string, 0, capacity)
		} else {
			c.fixed = make([]int64, 0, capacity)
		}
		c.nulls = make([]uint64, 0, (capacity+63)/64)
	}
	return c
}

// AppendMap appends one dictionary cell from parallel key and value slices;
// nil keys appends a null cell.
func (c *Column) AppendMap(keys, vals []Value) {
	c.markNull(c.n)
	if keys != nil {
		c.nulls[c.n>>6] &^= 1 << uint(c.n&63)
		for i, k := range keys {
			c.children[0].Append(k)
			c.children[1].Append(vals[i])
		}
	}
	c.offsets = append(c.offsets, int32(c.children[0].n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	c.n++
}

// StructFields are the declared child fields of a struct column.
func (c *Column) StructFields() []Field { return c.sfields }

// AppendStruct appends one record cell; values map positionally onto the
// declared children.
func (c *Column) AppendStruct(vals []Value) error {
	if len(vals) != len(c.children) {
		return fmt.Errorf("frame: struct has %d fields, got %d values",
			len(c.children), len(vals))
	}
	for i, v := range vals {
		if v.Null {
			c.children[i].AppendNull()
			continue
		}
		c.children[i].Append(v)
	}
	c.n++
	return nil
}

// AppendList appends one list cell holding the given elements. A nil or
// Null-valued slice appends a null cell.
func (c *Column) AppendList(vals []Value) {
	c.markNull(c.n)
	if vals != nil {
		c.nulls[c.n>>6] &^= 1 << uint(c.n&63)
		for _, v := range vals {
			c.child.Append(v)
		}
	}
	c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	c.n++
}

// listLenAt is element count of cell i.
func (c *Column) listLenAt(i int) int {
	return int(c.offsets[i+1] - c.offsets[i])
}

// listElementAt materialises element i of cell i.
func (c *Column) listElementAt(i, j int) Value {
	start := c.offsets[i]
	return c.child.At(int(start) + j)
}

// Kind is the column's declared type.
func (c *Column) Kind() Kind { return c.kind }

// Children exposes a struct or map column's child columns, so callers
// converting container data can fill them directly.
func (c *Column) Children() []*Column { return c.children }

// ElemField is the declared element type of a list column.
func (c *Column) ElemField() Field {
	if c.elem != nil {
		return *c.elem
	}
	return Field{Kind: c.kind}
}

// ChildFields are the declared fields of a struct column, or the key and
// value declarations of a map column.
func (c *Column) ChildFields() []Field { return c.sfields }

// Len is the cell count.
func (c *Column) Len() int { return c.n }

// IsNull reports whether cell i is null.
func (c *Column) IsNull(i int) bool {
	w := i >> 6
	if w >= len(c.nulls) {
		return false
	}
	return c.nulls[w]&(1<<uint(i&63)) != 0
}

// HasNulls reports whether any cell is null, which a reader that built the
// bitmap lazily and a scan that stripped it can both answer without a walk
// over the cells.
func (c *Column) HasNulls() bool {
	words := (c.n + 63) >> 6
	if words > len(c.nulls) {
		words = len(c.nulls)
	}
	for _, w := range c.nulls[:words] {
		if w != 0 {
			return true
		}
	}
	return false
}

// KindAt is the Kind cell i's value carries, which is the column's kind unless
// the column has widened.
func (c *Column) KindAt(i int) Kind {
	if c.kinds == nil || i >= len(c.kinds) {
		return c.kind
	}
	return Kind(c.kinds[i])
}

func (c *Column) markNull(i int) {
	w := i >> 6
	for len(c.nulls) <= w {
		c.nulls = append(c.nulls, 0)
	}
	c.nulls[w] |= 1 << uint(i&63)
}

// The storage invariant: whichever of fixed and text is non-nil has exactly n
// entries. A uniform column only ever allocates one of them, which is what
// makes a fixed-width cell cost 8 bytes and a string cell 16.

// ensureFixed makes fixed hold the n cells that came before the one being
// appended, which is how a string column that meets a number starts holding
// numbers without disturbing the cells it already has.
func (c *Column) ensureFixed() {
	if c.fixed == nil {
		c.fixed = make([]int64, c.n, c.n+16)
		return
	}
	for len(c.fixed) < c.n {
		c.fixed = append(c.fixed, 0)
	}
}

func (c *Column) ensureText() {
	if c.text == nil {
		c.text = make([]string, c.n, c.n+16)
		return
	}
	for len(c.text) < c.n {
		c.text = append(c.text, "")
	}
}

// pad brings whichever stores exist up to n, after a cell has been appended to
// the other one.
func (c *Column) pad() {
	for c.fixed != nil && len(c.fixed) < c.n {
		c.fixed = append(c.fixed, 0)
	}
	for c.hi != nil && len(c.hi) < c.n {
		c.hi = append(c.hi, 0)
	}
	for c.text != nil && len(c.text) < c.n {
		c.text = append(c.text, "")
	}
}

// widenTo records the kind of the cell about to be appended at index n,
// allocating the per-cell array the first time a value disagrees with the
// column and back-filling the cells that came before with the column's kind.
func (c *Column) widenTo(k Kind) {
	if c.kinds == nil {
		if k == c.kind {
			return
		}
		c.kinds = make([]uint8, c.n, c.n+16)
		for i := range c.kinds {
			c.kinds[i] = uint8(c.kind) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		}
	}
	for len(c.kinds) < c.n {
		c.kinds = append(c.kinds, uint8(c.kind)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	}
	c.kinds = append(c.kinds, uint8(k)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
}

// AppendNull appends a null of the column's kind. A null has no contents, so
// only the bitmap really records it; the payload slice grows to keep indexes
// aligned.
func (c *Column) AppendNull() {
	c.widenTo(c.kind)
	c.markNull(c.n)
	// A container column keeps more than a bitmap bit per cell: offsets for a
	// list or a map, one cell per child for a struct. A null that skipped them
	// left the next cell reading its neighbour's elements.
	switch c.kind {
	case KindList:
		c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		c.n++
		return
	case KindMap:
		c.offsets = append(c.offsets, int32(c.children[0].n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		c.n++
		return
	case KindStruct:
		for _, ch := range c.children {
			ch.AppendNull()
		}
		c.n++
		return
	}
	if c.kind == KindString {
		c.ensureText()
		c.text = append(c.text, "")
	} else {
		c.ensureFixed()
		c.fixed = append(c.fixed, 0)
	}
	c.n++
	c.pad()
}

// Append adds a value. A null keeps the column's kind rather than the value's,
// so an all-null column still has a type to write out.
func (c *Column) Append(v Value) {
	if v.Null {
		c.AppendNull()
		return
	}
	if (v.Kind == KindStruct || v.Kind == KindMap) && c.kind == v.Kind {
		switch {
		case v.Null || v.nv == nil:
			c.markNull(c.n)
			c.n++
		case v.Kind == KindStruct:
			src := v.nv.c
			for i := range c.children {
				c.children[i].AppendFrom(src.children[i], v.nv.row)
			}
			c.n++
		default: // map
			src := v.nv.c
			start, end := src.offsets[v.nv.row], src.offsets[v.nv.row+1]
			for j := int(start); j < int(end); j++ {
				c.children[0].AppendFrom(src.children[0], j)
				c.children[1].AppendFrom(src.children[1], j)
			}
			c.offsets = append(c.offsets, int32(c.children[0].n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			c.n++
		}
		return
	}
	if v.Kind == KindList && c.kind == KindList {
		switch {
		case v.Null || v.nv == nil:
			// A null cell, or a view-less value standing for an empty list.
			c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			if v.Null {
				c.markNull(c.n)
			}
			c.n++
		default:
			src := v.nv.c
			r := v.nv.row
			start, end := src.offsets[r], src.offsets[r+1]
			for j := int(start); j < int(end); j++ {
				c.child.AppendFrom(src.child, j)
			}
			c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
			c.n++
		}
		return
	}
	c.widenTo(v.Kind)
	if v.Kind == KindString {
		c.ensureText()
		c.text = append(c.text, v.S)
	} else {
		c.ensureFixed()
		c.fixed = append(c.fixed, packed(v))
		if v.Hi != 0 && v.Kind == KindDecimal {
			c.appendHi(v.Hi)
		}
	}
	c.n++
	c.pad()
}

// appendHi records the high word of the cell about to be appended at index n,
// allocating the column's high words the first time one is not zero.
func (c *Column) appendHi(h int64) {
	if c.hi == nil {
		c.hi = make([]int64, c.n, c.n+16)
	}
	for len(c.hi) < c.n {
		c.hi = append(c.hi, 0)
	}
	c.hi = append(c.hi, h)
}

func (c *Column) hiAt(i int) int64 {
	if i < len(c.hi) {
		return c.hi[i]
	}
	return 0
}

// Wide reports whether the column holds a decimal wider than an int64, in
// which case its fixed values are only the low words.
func (c *Column) Wide() bool { return c.hi != nil }

// AppendFixed appends a run of already-packed cells to a fixed-width column,
// null where null says so. AppendText is the same for a string column.
//
// These exist for a reader that already holds a column: Arrow hands over a
// batch as arrays, and turning each cell into a Value on the way in costs an
// 80-byte struct per cell — 250 million of them for a fifty-column table of
// five million rows, which is most of what the scan spends and most of what
// the collector then has to walk. The caller packs the values (packed() is
// what Append would have used) and the cells land in the column's storage.
//
// A null cell's slot is zeroed rather than left as whatever the source had
// there: At reads the null bit first, but the spill encoder writes the whole
// slice, and a file that differs run to run in bytes nobody reads is a
// difference somebody eventually has to explain.
func (c *Column) AppendFixed(vals []int64, null func(i int) bool) {
	c.widenTo(c.kind)
	c.ensureFixed()
	start := c.n
	c.fixed = append(c.fixed, vals...)
	if null != nil {
		for i := range vals {
			if null(i) {
				c.markNull(start + i)
				c.fixed[start+i] = 0
			}
		}
	}
	c.n += len(vals)
	c.pad()
}

// AppendText appends a run of cells to a string column, null where null says so.
func (c *Column) AppendText(vals []string, null func(i int) bool) {
	c.widenTo(c.kind)
	c.ensureText()
	start := c.n
	c.text = append(c.text, vals...)
	if null != nil {
		for i := range vals {
			if null(i) {
				c.markNull(start + i)
				c.text[start+i] = ""
			}
		}
	}
	c.n += len(vals)
	c.pad()
}

// PackFloat is a float's packed form, for a reader filling a column in bulk.
func PackFloat(f float64) int64 { return int64(math.Float64bits(f)) } // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length

// packed is a non-string value's 8-byte form.
func packed(v Value) int64 {
	switch v.Kind {
	case KindInt, KindDecimal:
		// A decimal is already an integer; its scale is the column's.
		return v.I
	case KindFloat:
		return int64(math.Float64bits(v.F)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
	case KindBool:
		if v.B {
			return 1
		}
		return 0
	case KindDate, KindTimestamp:
		return v.T.UTC().UnixMicro()
	default:
		return 0
	}
}

// At materialises cell i as a Value. The Value is a view for the row-at-a-time
// operators to work through; it is not what the frame retains.
func (c *Column) At(i int) Value {
	k := c.KindAt(i)
	if c.IsNull(i) {
		return Value{Null: true, Kind: k}
	}
	switch k {
	case KindList, KindStruct, KindMap:
		if (k == KindList || k == KindMap) && len(c.offsets) == 0 {
			break
		}
		if k == KindStruct && len(c.children) == 0 {
			break
		}
		return Value{Kind: k, nv: &nestedView{c: c, row: i}}
	}
	switch k {
	case KindString:
		if i < len(c.text) {
			return Value{Kind: KindString, S: c.text[i]}
		}
		return Value{Kind: KindString}
	case KindInt:
		return Value{Kind: KindInt, I: c.fixedAt(i)}
	case KindDecimal:
		if c.hi != nil {
			return Value{Kind: KindDecimal, I: c.fixedAt(i), Hi: c.hiAt(i), Scale: c.scale, Prec: c.prec}
		}
		return Value{Kind: KindDecimal, I: c.fixedAt(i), Scale: c.scale, Prec: c.prec}
	case KindFloat:
		return Value{Kind: KindFloat, F: math.Float64frombits(uint64(c.fixedAt(i)))} // #nosec G115 -- reinterprets the same 64 bits as the format defines (two's complement)
	case KindBool:
		return Value{Kind: KindBool, B: c.fixedAt(i) != 0}
	default:
		return Value{Kind: k, T: time.UnixMicro(c.fixedAt(i)).UTC()}
	}
}

func (c *Column) fixedAt(i int) int64 {
	if i < len(c.fixed) {
		return c.fixed[i]
	}
	return 0
}

// AppendFrom copies cell i of src onto the end of c without building a Value.
// This is the path a join's output takes, so it is the one that decides whether
// projecting a row costs an allocation per cell. It does not.
func (c *Column) AppendFrom(src *Column, i int) {
	if src.IsNull(i) {
		c.AppendNull()
		return
	}
	k := src.KindAt(i)
	if k == KindList && src.child != nil && c.kind == KindList {
		start, end := src.offsets[i], src.offsets[i+1]
		for j := int(start); j < int(end); j++ {
			c.child.AppendFrom(src.child, j)
		}
		c.offsets = append(c.offsets, int32(c.child.n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		c.n++
		return
	}
	if k == KindStruct && c.kind == KindStruct && len(src.children) == len(c.children) {
		for j := range c.children {
			c.children[j].AppendFrom(src.children[j], i)
		}
		c.n++
		return
	}
	if k == KindMap && c.kind == KindMap && len(src.children) == 2 {
		start, end := src.offsets[i], src.offsets[i+1]
		for j := int(start); j < int(end); j++ {
			c.children[0].AppendFrom(src.children[0], j)
			c.children[1].AppendFrom(src.children[1], j)
		}
		c.offsets = append(c.offsets, int32(c.children[0].n)) // #nosec G115 -- column-kernel width conversion: the value is bounded by the column's type, a row index or an in-memory length
		c.n++
		return
	}
	c.widenTo(k)
	if k == KindString {
		c.ensureText()
		c.text = append(c.text, src.textAt(i))
	} else {
		c.ensureFixed()
		c.fixed = append(c.fixed, src.fixedAt(i))
		if h := src.hiAt(i); h != 0 {
			c.appendHi(h)
		}
	}
	c.n++
	c.pad()
}

func (c *Column) textAt(i int) string {
	if i < len(c.text) {
		return c.text[i]
	}
	return ""
}

// Uniform reports whether every cell carries the column's own kind, which is
// true of every column that was not handed a value disagreeing with it.
//
// A column holding wide decimals (see Wide) is not uniform either: its fixed
// array is half of each value, and every caller that asks this is about to
// read that array alone.
func (c *Column) Uniform() bool { return c.kinds == nil && c.hi == nil }

// Packed returns cell i's stored 8-byte form, and false for a null.
//
// For a fixed-width column this is the whole value, which is what lets a join
// on a single such column use it as a hash key directly instead of rendering
// one. It is meaningless for a string column, whose contents are not in this
// array; callers check the kind first.
func (c *Column) Packed(i int) (int64, bool) {
	if c.IsNull(i) {
		return 0, false
	}
	return c.fixedAt(i), true
}

// View returns a read-only-by-construction alias of this column.
//
// Every slice is clipped so its capacity equals its length, which makes an
// append to either column allocate a fresh array instead of writing into the
// other's. Sharing is therefore safe without a copy and without a flag to
// forget to check.
func (c *Column) View() *Column {
	v := &Column{kind: c.kind, n: c.n}
	if c.fixed != nil {
		v.fixed = c.fixed[:len(c.fixed):len(c.fixed)]
	}
	if c.text != nil {
		v.text = c.text[:len(c.text):len(c.text)]
	}
	if c.nulls != nil {
		v.nulls = c.nulls[:len(c.nulls):len(c.nulls)]
		if c.n%64 != 0 {
			// Clipping the capacity keeps an append from reallocating into
			// shared storage, but markNull writes the bitmap in place: while
			// n falls short of a word boundary, the next null either column
			// appends lands inside the last word — and whichever column
			// shares that word would read the other's null as its own. The
			// words before it only carry bits for cells both columns agree
			// on, so copying just this one is enough.
			tail := make([]uint64, len(v.nulls))
			copy(tail, v.nulls)
			v.nulls = tail
		}
	}
	if c.kinds != nil {
		v.kinds = c.kinds[:len(c.kinds):len(c.kinds)]
	}
	if c.hi != nil {
		v.hi = c.hi[:len(c.hi):len(c.hi)]
	}
	v.prec = c.prec
	// A container's cells live in its offsets and child columns, not in
	// fixed or text. A view that left them behind read as a column of n null
	// -looking cells with no elements, which is what an array passed through
	// a block's projection unchanged became.
	v.scale, v.elem, v.sfields = c.scale, c.elem, c.sfields
	if c.offsets != nil {
		v.offsets = c.offsets[:len(c.offsets):len(c.offsets)]
	}
	if c.child != nil {
		v.child = c.child.View()
	}
	for _, ch := range c.children {
		v.children = append(v.children, ch.View())
	}
	return v
}

// WriteKey appends cell i's hash-join key to b, returning false for a null.
//
// It writes the same bytes Value.Key() produces, because both go through
// writeKey: the spilling join recomputes keys from rows it read back off disk
// while the in-memory join reads them from columns, and the two must agree or a
// spilled join would find different matches.
func (c *Column) WriteKey(b *strings.Builder, i int) bool {
	if c.IsNull(i) {
		return false
	}
	k := c.KindAt(i)
	if k == KindString {
		s := ""
		if i < len(c.text) {
			s = c.text[i]
		}
		writeKey(b, k, 0, s, c.scale)
		return true
	}
	writeKeyWide(b, k, c.fixedAt(i), c.hiAt(i), "", c.scale)
	return true
}

// writeKey is the single definition of a key's bytes, over the packed form.
// canonicalDecimal removes trailing zeros so that equal numbers written at
// different scales reduce to one form: 10000 at scale 4 and 100 at scale 2
// both become 1 at scale 0.
func canonicalDecimal(unscaled int64, scale int32) (int64, int32) {
	for scale > 0 && unscaled%10 == 0 {
		unscaled /= 10
		scale--
	}

	return unscaled, scale
}

func writeKey(b *strings.Builder, k Kind, i int64, s string, scaleOf int32) {
	writeKeyWide(b, k, i, 0, s, scaleOf)
}

// writeKeyWide is writeKey for a value that may carry a decimal's high word.
// A decimal that fits an int64 writes exactly the bytes it always did, so a
// key spilled before wide decimals existed still matches.
func writeKeyWide(b *strings.Builder, k Kind, i, hi int64, s string, scaleOf int32) {
	if k == KindDecimal && hi != 0 {
		u, scale := decimal.FromParts(hi, i), scaleOf
		for scale > 0 {
			q, r := decimal.QuoRem128(u, decimal.I128(10))
			if !r.IsZero() {
				break
			}
			u, scale = q, scale-1
		}
		b.WriteString("n:")
		b.WriteString(u.String())
		b.WriteByte(':')
		b.WriteString(strconv.FormatInt(int64(scale), 10))
		return
	}
	switch k {
	case KindInt:
		b.WriteString("i:")
		b.WriteString(strconv.FormatInt(i, 10))
	case KindFloat:
		b.WriteString("f:")
		b.WriteString(strconv.FormatFloat(math.Float64frombits(uint64(i)), 'g', -1, 64)) // #nosec G115 -- reinterprets the same 64 bits as the format defines (two's complement)
	case KindDecimal:
		// Written in the canonical form — trailing zeros removed from the
		// unscaled value, the scale reduced to match — so two spellings of one
		// number are one key.
		//
		// The unscaled integer alone was not enough: a rate stored as 1.0000
		// and the same rate stored as 1.00 gave 10000 and 100, so a join on a
		// decimal key silently dropped every row whose sides had been written
		// at different scales. compareKey already treated them as equal, so
		// the hash and the comparison disagreed — which is the shape of bug
		// that loses rows rather than failing.
		b.WriteString("n:")
		unscaled, scale := canonicalDecimal(i, scaleOf)
		b.WriteString(strconv.FormatInt(unscaled, 10))
		b.WriteByte(':')
		b.WriteString(strconv.FormatInt(int64(scale), 10))
	case KindBool:
		b.WriteString("b:")
		b.WriteString(strconv.FormatBool(i != 0))
	case KindDate:
		b.WriteString("d:")
		b.WriteString(time.UnixMicro(i).UTC().Format("2006-01-02"))
	case KindTimestamp:
		b.WriteString("t:")
		b.WriteString(time.UnixMicro(i).UTC().Format(time.RFC3339Nano))
	default:
		b.WriteString("s:")
		b.WriteString(s)
	}
}

// WriteKeyPart writes one component of a composite key: its length in decimal
// digits, a colon, then the component's own bytes.
//
// Joining components with a delimiter alone is ambiguous — a string carrying
// the delimiter byte makes ("a", "b\x1fc") read as ("a\x1fb", "c") — so two
// distinct tuples could land in one hash bucket and join or group as one. A
// length prefix closes that hole, because exactly that many bytes follow each
// colon whatever the component contains.
func WriteKeyPart(b *strings.Builder, part string) {
	b.WriteString(strconv.Itoa(len(part)))
	b.WriteByte(':')
	b.WriteString(part)
}

// Bytes is what this column retains, for the memory budget. String contents are
// counted once per cell even though equal strings usually share their bytes,
// which errs high — the budget exists to be conservative.
func (c *Column) Bytes() int64 {
	n := int64(len(c.fixed))*8 + int64(len(c.hi))*8 + int64(len(c.nulls))*8 + int64(len(c.kinds))
	if c.text != nil {
		n += int64(len(c.text)) * stringHeader
		for i := range c.text {
			n += int64(len(c.text[i]))
		}
	}
	if c.kind == KindList {
		n += int64(len(c.offsets)) * 4
		if c.child != nil {
			n += c.child.Bytes()
		}
	}
	if c.kind == KindMap {
		n += int64(len(c.offsets)) * 4
	}
	for _, ch := range c.children {
		n += ch.Bytes()
	}
	return n
}

// CellBytes is what cell i retains, counted as Bytes counts a column: eight
// bytes for the fixed slot, a string's header and contents, and the elements
// of a list or map cell and the fields of a struct cell, recursively.
func (c *Column) CellBytes(i int) int64 {
	n := int64(8)
	if c.hi != nil {
		n += 8
	}
	if i < len(c.text) {
		n += stringHeader + int64(len(c.text[i]))
	}
	switch c.kind {
	case KindList:
		if c.child != nil && i+1 < len(c.offsets) {
			for j := c.offsets[i]; j < c.offsets[i+1]; j++ {
				n += c.child.CellBytes(int(j))
			}
		}
	case KindMap:
		if i+1 < len(c.offsets) {
			for _, ch := range c.children {
				for j := c.offsets[i]; j < c.offsets[i+1]; j++ {
					n += ch.CellBytes(int(j))
				}
			}
		}
	case KindStruct:
		for _, ch := range c.children {
			n += ch.CellBytes(i)
		}
	}
	return n
}

// MoveBytes is about what one row of the column costs to move to another
// place: eight bytes for a fixed-width cell, the header and the sampled
// length for a string, and the column's bytes over its rows for the nested
// kinds. It is for comparing two ways of moving rows, where Bytes would read
// every string to give an exact figure nobody needs.
func (c *Column) MoveBytes() int {
	if c.n == 0 {
		return 0
	}
	if c.child != nil || len(c.children) > 0 || c.offsets != nil {
		return int(c.Bytes() / int64(c.n))
	}
	n := 0
	if len(c.fixed) > 0 {
		n = 8
	}
	if len(c.hi) > 0 {
		n += 8
	}
	if len(c.text) > 0 {
		const samples = 1024
		step, seen, sum := max(len(c.text)/samples, 1), 0, 0
		for i := 0; i < len(c.text); i += step {
			sum += len(c.text[i])
			seen++
		}
		n += stringHeader + sum/seen
	}
	return max(n, 1)
}

// stringHeader is the pointer-and-length pair Go keeps for every string.
const stringHeader = 16

// nominalStringBytes is what a string cell is assumed to carry when only the
// schema is known. It is a guess and it is used only for sizing batches, where
// being within a factor of two is enough; a column's real contents are measured
// by Bytes() once they exist.
const nominalStringBytes = 24

// RowBytes estimates what one row of a schema retains, from the schema alone.
//
// This exists because a batch size has to be chosen before any data arrives,
// and choosing it in rows is the mistake this codebase has now made twice: a
// count that is sensible for six columns is not sensible for three hundred.
// Six columns is about 100 bytes a row and 333 is nearer five kilobytes, so a
// fixed 8192-row batch is 800KB in one case and 38MB in the other.
func RowBytes(fields []Field) int64 {
	var n int64
	for _, f := range fields {
		if f.Kind == KindString {
			n += stringHeader + nominalStringBytes
			continue
		}
		if f.Kind == KindDecimal && f.precision > decimal.NarrowPrecision {
			// A wide decimal may need its high word as well.
			n += 8
		}
		n += 8
	}
	// The null bitmaps, one bit per column.
	return n + int64(len(fields))/8 + 1
}

// ColumnData is a column's storage in a form another package can write down and
// read back.
//
// It exists so that spilling a frame to disk does not have to go through rows.
// A spill encoder writes these arrays as they stand — 8 bytes a fixed-width
// cell and a bit a null, the same as in memory — where encoding rows would have
// to materialise every cell back into the 80-byte Value form first, which is
// more expensive than the frame being protected.
//
// The slices are the column's own, not copies. That is safe for writing, which
// is all this is for; a decoder builds a fresh column from decoded slices.
type ColumnData struct {
	Kind Kind
	// Scale reads a KindDecimal column's fixed values. Part of the data
	// because the data is written to disk and read back by a spilling join:
	// a decimal that travels without its scale comes back as its unscaled
	// integer, which compares as a different number and matches nothing.
	Scale int32
	// Prec is a KindDecimal column's declared precision.
	Prec  int32
	N     int
	Nulls []uint64
	Fixed []int64
	// Hi is the high words of a column holding wide decimals, nil otherwise:
	// see Column.Wide. Fixed alone is then only the low half of each value.
	Hi    []int64
	Text  []string
	Kinds []uint8
	// Containers: KindList carries its cell boundaries and element column;
	// KindStruct and KindMap carry their children. All decode recursively,
	// so nested<inside<nested>> costs nothing extra to define.
	Offsets  []int32
	Child    *ColumnData
	Children []*ColumnData
	// The declared child fields of a struct or map column, restored on read:
	// field lookup by name is how a record answers, and the names live here.
	ChildFields []Field
}

// Data exposes the column's storage for an encoder.
func (c *Column) Data() ColumnData {
	d := ColumnData{
		Kind: c.kind, Scale: c.scale, Prec: c.prec, N: c.n,
		Nulls: c.nulls, Fixed: c.fixed, Hi: c.hi, Text: c.text, Kinds: c.kinds,
	}
	switch c.kind {
	case KindList:
		d.Offsets = c.offsets
		child := c.child.Data()
		d.Child = &child
	case KindStruct, KindMap:
		d.Offsets = c.offsets
		d.ChildFields = c.sfields
		for _, ch := range c.children {
			cd := ch.Data()
			d.Children = append(d.Children, &cd)
		}
	}
	return d
}

// ColumnFromData rebuilds a column from decoded storage.
//
// The lengths are checked rather than trusted. A truncated spill file would
// otherwise produce a column that reads zeros past its end — rows that exist,
// are the wrong values, and are silent about it, which is the one failure mode
// worth spending a bounds check on.
func ColumnFromData(d ColumnData) (*Column, error) {
	if d.N < 0 {
		return nil, fmt.Errorf("column reports %d cells", d.N)
	}
	if d.Fixed != nil && len(d.Fixed) < d.N {
		return nil, fmt.Errorf("column of %d cells carries %d fixed values", d.N, len(d.Fixed))
	}
	if d.Text != nil && len(d.Text) < d.N {
		return nil, fmt.Errorf("column of %d cells carries %d strings", d.N, len(d.Text))
	}
	if d.Hi != nil && len(d.Hi) < d.N {
		return nil, fmt.Errorf("column of %d cells carries %d high words", d.N, len(d.Hi))
	}
	if d.Kinds != nil && len(d.Kinds) < d.N {
		return nil, fmt.Errorf("column of %d cells carries %d kinds", d.N, len(d.Kinds))
	}
	// The bitmap is grown only as far as the last null, so a column whose
	// trailing cells are all non-null carries fewer words than its cell count
	// would suggest — that is the normal encoding, not a truncated one. A
	// bitmap *longer* than the column is the nonsense case: it would carry null
	// bits for cells that do not exist.
	if len(d.Nulls) > (d.N+63)/64 {
		return nil, fmt.Errorf("column of %d cells carries a %d-word null bitmap",
			d.N, len(d.Nulls))
	}
	// Containers carry their values in child columns rather than fixed or
	// text storage, so the absence of both is only a problem for scalars.
	if d.Fixed == nil && d.Text == nil && d.N > 0 &&
		d.Child == nil && len(d.Children) == 0 {
		return nil, fmt.Errorf("column of %d cells carries no values", d.N)
	}
	c := &Column{
		kind: d.Kind, scale: d.Scale, prec: d.Prec, n: d.N,
		nulls: d.Nulls, fixed: d.Fixed, hi: d.Hi, text: d.Text, kinds: d.Kinds,
		offsets: d.Offsets,
	}
	if d.Child != nil {
		child, err := ColumnFromData(*d.Child)
		if err != nil {
			return nil, err
		}
		c.child = child
	}
	for _, cd := range d.Children {
		ch, err := ColumnFromData(*cd)
		if err != nil {
			return nil, err
		}
		c.children = append(c.children, ch)
	}
	if len(d.ChildFields) > 0 {
		c.sfields = d.ChildFields
	}
	return c, nil
}
