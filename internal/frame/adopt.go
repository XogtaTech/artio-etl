package frame

// Adopt builds a column around storage the caller already filled, without the
// copy that AppendFixed and AppendText make. A column evaluation fills one
// []int64 or []string for its whole output, with a null bitmap beside it, and
// hands them over here: one allocation per output column instead of one per
// append-growth step, and no per-cell Value.
//
// The slices belong to the column afterwards. A null cell's slot must hold the
// zero value (the spill encoder writes the slice as it stands), and nulls may
// be shorter than the cell count — a bit past its end reads as not null.

// AdoptFixed is a column of an int, float, bool, date, timestamp or decimal
// field over packed values; see Pack.
func AdoptFixed(f Field, vals []int64, nulls []uint64) *Column {
	if vals == nil {
		vals = []int64{}
	}
	return &Column{kind: f.Kind, scale: f.scale, prec: f.precision, n: len(vals), fixed: vals, nulls: nulls}
}

// AdoptText is a column of a string field over its cells.
func AdoptText(f Field, vals []string, nulls []uint64) *Column {
	if vals == nil {
		vals = []string{}
	}
	return &Column{kind: f.Kind, n: len(vals), text: vals, nulls: nulls}
}

// Pack is a non-string value's 8-byte stored form, the one AdoptFixed takes.
func Pack(v Value) int64 { return packed(v) }

// AdoptList is a list column over an element column and the n+1 boundaries
// into it that the caller filled; cell i is child[offsets[i]:offsets[i+1]]. A
// null cell has an empty run and its bit set. The field must be a list field.
func AdoptList(f Field, offsets []int32, child *Column, nulls []uint64) *Column {
	c := &Column{kind: KindList, n: len(offsets) - 1, offsets: offsets, child: child, nulls: nulls, elem: f.Elem}
	return c
}
