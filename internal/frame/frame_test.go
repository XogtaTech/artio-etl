package frame

import (
	"strings"
	"testing"
	"time"
	"unsafe"
)

func sample(i int) []Value {
	return []Value{
		Int(int64(i)),
		Str("row-value"),
		NullOf(KindString),
		Float(1.5),
		Bool(i%2 == 0),
		Time(time.Date(2026, 8, 11, 14, 25, 0, 0, time.UTC)),
		Date(time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)),
	}
}

func sampleFields() []Field {
	return []Field{
		{Name: "i", Kind: KindInt},
		{Name: "s", Kind: KindString},
		{Name: "n", Kind: KindString},
		{Name: "f", Kind: KindFloat},
		{Name: "b", Kind: KindBool},
		{Name: "t", Kind: KindTimestamp},
		{Name: "d", Kind: KindDate},
	}
}

// The number the whole rewrite is for. A fixed-width cell costs 8 bytes and its
// null bit an eighth of one; a Value costs 80 whatever it holds. A field added
// to Value can no longer quietly put that cost back into storage, because
// storage no longer holds Values.
func TestAFixedWidthCellCostsEightBytes(t *testing.T) {
	const n = 1 << 20
	c := NewColumn(KindInt, n)
	for i := 0; i < n; i++ {
		c.Append(Int(int64(i)))
	}
	perCell := float64(c.Bytes()) / float64(n)
	if perCell > 8.2 {
		t.Fatalf("an int64 cell costs %.2f bytes, want 8 plus the null bit", perCell)
	}
	if got := int64(unsafe.Sizeof(Value{})); perCell*10 > float64(got) {
		t.Logf("Value is %d bytes and a stored cell is %.2f: %.1fx", got, perCell, float64(got)/perCell)
	}
}

// A null costs a bit, not a cell, and an all-null column still has a type to
// write out.
func TestAnAllNullColumnIsABitmap(t *testing.T) {
	const n = 1 << 20
	c := NewColumn(KindTimestamp, n)
	for i := 0; i < n; i++ {
		c.AppendNull()
	}
	for _, i := range []int{0, 1, n / 2, n - 1} {
		v := c.At(i)
		if !v.Null {
			t.Fatalf("cell %d came back non-null", i)
		}
		if v.Kind != KindTimestamp {
			t.Fatalf("cell %d lost its type: %v", i, v.Kind)
		}
	}
	if c.IsNull(n) {
		t.Fatal("reading past the end reported a null rather than nothing")
	}
}

// Every kind has to survive storage, nulls included. A column that lost the
// null flag would turn an outer join's padding into real values.
func TestEveryKindRoundTripsThroughAColumn(t *testing.T) {
	f := NewSized(sampleFields(), 8)
	for i := 0; i < 100; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	if f.NumRows() != 100 {
		t.Fatalf("frame holds %d rows, appended 100", f.NumRows())
	}
	if !f.Consistent() {
		t.Fatal("columns hold different numbers of cells")
	}
	for i := 0; i < 100; i++ {
		want := sample(i)
		got := f.Row(i)
		for c := range want {
			a, b := got[c], want[c]
			if a.Null != b.Null || a.Kind != b.Kind || a.String() != b.String() {
				t.Fatalf("row %d col %d: got %q(null=%v,kind=%v), want %q(null=%v,kind=%v)",
					i, c, a.String(), a.Null, a.Kind, b.String(), b.Null, b.Kind)
			}
		}
	}
}

// Times are stored as microseconds since the epoch, which is the unit Parquet,
// Iceberg and Spark use. Nanoseconds would have been the obvious choice and
// would have silently corrupted these: an int64 of nanoseconds only reaches
// from 1678 to 2262.
func TestTimesOutsideTheNanosecondRangeSurvive(t *testing.T) {
	cases := []time.Time{
		{}, // the zero time, year 1
		time.Date(1600, 3, 4, 0, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 8, 18, 9, 30, 15, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC),
	}
	c := NewColumn(KindTimestamp, len(cases))
	for _, in := range cases {
		c.Append(Time(in))
	}
	for i, in := range cases {
		if got := c.At(i).T; !got.Equal(in.UTC()) {
			t.Errorf("stored %v, read back %v", in.UTC(), got)
		}
	}
}

// The agreement the spilling join depends on. It recomputes keys from rows it
// read back off disk while every in-memory path reads them straight out of the
// columns, so if the two ever disagreed a join would find different matches
// depending on how much memory it happened to be given.
func TestAColumnsKeyMatchesTheValuesKey(t *testing.T) {
	values := []Value{
		Int(-1), Int(0), Int(1 << 40),
		Float(1.5), Float(-0.0), Float(1e300),
		Bool(true), Bool(false),
		Str(""), Str("with:colons"), Str("unit\x1fseparator"),
		Date(time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)),
		Time(time.Date(2026, 8, 11, 14, 25, 0, 0, time.UTC)),
		Time(time.Time{}),
	}
	for _, v := range values {
		c := NewColumn(v.Kind, 1)
		c.Append(v)

		var b strings.Builder
		if !c.WriteKey(&b, 0) {
			t.Fatalf("%v: the column refused to key a non-null value", v)
		}
		want, ok := v.Key()
		if !ok {
			t.Fatalf("%v: Value refused to key itself", v)
		}
		if b.String() != want {
			t.Errorf("%v: column key %q, value key %q", v, b.String(), want)
		}
	}

	// And a null refuses on both paths, which is the rule that keeps a null
	// join key out of an inner join and inside an anti join.
	c := NewColumn(KindInt, 1)
	c.AppendNull()
	var b strings.Builder
	if c.WriteKey(&b, 0) {
		t.Error("the column produced a key for a null")
	}
	if _, ok := NullOf(KindInt).Key(); ok {
		t.Error("a null Value produced a key")
	}
}

// A column declared one way that meets a value of another kind must keep
// behaving as it did when every cell carried its own type, because every
// operator dispatches on the value's Kind. It widens rather than coercing.
func TestAColumnWidensForAValueOfAnotherKind(t *testing.T) {
	c := NewColumn(KindInt, 4)
	c.Append(Int(7))
	c.Append(Str("seven"))
	c.AppendNull()
	c.Append(Float(7.5))

	if got := c.At(0); got.Kind != KindInt || got.I != 7 {
		t.Errorf("cell 0 = %v(%v), want int 7", got.String(), got.Kind)
	}
	if got := c.At(1); got.Kind != KindString || got.S != "seven" {
		t.Errorf("cell 1 = %v(%v), want the string", got.String(), got.Kind)
	}
	if got := c.At(2); !got.Null || got.Kind != KindInt {
		t.Errorf("cell 2 = %v(null=%v,%v), want a typed null", got.String(), got.Null, got.Kind)
	}
	if got := c.At(3); got.Kind != KindFloat || got.F != 7.5 {
		t.Errorf("cell 3 = %v(%v), want float 7.5", got.String(), got.Kind)
	}
	if c.Len() != 4 {
		t.Fatalf("column holds %d cells, appended 4", c.Len())
	}
}

// A uniform column, which is every column in practice, must not pay for the
// widening machinery it never uses.
func TestAUniformColumnDoesNotAllocateKinds(t *testing.T) {
	c := NewColumn(KindInt, 1000)
	for i := 0; i < 1000; i++ {
		if i%3 == 0 {
			c.AppendNull()
			continue
		}
		c.Append(Int(int64(i)))
	}
	if c.kinds != nil {
		t.Fatal("a column of one kind allocated a per-cell kind array")
	}
}

// Clone shares storage rather than copying it, which is only safe if an append
// to either frame is invisible to the other.
func TestACloneDoesNotSeeLaterAppends(t *testing.T) {
	f := NewSized(sampleFields(), 4)
	for i := 0; i < 4; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	clone := f.Clone(append([]Field{}, f.Fields...))

	for i := 4; i < 40; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := clone.Append(sample(99)); err != nil {
		t.Fatal(err)
	}

	if clone.NumRows() != 5 {
		t.Fatalf("clone holds %d rows, want the 4 it was cloned at plus its own 1", clone.NumRows())
	}
	if f.NumRows() != 40 {
		t.Fatalf("original holds %d rows, want 40", f.NumRows())
	}
	if got := clone.At(4, 0).I; got != 99 {
		t.Fatalf("clone's own row reads back as %d, want 99", got)
	}
	if got := f.At(4, 0).I; got != 4 {
		t.Fatalf("the clone's append overwrote the original: row 4 is %d, want 4", got)
	}
	// Renaming a clone's column must not rename the original's.
	clone.Fields[0].Name = "renamed"
	if f.Fields[0].Name != "i" {
		t.Fatal("renaming a clone renamed the original")
	}
}

// The iterator's contract, stated as a test because getting it wrong is silent:
// the row is a view that the next iteration overwrites.
func TestRowsReusesItsBufferAndAllRowsDoesNot(t *testing.T) {
	f := NewSized(sampleFields(), 3)
	for i := 0; i < 3; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}

	var kept [][]Value
	for _, row := range f.Rows() {
		kept = append(kept, row)
	}
	if &kept[0][0] != &kept[2][0] {
		t.Fatal("Rows handed out a fresh slice per row; callers are written against reuse")
	}

	all := f.AllRows()
	for i := range all {
		if got := all[i][0].I; got != int64(i) {
			t.Fatalf("AllRows row %d holds %d, want %d", i, got, i)
		}
	}
}

// AppendCells is how a join builds output, so a frame it half-fills has to be
// detectable rather than silently short in one column.
func TestAppendCellsBuildsRowsAcrossColumns(t *testing.T) {
	src := NewSized(sampleFields(), 3)
	for i := 0; i < 3; i++ {
		if err := src.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}

	out := NewSized(append([]Field{{Name: "i", Kind: KindInt}}, sampleFields()...), 3)
	for i := 0; i < 3; i++ {
		out.AppendCells(0, src, i, []int{0})
		out.AppendCells(1, src, i, nil)
	}
	if !out.Consistent() {
		t.Fatal("columns hold different numbers of cells")
	}
	if out.NumRows() != 3 {
		t.Fatalf("built %d rows, want 3", out.NumRows())
	}
	for i := 0; i < 3; i++ {
		if got := out.At(i, 0).I; got != int64(i) {
			t.Errorf("row %d projected column is %d, want %d", i, got, i)
		}
		if got := out.At(i, 6).T; got.IsZero() {
			t.Errorf("row %d lost its timestamp", i)
		}
		if !out.At(i, 3).Null {
			t.Errorf("row %d lost a null in the copy", i)
		}
	}

	out.AppendCells(0, src, 0, []int{0})
	if out.Consistent() {
		t.Fatal("a half-filled row was reported as consistent")
	}
}

func TestAppendChecksArity(t *testing.T) {
	f := New(sampleFields())
	if err := f.Append([]Value{Int(1)}); err == nil {
		t.Fatal("a row of the wrong width was accepted")
	}
}
