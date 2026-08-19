package frame

import (
	"bytes"
	"encoding/gob"
	"errors"
	"strconv"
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

// The wire form has to survive an encoder that drops nil and empty slices,
// which is what `encoding/gob` does, so a decoded column must be rebuildable
// from whatever survives.
func TestColumnDataRoundTripsThroughAnEncoder(t *testing.T) {
	f := NewSized(sampleFields(), 8)
	for i := 0; i < 200; i++ {
		row := sample(i)
		if i%5 == 0 {
			for c := range row {
				row[c] = NullOf(f.Fields[c].Kind)
			}
		}
		if err := f.Append(row); err != nil {
			t.Fatal(err)
		}
	}

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(f.Data()); err != nil {
		t.Fatal(err)
	}
	var data []ColumnData
	if err := gob.NewDecoder(&buf).Decode(&data); err != nil {
		t.Fatal(err)
	}
	got, err := FromData(sampleFields(), data)
	if err != nil {
		t.Fatal(err)
	}

	if got.NumRows() != f.NumRows() {
		t.Fatalf("decoded %d rows, encoded %d", got.NumRows(), f.NumRows())
	}
	for i := 0; i < f.NumRows(); i++ {
		for c := range f.Fields {
			a, b := got.At(i, c), f.At(i, c)
			if a.Null != b.Null || a.Kind != b.Kind || a.String() != b.String() {
				t.Fatalf("row %d col %d: got %q(null=%v,kind=%v), want %q(null=%v,kind=%v)",
					i, c, a.String(), a.Null, a.Kind, b.String(), b.Null, b.Kind)
			}
		}
	}
}

// The null bitmap grows only as far as the last null, so a column whose nulls
// are all near the front carries fewer words than its cell count implies. That
// is the normal encoding, and a decoder that treated it as truncated would
// refuse perfectly good data.
func TestAColumnWhoseNullsAreAllEarlyRoundTrips(t *testing.T) {
	c := NewColumn(KindInt, 200)
	for i := 0; i < 200; i++ {
		if i < 3 {
			c.AppendNull()
			continue
		}
		c.Append(Int(int64(i)))
	}
	d := c.Data()
	if len(d.Nulls) != 1 {
		t.Fatalf("bitmap is %d words; the test is not covering the short case", len(d.Nulls))
	}

	back, err := ColumnFromData(d)
	if err != nil {
		t.Fatalf("a column with a short bitmap was refused: %v", err)
	}
	for i := 0; i < 200; i++ {
		if got, want := back.IsNull(i), i < 3; got != want {
			t.Fatalf("cell %d null=%v, want %v", i, got, want)
		}
		if i >= 3 && back.At(i).I != int64(i) {
			t.Fatalf("cell %d = %d, want %d", i, back.At(i).I, i)
		}
	}
}

// Storage that cannot describe the column it claims to be is a corrupt spill
// file. Reading zeros past the end of a short array would produce rows that
// exist, hold the wrong values, and say nothing about it.
func TestDecodingRefusesStorageThatDoesNotAddUp(t *testing.T) {
	cases := []struct {
		name string
		data ColumnData
	}{
		{"a negative cell count", ColumnData{Kind: KindInt, N: -1}},
		{"fewer values than cells", ColumnData{Kind: KindInt, N: 4, Fixed: []int64{1, 2}}},
		{"fewer strings than cells", ColumnData{Kind: KindString, N: 4, Text: []string{"a"}}},
		{"fewer kinds than cells", ColumnData{
			Kind: KindInt, N: 4, Fixed: []int64{1, 2, 3, 4}, Kinds: []uint8{0}}},
		{"a bitmap longer than the column", ColumnData{
			Kind: KindInt, N: 4, Fixed: []int64{1, 2, 3, 4}, Nulls: []uint64{0, 0}}},
		{"no values at all", ColumnData{Kind: KindInt, N: 4}},
	}
	for _, c := range cases {
		if _, err := ColumnFromData(c.data); err == nil {
			t.Errorf("%s was accepted", c.name)
		}
	}

	// And a frame whose columns disagree about how many rows it holds.
	if _, err := FromData(
		[]Field{{Name: "a", Kind: KindInt}, {Name: "b", Kind: KindInt}},
		[]ColumnData{
			{Kind: KindInt, N: 2, Fixed: []int64{1, 2}},
			{Kind: KindInt, N: 1, Fixed: []int64{1}},
		},
	); err == nil {
		t.Error("a frame with columns of different lengths was accepted")
	}

	// And one with the wrong number of columns for its schema.
	if _, err := FromData(
		[]Field{{Name: "a", Kind: KindInt}},
		[]ColumnData{
			{Kind: KindInt, N: 1, Fixed: []int64{1}},
			{Kind: KindInt, N: 1, Fixed: []int64{1}},
		},
	); err == nil {
		t.Error("a frame with more columns than fields was accepted")
	}
}

// A batch has to be sized in bytes, and bytes come from the schema. The bug
// this guards is a row count that is reasonable for a narrow table and absurd
// for a wide one.
func TestRowBytesTracksWidthNotColumnCount(t *testing.T) {
	narrow := []Field{
		{Name: "a", Kind: KindInt}, {Name: "b", Kind: KindInt},
		{Name: "c", Kind: KindString}, {Name: "d", Kind: KindFloat},
		{Name: "e", Kind: KindBool}, {Name: "f", Kind: KindTimestamp},
	}
	wide := make([]Field, 0, 333)
	for i := 0; i < 333; i++ {
		k := KindInt
		if i%3 != 2 {
			k = KindString
		}
		wide = append(wide, Field{Name: "c" + strconv.Itoa(i), Kind: k})
	}

	n, w := RowBytes(narrow), RowBytes(wide)
	if n <= 0 || w <= 0 {
		t.Fatalf("row bytes must be positive: narrow=%d wide=%d", n, w)
	}
	// 333 columns against 6, most of them strings: an order of magnitude at
	// least, or the estimate is not tracking width.
	if w < n*10 {
		t.Errorf("a 333-column row estimates %d bytes against %d for six columns", w, n)
	}
	// And a string column must cost more than a fixed-width one, or a table of
	// text would be sized as if it were integers.
	if RowBytes([]Field{{Kind: KindString}}) <= RowBytes([]Field{{Kind: KindInt}}) {
		t.Error("a string cell is estimated no larger than an int cell")
	}
	if RowBytes(nil) <= 0 {
		t.Error("an empty schema must still have a positive row size")
	}
}

// Reading ahead must change when batches are produced and nothing else: same
// batches, same order, same contents.
func TestPrefetchChangesNothingButTiming(t *testing.T) {
	f := NewSized(sampleFields(), 8)
	for i := 0; i < 500; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, ahead := range []int{0, 1, 2, 8} {
		for _, batch := range []int{1, 17, 1000} {
			got, err := Collect(Prefetch(Batches(f, batch), ahead))
			if err != nil {
				t.Fatalf("ahead=%d batch=%d: %v", ahead, batch, err)
			}
			if got.NumRows() != f.NumRows() {
				t.Fatalf("ahead=%d batch=%d: %d rows, want %d",
					ahead, batch, got.NumRows(), f.NumRows())
			}
			for i := 0; i < f.NumRows(); i++ {
				for c := range f.Fields {
					a, b := got.At(i, c), f.At(i, c)
					if a.Null != b.Null || a.String() != b.String() {
						t.Fatalf("ahead=%d batch=%d row %d col %d: %q, want %q",
							ahead, batch, i, c, a.String(), b.String())
					}
				}
			}
		}
	}
}

// An error has to reach the consumer, and the batches before it must still
// arrive — a prefetched stream is a prefix then a failure, like any other.
func TestPrefetchSurfacesAnErrorAfterTheBatchesBeforeIt(t *testing.T) {
	f := NewSized(sampleFields(), 4)
	for i := 0; i < 100; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	boom := errors.New("the source gave up")
	failing := func(yield func(*Frame, error) bool) {
		n := 0
		for batch, err := range Batches(f, 10) {
			if n == 4 {
				yield(nil, boom)
				return
			}
			if !yield(batch, err) {
				return
			}
			n++
		}
	}

	var seen int
	var got error
	for batch, err := range Prefetch(failing, 4) {
		if err != nil {
			got = err
			break
		}
		seen += batch.NumRows()
	}
	if !errors.Is(got, boom) {
		t.Fatalf("ended with %v, want the source's error", got)
	}
	if seen != 40 {
		t.Errorf("saw %d rows before the error, want 40", seen)
	}
}

// A consumer that stops early must not leave the producer blocked on a channel
// nobody will read.
func TestPrefetchStopsWhenTheConsumerDoes(t *testing.T) {
	f := NewSized(sampleFields(), 4)
	for i := 0; i < 10_000; i++ {
		if err := f.Append(sample(i)); err != nil {
			t.Fatal(err)
		}
	}
	var seen int
	for batch, err := range Prefetch(Batches(f, 10), 2) {
		if err != nil {
			t.Fatal(err)
		}
		seen += batch.NumRows()
		if seen >= 100 {
			break
		}
	}
	if seen < 100 {
		t.Fatalf("stopped after %d rows", seen)
	}
}
