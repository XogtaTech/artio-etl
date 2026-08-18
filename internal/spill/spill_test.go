package spill

import (
	"os"
	"testing"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

func fields() []frame.Field {
	return []frame.Field{
		{Name: "i", Kind: frame.KindInt},
		{Name: "s", Kind: frame.KindString},
		{Name: "n", Kind: frame.KindString},
		{Name: "f", Kind: frame.KindFloat},
		{Name: "b", Kind: frame.KindBool},
		{Name: "t", Kind: frame.KindTimestamp},
		{Name: "d", Kind: frame.KindDate},
	}
}

func sampleRow(i int) []frame.Value {
	return []frame.Value{
		frame.Int(int64(i)),
		frame.Str("row-value"),
		frame.NullOf(frame.KindString),
		frame.Float(1.5),
		frame.Bool(i%2 == 0),
		frame.Time(time.Date(2026, 8, 11, 14, 25, 0, 0, time.UTC)),
		frame.Date(time.Date(2026, 8, 11, 0, 0, 0, 0, time.UTC)),
	}
}

// source builds n rows of the sample schema.
func source(t *testing.T, n int) *frame.Frame {
	t.Helper()
	f := frame.NewSized(fields(), n)
	for i := 0; i < n; i++ {
		if err := f.Append(sampleRow(i)); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func sameRow(t *testing.T, got *frame.Frame, gi int, want []frame.Value, label string) {
	t.Helper()
	for c := range want {
		a, b := got.At(gi, c), want[c]
		if a.Null != b.Null || a.Kind != b.Kind || a.String() != b.String() {
			t.Fatalf("%s col %d: got %q(null=%v,kind=%v), want %q(null=%v,kind=%v)",
				label, c, a.String(), a.Null, a.Kind, b.String(), b.Null, b.Kind)
		}
	}
}

// Every Kind has to survive the trip, nulls included. A codec that lost the
// null flag would turn an outer join's padding into real values.
func TestEveryKindRoundTripsThroughDisk(t *testing.T) {
	const n = 100
	src := source(t, n)

	// A batch size that does not divide the row count, so the last batch of
	// each partition is a short one.
	run, err := NewRun(t.TempDir(), "test", 4, fields(), 7)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	for i := 0; i < n; i++ {
		if err := run.Append(i%4, src, i, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}

	var seen int
	for p := 0; p < run.Parts(); p++ {
		got, index, err := run.Load(p)
		if err != nil {
			t.Fatal(err)
		}
		if int64(got.NumRows()) != run.Count(p) {
			t.Fatalf("partition %d: read %d rows, wrote %d", p, got.NumRows(), run.Count(p))
		}
		if len(index) != got.NumRows() {
			t.Fatalf("partition %d: %d rows against %d positions", p, got.NumRows(), len(index))
		}
		if !got.Consistent() {
			t.Fatalf("partition %d: columns hold different numbers of cells", p)
		}
		for i := range index {
			sameRow(t, got, i, sampleRow(int(index[i])), "row")
			seen++
		}
	}
	if seen != n {
		t.Fatalf("read %d rows back, wrote %d", seen, n)
	}
}

// Rows must come back in the order they went in, across batch boundaries, which
// is what lets the join merge partitions into the input's order.
func TestAPartitionReadsBackInWriteOrder(t *testing.T) {
	const n = 500
	src := source(t, n)

	run, err := NewRun(t.TempDir(), "order", 1, fields(), 32)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	for i := 0; i < n; i++ {
		if err := run.Append(0, src, i, int64(i*7)); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}
	got, index, err := run.Load(0)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != n {
		t.Fatalf("read %d rows, wrote %d", got.NumRows(), n)
	}
	for i := range index {
		if index[i] != int64(i*7) {
			t.Fatalf("row %d has index %d, want %d", i, index[i], i*7)
		}
		sameRow(t, got, i, sampleRow(i), "row")
	}
}

// The streaming reader has to hand back the same rows as Load, in batches, or
// the probe side of a spilled join would see something different from the build
// side.
func TestTheReaderStreamsTheSameRowsInBatches(t *testing.T) {
	const n = 200
	const batch = 16
	src := source(t, n)

	run, err := NewRun(t.TempDir(), "stream", 1, fields(), batch)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	for i := 0; i < n; i++ {
		if err := run.Append(0, src, i, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}

	reader, err := run.Reader(0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	var rows, batches int
	for {
		b, index, ok, err := reader.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		batches++
		if b.NumRows() > batch {
			t.Fatalf("batch %d holds %d rows, more than the %d asked for", batches, b.NumRows(), batch)
		}
		for i := range index {
			sameRow(t, b, i, sampleRow(int(index[i])), "streamed row")
			rows++
		}
	}
	if rows != n {
		t.Fatalf("streamed %d rows, wrote %d", rows, n)
	}
	if want := (n + batch - 1) / batch; batches != want {
		t.Fatalf("streamed %d batches, expected %d", batches, want)
	}
}

// A run whose columns disagree with its committed rows is a caller that filled
// part of a row. It has to be an error at the boundary rather than a batch that
// silently pairs the wrong cells together.
func TestAHalfFilledRowIsRefused(t *testing.T) {
	src := source(t, 1)
	run, err := NewRun(t.TempDir(), "partial", 1, fields(), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	// One cell of a seven-column row, then commit.
	run.AppendCells(0, 0, src, 0, []int{0})
	if err := run.Commit(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := run.Seal(); err == nil {
		t.Fatal("sealing a run with a half-filled row should be refused")
	}
}

// Writing a row assembled from two sources is what a join's output is, so it
// has to work without either side being materialised as rows.
func TestARowCanBeAssembledFromTwoFrames(t *testing.T) {
	left := source(t, 3)
	right := frame.NewSized([]frame.Field{{Name: "label", Kind: frame.KindString}}, 3)
	for i := 0; i < 3; i++ {
		right.Col(0).Append(frame.Str("label"))
	}

	out := append(fields(), frame.Field{Name: "label", Kind: frame.KindString})
	run, err := NewRun(t.TempDir(), "joined", 1, out, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	for i := 0; i < 3; i++ {
		run.AppendCells(0, 0, left, i, nil)
		run.AppendCells(0, len(fields()), right, i, nil)
		if err := run.Commit(0, int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// And a padded row, the outer-join case.
	run.AppendCells(0, 0, left, 0, nil)
	run.AppendNulls(0, len(fields()), 1)
	if err := run.Commit(0, 3); err != nil {
		t.Fatal(err)
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}

	got, _, err := run.Load(0)
	if err != nil {
		t.Fatal(err)
	}
	if got.NumRows() != 4 {
		t.Fatalf("read %d rows, wrote 4", got.NumRows())
	}
	for i := 0; i < 3; i++ {
		sameRow(t, got, i, sampleRow(i), "joined row")
		if v := got.At(i, len(fields())); v.Null || v.S != "label" {
			t.Fatalf("row %d lost its right-hand column: %q(null=%v)", i, v.String(), v.Null)
		}
	}
	if v := got.At(3, len(fields())); !v.Null || v.Kind != frame.KindString {
		t.Fatalf("the padded row is %q(null=%v,kind=%v), want a typed null",
			v.String(), v.Null, v.Kind)
	}
}

func TestReadingBeforeSealingIsRefused(t *testing.T) {
	run, err := NewRun(t.TempDir(), "unsealed", 2, fields(), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	if _, err := run.Reader(0); err == nil {
		t.Fatal("expected a refusal to read an unsealed run")
	}
}

// A spilled run is temporary by definition; leaving it behind would fill the
// disk one pipeline at a time.
func TestCloseRemovesTheSpillFiles(t *testing.T) {
	src := source(t, 1)
	run, err := NewRun(t.TempDir(), "cleanup", 2, fields(), 4)
	if err != nil {
		t.Fatal(err)
	}
	dir := run.Dir()
	if err := run.Append(0, src, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("spill dir missing before close: %v", err)
	}
	if err := run.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("spill dir survived Close: %v", err)
	}
	// Deferred Close after an explicit one is the normal shape of the calling
	// code, so it must not be an error.
	if err := run.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// Sealing closes the write handles so a join holding three runs does not put
// 3P descriptors against the process limit.
func TestSealClosesWriteHandles(t *testing.T) {
	src := source(t, 2)
	run, err := NewRun(t.TempDir(), "fds", 8, fields(), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	if err := run.Append(0, src, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := run.Append(0, src, 1, 1); err == nil {
		t.Fatal("writing to a sealed run should be refused")
	}
	if got := run.Parts(); got != 8 {
		t.Fatalf("Parts() after sealing = %d, want 8", got)
	}
}

func TestARunNeedsPartitionsAndABatchSize(t *testing.T) {
	if _, err := NewRun(t.TempDir(), "zero", 0, fields(), 4); err == nil {
		t.Error("a run with no partitions was accepted")
	}
	if _, err := NewRun(t.TempDir(), "zero", 1, fields(), 0); err == nil {
		t.Error("a run with a zero batch size was accepted")
	}
}
