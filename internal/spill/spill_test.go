package spill

import (
	"os"
	"testing"
	"time"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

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

// Every Kind has to survive the trip, nulls included. A codec that lost the
// null flag would turn an outer join's padding into real values.
func TestRowsRoundTripThroughDisk(t *testing.T) {
	run, err := NewRun(t.TempDir(), "test", 4)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	for i := 0; i < 100; i++ {
		if err := run.Write(i%4, Row{Index: int64(i), Values: sampleRow(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}

	var seen int
	for p := 0; p < run.Parts(); p++ {
		rows, err := run.Load(p)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(rows)) != run.Count(p) {
			t.Fatalf("partition %d: read %d rows, wrote %d", p, len(rows), run.Count(p))
		}
		for _, got := range rows {
			want := sampleRow(int(got.Index))
			if len(got.Values) != len(want) {
				t.Fatalf("row %d: %d values, wrote %d", got.Index, len(got.Values), len(want))
			}
			for c := range want {
				a, b := got.Values[c], want[c]
				if a.Null != b.Null || a.Kind != b.Kind || a.String() != b.String() {
					t.Fatalf("row %d col %d: got %q(null=%v,kind=%v), want %q(null=%v,kind=%v)",
						got.Index, c, a.String(), a.Null, a.Kind, b.String(), b.Null, b.Kind)
				}
			}
			seen++
		}
	}
	if seen != 100 {
		t.Fatalf("read %d rows back, wrote 100", seen)
	}
}

// Rows must come back in the order they went in, which is what lets the join
// merge partitions into the input's order.
func TestAPartitionReadsBackInWriteOrder(t *testing.T) {
	run, err := NewRun(t.TempDir(), "order", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	for i := 0; i < 500; i++ {
		if err := run.Write(0, Row{Index: int64(i * 7), Values: sampleRow(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}
	rows, err := run.Load(0)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range rows {
		if r.Index != int64(i*7) {
			t.Fatalf("row %d has index %d, want %d", i, r.Index, i*7)
		}
	}
}

func TestReadingBeforeSealingIsRefused(t *testing.T) {
	run, err := NewRun(t.TempDir(), "unsealed", 2)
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
	run, err := NewRun(t.TempDir(), "cleanup", 2)
	if err != nil {
		t.Fatal(err)
	}
	dir := run.Dir()
	if err := run.Write(0, Row{Values: sampleRow(1)}); err != nil {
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
	run, err := NewRun(t.TempDir(), "fds", 8)
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()

	if err := run.Write(0, Row{Values: sampleRow(1)}); err != nil {
		t.Fatal(err)
	}
	if err := run.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := run.Write(0, Row{Values: sampleRow(2)}); err == nil {
		t.Fatal("writing to a sealed run should be refused")
	}
	if got := run.Parts(); got != 8 {
		t.Fatalf("Parts() after sealing = %d, want 8", got)
	}
}
