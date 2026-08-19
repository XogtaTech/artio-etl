package targets

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// wideFrame is a batch shaped like the 100-column benchmark's output: mostly
// text, a third integers, 333 columns across.
func wideFrame(rows int) *frame.Frame {
	fields := make([]frame.Field, 333)
	for i := range fields {
		k := frame.KindString
		if i%3 == 2 {
			k = frame.KindInt
		}
		fields[i] = frame.Field{Name: "c" + strconv.Itoa(i), Kind: k}
	}
	f := frame.NewSized(fields, rows)
	for r := 0; r < rows; r++ {
		for c := range fields {
			switch {
			case r%97 == 0:
				f.Col(c).AppendNull()
			case fields[c].Kind == frame.KindInt:
				f.Col(c).Append(frame.Int(int64(r*c) % 100000))
			default:
				f.Col(c).Append(frame.Str("value-" + strconv.Itoa(r%1000)))
			}
		}
	}
	return f
}

func builderFor(f *frame.Frame) *array.RecordBuilder {
	return array.NewRecordBuilder(arrowmem.NewGoAllocator(), arrowSchemaOf(f.Fields))
}

// 1. What the row view alone costs, with no writing at all.
func BenchmarkRowIterationOnly(b *testing.B) {
	f := wideFrame(4096)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var n int
		for _, row := range f.Rows() {
			n += len(row)
		}
		_ = n
	}
	b.SetBytes(int64(f.NumRows()) * int64(len(f.Fields)))
}

//  2. The path the writer takes today: a Value per cell, a type switch and an
//     interface assertion per cell.
func BenchmarkAppendViaRows(b *testing.B) {
	f := wideFrame(4096)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bld := builderFor(f)
		for _, row := range f.Rows() {
			for c, v := range row {
				appendValue(bld.Field(c), v, f.Fields[c].Kind)
			}
		}
		rec := bld.NewRecord()
		rec.Release()
		bld.Release()
	}
	b.SetBytes(int64(f.NumRows()) * int64(len(f.Fields)))
}

// 3. Column at a time, handing Arrow the array the column already holds.
func BenchmarkAppendViaColumns(b *testing.B) {
	f := wideFrame(4096)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bld := builderFor(f)
		for c := range f.Fields {
			appendColumnBench(bld.Field(c), f.Col(c), f.Fields[c].Kind)
		}
		rec := bld.NewRecord()
		rec.Release()
		bld.Release()
	}
	b.SetBytes(int64(f.NumRows()) * int64(len(f.Fields)))
}

// appendColumnBench is the proposed path, written here first so it can be
// measured before it is adopted.
func appendColumnBench(bld array.Builder, c *frame.Column, k frame.Kind) {
	n := c.Len()
	valid := make([]bool, n)
	for i := 0; i < n; i++ {
		valid[i] = !c.IsNull(i)
	}
	d := c.Data()
	switch k {
	case frame.KindInt:
		bld.(*array.Int64Builder).AppendValues(d.Fixed[:n], valid)
	case frame.KindString:
		bld.(*array.StringBuilder).AppendValues(d.Text[:n], valid)
	default:
		// The kinds needing conversion keep the per-cell path for now; the
		// benchmark's schema does not use them.
		for i := 0; i < n; i++ {
			appendValue(bld, c.At(i), k)
		}
	}
}

// 4 and 5. The whole write, with and without compression, to see how much of
// the time is encoding rather than building.
func benchmarkWrite(b *testing.B, format string) {
	f := wideFrame(4096)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dir := b.TempDir()
		w, err := Open(f.Fields, "t.bench", "overwrite",
			Options{Warehouse: dir, Format: format})
		if err != nil {
			b.Fatal(err)
		}
		for j := 0; j < 8; j++ {
			if err := w.Write(f); err != nil {
				b.Fatal(err)
			}
		}
		written, err := w.Close()
		if err != nil {
			b.Fatal(err)
		}
		if i == 0 {
			if st, err := os.Stat(filepath.Join(written.Files[0])); err == nil {
				b.ReportMetric(float64(st.Size())/1e6, "MB/file")
			}
		}
	}
	b.SetBytes(int64(f.NumRows()) * 8 * int64(len(f.Fields)))
}

func BenchmarkWriteParquet(b *testing.B) { benchmarkWrite(b, "parquet") }
func BenchmarkWriteCSV(b *testing.B)     { benchmarkWrite(b, "csv") }
