package targets

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	arrowmem "github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/snook-etl/internal/frame"
)

// wrapNull says whether column col is null at global row r: the first row, the
// last, a run of 70 that crosses a 64-bit word, and a sparse pattern per column.
func wrapNull(col, r, total int) bool {
	switch {
	case r == 0, r == total-1:
		return true
	case r >= 8190 && r < 8260: // 70 rows, across the 8192 batch edge and words
		return true
	}
	return r%(7+col) == 3
}

func TestWriterRoundTripsWrappedColumns(t *testing.T) {
	fields := []frame.Field{
		{Name: "i", Kind: frame.KindInt},
		{Name: "f", Kind: frame.KindFloat},
		{Name: "t", Kind: frame.KindTimestamp},
		frame.DecimalField("d", 12, 2),
		{Name: "s", Kind: frame.KindString},
	}
	const total = 9000
	base := time.Date(2026, 8, 18, 9, 30, 15, 0, time.UTC)
	val := func(col, r int) frame.Value {
		if wrapNull(col, r, total) {
			return frame.NullOf(fields[col].Kind)
		}
		switch col {
		case 0:
			return frame.Int(int64(r) * 3)
		case 1:
			return frame.Float(float64(r) / 7)
		case 2:
			return frame.Time(base.Add(time.Duration(r) * time.Second))
		case 3:
			return frame.Decimal(int64(r)*5+1, 2)
		}
		return frame.Str("s" + strconv.Itoa(r))
	}

	out := t.TempDir()
	w, err := Open(fields, "t.wrap", "overwrite", Options{Warehouse: out, Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	for _, span := range [][2]int{{0, 8197}, {8197, 8400}, {8400, total}} {
		f := frame.NewSized(fields, span[1]-span[0])
		for r := span[0]; r < span[1]; r++ {
			row := make([]frame.Value, len(fields))
			for c := range row {
				row[c] = val(c, r)
			}
			if err := f.Append(row); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	res, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}

	pf, err := file.OpenParquetFile(res.Files[0], false)
	if err != nil {
		t.Fatal(err)
	}
	defer pf.Close()
	rd, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, arrowmem.NewGoAllocator())
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := rd.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	if tbl.NumRows() != total {
		t.Fatalf("rows = %d, want %d", tbl.NumRows(), total)
	}

	for c := range fields {
		chunks := tbl.Column(c).Data().Chunks()
		r := 0
		for _, ch := range chunks {
			for j := 0; j < ch.Len(); j++ {
				wantNull := wrapNull(c, r, total)
				if ch.IsNull(j) != wantNull {
					t.Fatalf("col %s row %d: null = %v, want %v", fields[c].Name, r, ch.IsNull(j), wantNull)
				}
				if !wantNull {
					switch a := ch.(type) {
					case *array.Int64:
						if a.Value(j) != int64(r)*3 {
							t.Fatalf("i row %d = %d", r, a.Value(j))
						}
					case *array.Float64:
						if math.Float64bits(a.Value(j)) != math.Float64bits(float64(r)/7) {
							t.Fatalf("f row %d = %v", r, a.Value(j))
						}
					case *array.Timestamp:
						if int64(a.Value(j)) != base.Add(time.Duration(r)*time.Second).UnixMicro() {
							t.Fatalf("t row %d = %v", r, a.Value(j))
						}
					case *array.Decimal128:
						if a.Value(j).LowBits() != uint64(r)*5+1 {
							t.Fatalf("d row %d = %v", r, a.Value(j))
						}
					case *array.String:
						if a.Value(j) != "s"+strconv.Itoa(r) {
							t.Fatalf("s row %d = %q", r, a.Value(j))
						}
					default:
						t.Fatalf("col %d: unexpected %T", c, ch)
					}
				}
				r++
			}
		}
		if r != total {
			t.Fatalf("col %d read %d rows", c, r)
		}
	}
}

func TestWrappedArrayNullCount(t *testing.T) {
	fields := []frame.Field{{Name: "i", Kind: frame.KindInt}}
	mk := func(n int, null func(int) bool) *frame.Column {
		f := frame.NewSized(fields, n)
		for r := 0; r < n; r++ {
			v := frame.Int(int64(r))
			if null(r) {
				v = frame.NullOf(frame.KindInt)
			}
			if err := f.Append([]frame.Value{v}); err != nil {
				t.Fatal(err)
			}
		}
		return f.Col(0)
	}
	typ := arrow.PrimitiveTypes.Int64

	none := mk(200, func(int) bool { return false })
	if !wrappable(none, frame.KindInt) {
		t.Fatal("int column not wrappable")
	}
	a := wrapFixed(none, frame.KindInt, typ, 0, 200)
	defer a.Release()
	if a.NullN() != 0 || a.Data().Buffers()[0] != nil || a.Len() != 200 {
		t.Fatalf("no nulls: NullN=%d len=%d", a.NullN(), a.Len())
	}

	// Nulls at rows 0, 65, 66, 130, 199; slice [64,199) holds 65, 66, 130.
	set := map[int]bool{0: true, 65: true, 66: true, 130: true, 199: true}
	some := mk(200, func(r int) bool { return set[r] })
	b := wrapFixed(some, frame.KindInt, typ, 0, 200)
	defer b.Release()
	if b.NullN() != 5 {
		t.Fatalf("NullN = %d, want 5", b.NullN())
	}
	s := wrapFixed(some, frame.KindInt, typ, 64, 199)
	defer s.Release()
	if s.NullN() != 3 {
		t.Fatalf("slice NullN = %d, want 3", s.NullN())
	}
	for j := 0; j < s.Len(); j++ {
		if s.IsNull(j) != set[64+j] {
			t.Fatalf("slice row %d null = %v", j, s.IsNull(j))
		}
		if !s.IsNull(j) && s.(*array.Int64).Value(j) != int64(64+j) {
			t.Fatalf("slice row %d value", j)
		}
	}
	// A range with no nulls inside a column that has some has no validity.
	c := wrapFixed(some, frame.KindInt, typ, 67, 130)
	defer c.Release()
	if c.NullN() != 0 {
		t.Fatalf("clean range NullN = %d", c.NullN())
	}
}
