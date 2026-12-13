package targets

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// The Parquet a decimal is written as: INT32 up to 9 digits, INT64 up to 18
// and a FIXED_LEN_BYTE_ARRAY of the fewest bytes the precision needs past
// that — what Spark 4.2 wrote for testdata/decimal/spark-4.2.0-decimals.parquet
// and what Iceberg's Java writer writes. And the values come back, both words
// of the wide ones.
func TestDecimalsAreWrittenAsSparkWritesThem(t *testing.T) {
	fields := []frame.Field{
		frame.DecimalField("d9", 9, 2), frame.DecimalField("d18", 18, 4),
		frame.DecimalField("d30", 30, 4), frame.DecimalField("d38", 38, 10),
	}
	f := frame.New(fields)
	rows := [][]string{
		{"1234567.89", "12345678901234.5678", "12345678901234567890123456.7890", "12345678901234567890.0123456789"},
		{"-9999999.99", "-99999999999999.9999", "-99999999999999999999999999.9999", "-9999999999999999999999999999.9999999999"},
		{"", "", "", ""},
		{"0.01", "0.0001", "0.0001", "0.0000000001"},
	}
	for _, r := range rows {
		vals := make([]frame.Value, len(r))
		for i, text := range r {
			if text == "" {
				vals[i] = frame.NullOf(frame.KindDecimal)
				continue
			}
			u, err := decimal.ParseWide(text, fields[i].Scale())
			if err != nil {
				t.Fatal(err)
			}
			vals[i] = frame.DecimalOf(u, fields[i].Scale(), fields[i].Precision())
		}
		if err := f.Append(vals); err != nil {
			t.Fatal(err)
		}
	}
	w, err := Open(fields, "t.dec", "overwrite", Options{Warehouse: t.TempDir(), Format: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(f); err != nil {
		t.Fatal(err)
	}
	out, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	r, err := file.OpenParquetFile(out.Files[0], false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	want := []struct {
		typ parquet.Type
		len int
	}{{parquet.Types.Int32, 0}, {parquet.Types.Int64, 0}, {parquet.Types.FixedLenByteArray, 13}, {parquet.Types.FixedLenByteArray, 16}}
	for i, w := range want {
		c := r.MetaData().Schema.Column(i)
		if c.PhysicalType() != w.typ || (w.len > 0 && c.TypeLength() != w.len) {
			t.Errorf("%s is %v(%d), want %v(%d)", c.Name(), c.PhysicalType(), c.TypeLength(), w.typ, w.len)
		}
	}
	fr, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	for i := 0; i < int(tbl.NumCols()); i++ {
		a := tbl.Column(i).Data().Chunk(0).(*array.Decimal128)
		for j, row := range rows {
			if row[i] == "" {
				if !a.IsNull(j) {
					t.Errorf("%s row %d is not null", fields[i].Name, j)
				}
				continue
			}
			n := a.Value(j)
			got := decimal.FormatWide(decimal.Int128{Hi: n.HighBits(), Lo: n.LowBits()}, fields[i].Scale())
			if got != row[i] {
				t.Errorf("%s row %d = %s, want %s", fields[i].Name, j, got, row[i])
			}
		}
	}
}
