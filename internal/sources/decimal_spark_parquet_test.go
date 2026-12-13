package sources

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A Parquet file Spark 4.2.0 wrote (testdata/decimal, made by
// CAST(... AS DECIMAL(p,s)) and df.write.parquet), read through the same
// Arrow-to-frame conversion the Iceberg path uses. Spark stores a decimal of
// up to 9 digits as INT32, up to 18 as INT64 and a wider one as a 16-byte
// FIXED_LEN_BYTE_ARRAY; every one of them has to come back as the number
// Spark wrote, the 38-digit edges and the negatives included.
func TestASparkWrittenParquetDecimalReadsExactly(t *testing.T) {
	r, err := file.OpenParquetFile("../../testdata/decimal/spark-4.2.0-decimals.parquet", false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	want := map[string]parquet.Type{
		"d9": parquet.Types.Int32, "d18": parquet.Types.Int64,
		"d38": parquet.Types.FixedLenByteArray, "d38n": parquet.Types.FixedLenByteArray,
	}
	for i := 0; i < r.MetaData().Schema.NumColumns(); i++ {
		c := r.MetaData().Schema.Column(i)
		if pt, ok := want[c.Name()]; ok && c.PhysicalType() != pt {
			t.Errorf("Spark stored %s as %v, want %v", c.Name(), c.PhysicalType(), pt)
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
	fields := map[string]frame.Field{
		"d9": frame.DecimalField("d9", 9, 2), "d18": frame.DecimalField("d18", 18, 4),
		"d38": frame.DecimalField("d38", 38, 10), "d38n": frame.DecimalField("d38n", 38, 0),
	}
	expect := map[string][]string{
		"d9":  {"1234567.89", "-9999999.99", "", "0.01", "-0.50"},
		"d18": {"12345678901234.5678", "-99999999999999.9999", "", "0.0001", "92233720368.5477"},
		"d38": {"12345678901234567890.0123456789", "-9999999999999999999999999999.9999999999", "",
			"0.1234567891", "-92233720368547758.0800000000"},
		"d38n": {"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999", "",
			"1", "-9223372036854775809"},
	}
	for i := 0; i < int(tbl.NumCols()); i++ {
		col := tbl.Column(i)
		f, ok := fields[col.Name()]
		if !ok {
			continue
		}
		row := 0
		for _, chunk := range col.Data().Chunks() {
			for j := 0; j < chunk.Len(); j++ {
				got := valueFromArrow(chunk, j, f)
				w := expect[col.Name()][row]
				switch {
				case w == "" && !got.Null:
					t.Errorf("%s row %d = %s, want null", col.Name(), row, got.String())
				case w != "" && (got.Kind != frame.KindDecimal || got.String() != w):
					t.Errorf("%s row %d = %s (%v), want %s", col.Name(), row, got.String(), got.Kind, w)
				}
				row++
			}
		}
	}
}
