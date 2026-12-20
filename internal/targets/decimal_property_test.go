package targets

import (
	"context"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The whole path, over generated data: a decimal frame written through the
// engine's Iceberg target and read back through its Iceberg source.
//
// This is the boundary that was still going through a float64 after the rest
// of the type was exact, and it is the one the platform runs on. A single
// hand-written case proved the fix; a generator asks whether it holds for
// values nobody thought to write down.
func TestPropertyADecimalSurvivesTheIcebergRoundTrip(t *testing.T) {
	rnd := rand.New(rand.NewSource(20260914))

	for round := 0; round < 12; round++ {
		scale := int32(rnd.Intn(7))
		precision := scale + 1 + int32(rnd.Intn(int(decimal.MaxPrecision-scale)))
		rows := 1 + rnd.Intn(300)

		field := frame.DecimalField("amount", precision, scale)
		f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, field})
		want := make([]string, 0, rows)
		// Up to 38 digits: values past an int64 take both words through the
		// writer and back through the reader.
		limit := decimal.Pow10(precision)
		top, _ := decimal.Sub128(limit, decimal.I128(1))
		for i := 0; i < rows; i++ {
			var unscaled decimal.Int128
			switch rnd.Intn(6) {
			case 0:
				unscaled = decimal.I128(0)
			case 1:
				unscaled = top // the largest this precision holds
			case 2:
				unscaled = top.Neg()
			case 3:
				unscaled = decimal.I128(int64(rnd.Intn(1000)) * 100) // trailing zeros
			default:
				hi, _ := decimal.I128(rnd.Int63()).MulPow10(18)
				v, _ := decimal.Add128(hi, decimal.I128(rnd.Int63n(1_000_000_000_000_000_000)))
				_, unscaled = decimal.QuoRem128(v, limit)
				if rnd.Intn(3) == 0 {
					unscaled = unscaled.Neg()
				}
			}
			if err := f.Append([]frame.Value{frame.Int(int64(i)), frame.DecimalOf(unscaled, scale, 0)}); err != nil {
				t.Fatal(err)
			}
			want = append(want, decimal.FormatWide(unscaled, scale))
		}

		ctx := context.Background()
		warehouse := t.TempDir()
		cats := sources.Catalogs{"lake": {
			Kind: "hadoop", Warehouse: warehouse, Access: sources.AccessReadWrite,
		}}
		cat, err := icecatalog.Load(ctx, "lake", iceberg.Properties{
			"type": "hadoop", "warehouse": warehouse,
		})
		if err != nil {
			t.Fatal(err)
		}

		table := fmt.Sprintf("gold.round_%d", round)
		target := contract.Target{
			Block: "df_p", Format: "iceberg", Catalog: "lake", Table: table,
			Load: contract.Load{Mode: "overwrite"},
		}
		if _, err := WriteIceberg(ctx, cat, target, f, nil); err != nil {
			t.Fatalf("decimal(%d,%d), %d rows: write: %v", precision, scale, rows, err)
		}

		declared := fmt.Sprintf("decimal(%d,%d)", precision, scale)
		back, _, err := sources.Read(
			contract.Source{Kind: "iceberg", Catalog: "lake", Table: table},
			[]contract.Column{{Name: "amount", Type: declared, Keep: true}}, nil, cats)
		if err != nil {
			t.Fatalf("%s, %d rows: read: %v", declared, rows, err)
		}
		if back.NumRows() != rows {
			t.Fatalf("%s: wrote %d rows, read %d", declared, rows, back.NumRows())
		}
		for i := 0; i < rows; i++ {
			cell := back.Col(0).At(i)
			if cell.Kind != frame.KindDecimal {
				t.Fatalf("%s row %d came back as %v — it went through a float", declared, i, cell.Kind)
			}
			if cell.String() != want[i] {
				t.Fatalf("%s row %d: wrote %s, read %s", declared, i, want[i], cell.String())
			}
		}
	}
}
