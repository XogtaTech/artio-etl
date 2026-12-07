package targets

import (
	"context"
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// Iceberg out and Iceberg back in, which is the path this engine is actually
// used on.
//
// A decimal that is read exactly and then written as a double has not been
// carried exactly; it has been carried carefully as far as the last step. This
// covers the write, and internal/sources covers the read, so the loop the
// demo runs on is closed.
func TestADecimalSurvivesIcebergToIceberg(t *testing.T) {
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

	// 0.01, 123.45, and 8.07 — whose nearest float64 is 8.069999999999999.
	amounts := frame.DecimalField("amount", 11, 2)
	f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, amounts})
	for i, unscaled := range []int64{1, 12345, 807} {
		if err := f.Append([]frame.Value{frame.Int(int64(i + 1)), frame.Decimal(unscaled, 2)}); err != nil {
			t.Fatal(err)
		}
	}

	target := contract.Target{
		Block: "df_p", Format: "iceberg", Catalog: "lake", Table: "gold.payments",
		Load: contract.Load{Mode: "overwrite"},
	}
	if _, err := WriteIceberg(ctx, cat, target, f, nil); err != nil {
		t.Fatalf("write: %v", err)
	}

	back, _, err := sources.Read(
		contract.Source{Kind: "iceberg", Catalog: "lake", Table: "gold.payments"},
		[]contract.Column{{Name: "amount", Type: "decimal(11,2)", Keep: true}}, nil, cats)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if back.NumRows() != 3 {
		t.Fatalf("rows = %d, want 3", back.NumRows())
	}
	for i, want := range []string{"0.01", "123.45", "8.07"} {
		cell := back.Col(0).At(i)
		if cell.Kind != frame.KindDecimal {
			t.Errorf("row %d came back as %v — it went through a float", i, cell.Kind)
		}
		if got := cell.String(); got != want {
			t.Errorf("row %d = %s, want %s", i, got, want)
		}
	}

	// And the table itself declares a decimal, so an engine that is not this
	// one reads it as one too.
	tbl, err := cat.LoadTable(ctx, []string{"gold", "payments"})
	if err != nil {
		t.Fatal(err)
	}
	for _, fl := range tbl.Schema().Fields() {
		if fl.Name != "amount" {
			continue
		}
		if _, ok := fl.Type.(iceberg.DecimalType); !ok {
			t.Fatalf("the committed table declares amount as %s, not a decimal", fl.Type)
		}
	}
}
