package sources

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Reading a decimal out of Iceberg.
//
// This boundary was the last place money went through a float64, and it is the
// one that matters most: Iceberg to ETL to Iceberg is the path this engine is
// used on. Both Arrow decimal branches called ToFloat64 unconditionally, so
// declaring a column decimal in the document changed nothing — the values had
// already been through a float by the time the declaration was consulted.
func writeDecimalTable(t *testing.T, precision, scale int32, unscaled []int64) Catalogs {
	t.Helper()
	nums := make([]decimal128.Num, len(unscaled))
	for i, u := range unscaled {
		nums[i] = decimal128.FromI64(u)
	}
	return writeDecimalTableNums(t, precision, scale, nums)
}

func writeDecimalTableNums(t *testing.T, precision, scale int32, unscaled []decimal128.Num) Catalogs {
	t.Helper()
	ctx := context.Background()
	cats := Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir()}}
	cat, err := openCatalog(ctx, "lake", cats["lake"])
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "payment_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{
			ID: 2, Name: "amount",
			Type: iceberg.MustDecimalTypeOf(int(precision), int(scale)),
		},
	)
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"ledger"}, nil); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"ledger", "payments"}, schema)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "payment_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "amount", Type: &arrow.Decimal128Type{Precision: precision, Scale: scale}, Nullable: true},
	}, nil)

	b := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
	defer b.Release()
	ids := make([]int64, len(unscaled))
	amounts := make([]decimal128.Num, len(unscaled))
	for i, u := range unscaled {
		ids[i] = int64(i + 1)
		amounts[i] = u
	}
	b.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
	b.Field(1).(*array.Decimal128Builder).AppendValues(amounts, nil)
	rec := b.NewRecord()
	defer rec.Release()

	txn := tbl.NewTransaction()
	rdr, err := array.NewRecordReader(arrowSchema, []arrow.Record{rec})
	if err != nil {
		t.Fatalf("record reader: %v", err)
	}
	defer rdr.Release()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatalf("append: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	return cats
}

func TestAnIcebergDecimalArrivesExact(t *testing.T) {
	// 0.01, 123.45 and a value whose float64 reading is not itself: 8.07 is
	// 8.069999999999999 as a double, so a float round trip is visible.
	cats := writeDecimalTable(t, 11, 2, []int64{1, 12345, 807})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		[]contract.Column{{Name: "amount", Type: "decimal(11,2)", Keep: true}}, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := f.Fields[0].Kind; got != frame.KindDecimal {
		t.Fatalf("amount came back as %v, not a decimal", got)
	}
	if f.Fields[0].Scale() != 2 || f.Fields[0].Precision() != 11 {
		t.Fatalf("precision/scale = %d/%d, want 11/2", f.Fields[0].Precision(), f.Fields[0].Scale())
	}

	// Assert the cell's kind, not only its rendering. A float64 0.01 prints as
	// "0.01" too, so a rendering check passes against the very bug this test
	// exists for: the column widens to hold whatever it is given, and the
	// float goes through wearing the right clothes.
	want := []string{"0.01", "123.45", "8.07"}
	for i, w := range want {
		cell := f.Col(0).At(i)
		if cell.Kind != frame.KindDecimal {
			t.Errorf("row %d arrived as %v, not a decimal — it went through a float", i, cell.Kind)
		}
		if got := cell.String(); got != w {
			t.Errorf("row %d = %s, want %s", i, got, w)
		}
	}
}

// The declaration is what decides. A column an operator declares double is
// still read as one, because they asked for it.
func TestADecimalDeclaredDoubleIsStillAFloat(t *testing.T) {
	cats := writeDecimalTable(t, 11, 2, []int64{12345})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		[]contract.Column{{Name: "amount", Type: "double", Keep: true}}, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := f.Fields[0].Kind; got != frame.KindFloat {
		t.Fatalf("a column declared double came back as %v", got)
	}
}

// Undeclared, the table's own type decides — and an Iceberg decimal is a
// decimal, not a double. This is the case that was silently wrong: the schema
// said decimal, the engine said float, and nothing in between disagreed.
func TestAnUndeclaredIcebergDecimalIsNotSilentlyAFloat(t *testing.T) {
	cats := writeDecimalTable(t, 9, 4, []int64{10001})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		nil, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	for i, fl := range f.Fields {
		if fl.Name != "amount" {
			continue
		}
		if fl.Kind != frame.KindDecimal || fl.Scale() != 4 {
			t.Fatalf("amount = %v scale %d, want a decimal at scale 4", fl.Kind, fl.Scale())
		}
		if cell := f.Col(i).At(0); cell.Kind != frame.KindDecimal || cell.String() != "1.0001" {
			t.Fatalf("value = %s (%v), want 1.0001 as a decimal", cell.String(), cell.Kind)
		}
	}
}

// A table wider than an int64 carries is read exactly, every digit: Iceberg's
// decimal(38,s) is this engine's too. It used to be refused at the door.
func TestAWideIcebergDecimalReadsExactly(t *testing.T) {
	wide, _ := decimal128.FromString("-1234567890123456789012345678.91", 30, 2)
	cats := writeDecimalTableNums(t, 30, 2, []decimal128.Num{decimal128.FromI64(100), wide})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		nil, nil, cats)
	if err != nil {
		t.Fatalf("decimal(30,2) must be read: %v", err)
	}
	col := f.Col(1)
	if fl := f.Fields[1]; fl.Kind != frame.KindDecimal || fl.Precision() != 30 || fl.Scale() != 2 {
		t.Fatalf("amount = %v(%d,%d), want decimal(30,2)", fl.Kind, fl.Precision(), fl.Scale())
	}
	for i, want := range []string{"1.00", "-1234567890123456789012345678.91"} {
		if got := col.At(i).String(); got != want {
			t.Errorf("row %d = %s, want %s", i, got, want)
		}
	}
}

// The scan path — what a merge and a history read use — built its fields from
// the Arrow schema with name and kind only, so every decimal came back at
// scale zero: 123.45 read as 12345. It has no declared schema to consult, so
// the type has to come from the table.
func TestTheScanPathKeepsTheStoredScale(t *testing.T) {
	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "amount", Type: &arrow.Decimal128Type{Precision: 11, Scale: 2}, Nullable: true},
		{Name: "wide", Type: &arrow.Decimal128Type{Precision: 30, Scale: 2}, Nullable: true},
	}, nil)

	fields, err := fieldsFromArrowSchema(arrowSchema)
	if err != nil {
		t.Fatal(err)
	}
	if fields[0].Kind != frame.KindDecimal || fields[0].Scale() != 2 || fields[0].Precision() != 11 {
		t.Fatalf("amount = %v(%d,%d), want decimal(11,2)",
			fields[0].Kind, fields[0].Precision(), fields[0].Scale())
	}
	// Thirty digits is within the 38 this engine carries.
	if err := UnsupportedDecimals(fields); err != nil || fields[1].Precision() != 30 {
		t.Errorf("a decimal(30,2) on the scan path: %v, precision %d", err, fields[1].Precision())
	}
}

// A column declared at a different scale from the one the table stores.
//
// The declared scale went on the field while the stored unscaled integer was
// kept as it was, so a table holding 123.45 at scale 2, declared at scale 4,
// produced 12345 read as scale 4 — 1.2345, a hundredth of the figure. The
// value is rescaled to the declaration, exactly, or it is a null.
func TestADeclaredScaleIsReconciledWithTheStoredOne(t *testing.T) {
	cats := writeDecimalTable(t, 11, 2, []int64{12345})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		[]contract.Column{{Name: "amount", Type: "decimal(11,4)", Keep: true}}, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	cell := f.Col(0).At(0)
	if cell.Kind != frame.KindDecimal || cell.String() != "123.4500" {
		t.Fatalf("value = %s (%v), want 123.4500 — the stored 123.45 at the declared scale",
			cell.String(), cell.Kind)
	}
}

// Declaring a scale the data cannot fit into is a contract error, not a
// rounding instruction: 123.45 does not fit at scale 1.
func TestADeclarationTooNarrowForTheDataIsNotRounded(t *testing.T) {
	cats := writeDecimalTable(t, 11, 2, []int64{12345})

	f, _, err := Read(contract.Source{Kind: "iceberg", Catalog: "lake", Table: "ledger.payments"},
		[]contract.Column{{Name: "amount", Type: "decimal(11,1)", Keep: true}}, nil, cats)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if cell := f.Col(0).At(0); !cell.Null {
		t.Fatalf("value = %s, want a null rather than a rounded 123.5", cell.String())
	}
}

// Arrow allows a decimal with a negative scale, or a scale above its precision;
// Parquet and Iceberg do not, and frame.DecimalField panics on either. A file
// that breaks the spec must be refused, not crash the read.
func TestTheScanPathRefusesADecimalOutsideTheSpec(t *testing.T) {
	for _, dt := range []arrow.DataType{
		&arrow.Decimal128Type{Precision: 10, Scale: -1},
		&arrow.Decimal128Type{Precision: 5, Scale: 6},
		&arrow.Decimal256Type{Precision: 40, Scale: -2},
	} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s panicked: %v", dt, r)
				}
			}()
			schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: dt, Nullable: true}}, nil)
			if _, err := fieldsFromArrowSchema(schema); err == nil {
				t.Errorf("%s: want an error", dt)
			}
		}()
	}
}
